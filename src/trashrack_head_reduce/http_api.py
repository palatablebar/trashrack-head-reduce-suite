"""Standard-library HTTP API server and testable router for trashrack alignment."""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from typing import Any
from urllib.parse import parse_qs, urlparse

from .engine import TrashrackAlignmentEngine
from .hydro_snap_ledger import (
    LedgerError,
    OptimisticLockError,
    RetractionRejectedError,
    RuleNotFoundError,
)

ROUTES_CATALOG: tuple[dict[str, str], ...] = (
    {"method": "GET", "path": "/healthz", "summary": "Liveness probe and active rule version"},
    {"method": "GET", "path": "/routes", "summary": "List registered HTTP API routes"},
    {
        "method": "POST",
        "path": "/api/v1/trashrack/bays",
        "summary": "Submit an intake bay reading batch for alignment and commit",
    },
    {
        "method": "GET",
        "path": "/api/v1/trashrack/state",
        "summary": "Inspect active rule, reduced bay statistics, and rake accumulator",
    },
    {
        "method": "GET",
        "path": "/api/v1/trashrack/audit",
        "summary": "Inspect ledger commits, retractions, watermark, and quarantined bays",
    },
    {
        "method": "POST",
        "path": "/api/v1/trashrack/rollback",
        "summary": "Switch or roll back active rule version with accumulator isolation",
    },
    {
        "method": "POST",
        "path": "/api/v1/trashrack/retract",
        "summary": "Idempotently retract an in-window batch and rebuild stats and rake schedule",
    },
    {
        "method": "GET",
        "path": "/api/v1/trashrack/retraction-scope",
        "summary": "Report the bounded retraction window and per-batch eligibility verdict",
    },
)


class TrashrackRouter:
    """Pure in-process HTTP request dispatcher decoupled from socket transport."""

    def __init__(self, engine: TrashrackAlignmentEngine) -> None:
        self._engine = engine

    def dispatch(
        self,
        method: str,
        raw_path: str,
        body: bytes | None = None,
    ) -> tuple[int, dict[str, Any]]:
        parsed = urlparse(raw_path)
        path = parsed.path.rstrip("/") or "/"
        query = parse_qs(parsed.query)
        upper_method = method.upper()

        if upper_method == "GET" and path == "/healthz":
            rule = self._engine.active_rule()
            return int(HTTPStatus.OK), {
                "status": "ok",
                "service": "trashrack_head_reduce",
                "active_rule_version": rule.rule_version,
                "active_rule_revision": rule.revision,
            }

        if upper_method == "GET" and path == "/routes":
            return int(HTTPStatus.OK), {"routes": list(ROUTES_CATALOG)}

        if upper_method == "GET" and path == "/api/v1/trashrack/state":
            return int(HTTPStatus.OK), self._engine.get_state_summary()

        if upper_method == "GET" and path == "/api/v1/trashrack/audit":
            limit_raw = query.get("limit", ["30"])[0]
            try:
                limit = max(1, min(500, int(limit_raw)))
            except ValueError:
                return int(HTTPStatus.BAD_REQUEST), {"error": "invalid limit query parameter"}
            return int(HTTPStatus.OK), self._engine.get_audit_summary(limit=limit)

        if upper_method == "GET" and path == "/api/v1/trashrack/retraction-scope":
            batch_key = query.get("batch_key", [None])[0]
            if not batch_key:
                return int(HTTPStatus.OK), self._engine.retraction_window()
            return (
                int(HTTPStatus.OK),
                {
                    "window": self._engine.retraction_window(),
                    "eligibility": self._engine.retraction_scope(str(batch_key)).to_dict(),
                },
            )

        if upper_method == "POST" and path == "/api/v1/trashrack/bays":
            return self._handle_submit_bays(body)

        if upper_method == "POST" and path == "/api/v1/trashrack/rollback":
            return self._handle_rollback(body)

        if upper_method == "POST" and path == "/api/v1/trashrack/retract":
            return self._handle_retract(body)

        return int(HTTPStatus.NOT_FOUND), {
            "error": "route_not_found",
            "method": upper_method,
            "path": path,
        }

    @staticmethod
    def _parse_json(body: bytes | None) -> tuple[dict[str, Any] | None, str | None]:
        if not body:
            return None, "request body is required"
        try:
            payload = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            return None, f"invalid json: {exc}"
        if not isinstance(payload, dict):
            return None, "json body must be an object"
        return payload, None

    def _handle_submit_bays(self, body: bytes | None) -> tuple[int, dict[str, Any]]:
        payload, err = self._parse_json(body)
        if err is not None or payload is None:
            return int(HTTPStatus.BAD_REQUEST), {"error": err}
        batch_key = payload.get("batch_key")
        readings = payload.get("readings")
        watermark_ms = payload.get("watermark_ms")
        if not batch_key or not isinstance(readings, list) or watermark_ms is None:
            return int(HTTPStatus.BAD_REQUEST), {
                "error": "batch_key, readings (list), and watermark_ms are required"
            }
        try:
            result = self._engine.submit_batch(
                batch_key=str(batch_key),
                readings=readings,
                watermark_ms=int(watermark_ms),
            )
            return int(HTTPStatus.OK), result.to_dict()
        except (KeyError, TypeError, ValueError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": f"invalid reading payload: {exc}"}

    def _handle_rollback(self, body: bytes | None) -> tuple[int, dict[str, Any]]:
        payload, err = self._parse_json(body)
        if err is not None or payload is None:
            return int(HTTPStatus.BAD_REQUEST), {"error": err}
        if "target_version" not in payload:
            return int(HTTPStatus.BAD_REQUEST), {"error": "target_version is required"}
        expected_rev = payload.get("expected_active_revision")
        try:
            outcome = self._engine.rollback_rule(
                target_version=int(payload["target_version"]),
                expected_active_revision=(int(expected_rev) if expected_rev is not None else None),
            )
            return int(HTTPStatus.OK), outcome.to_dict()
        except OptimisticLockError as exc:
            return int(HTTPStatus.CONFLICT), {"error": str(exc)}
        except RuleNotFoundError as exc:
            return int(HTTPStatus.NOT_FOUND), {"error": str(exc)}
        except (LedgerError, TypeError, ValueError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": str(exc)}

    def _handle_retract(self, body: bytes | None) -> tuple[int, dict[str, Any]]:
        payload, err = self._parse_json(body)
        if err is not None or payload is None:
            return int(HTTPStatus.BAD_REQUEST), {"error": err}
        batch_key = payload.get("batch_key")
        if not batch_key:
            return int(HTTPStatus.BAD_REQUEST), {"error": "batch_key is required"}
        key = str(batch_key)
        try:
            result = self._engine.retract_batch(key)
        except RetractionRejectedError as exc:
            eligibility = self._engine.retraction_scope(key).to_dict()
            return int(HTTPStatus.CONFLICT), {
                "error": "retraction_out_of_retention",
                "detail": str(exc),
                "eligibility": eligibility,
                "window": self._engine.retraction_window(),
            }
        status = int(HTTPStatus.OK) if result["receipt"]["found"] else int(HTTPStatus.NOT_FOUND)
        return status, result


def build_http_server(
    host: str,
    port: int,
    engine: TrashrackAlignmentEngine,
) -> ThreadingHTTPServer:
    """Creates a ThreadingHTTPServer bound to the given TrashrackAlignmentEngine."""
    router = TrashrackRouter(engine)

    class _Handler(BaseHTTPRequestHandler):
        def _send_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:  # noqa: N802
            status, payload = router.dispatch("GET", self.path)
            self._send_json(status, payload)

        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length", "0"))
            raw_body = self.rfile.read(length) if length > 0 else b""
            status, payload = router.dispatch("POST", self.path, raw_body)
            self._send_json(status, payload)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    return ThreadingHTTPServer((host, port), _Handler)
