"""Command-line interface for demo, benchmark, fault-replay, and HTTP serving."""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Sequence

from .engine import TrashrackAlignmentEngine
from .http_api import build_http_server


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="trashrack-head-reduce",
        description="Hydropower trashrack headloss micro-batch sharded reduction service.",
    )
    parser.add_argument(
        "--db-path",
        default=os.environ.get("TRASHRACK_DB_PATH", ":memory:"),
        help="SQLite ledger database path (defaults to :memory: or TRASHRACK_DB_PATH).",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run end-to-end synthetic hydropower intake alignment demo.")

    bench_cmd = sub.add_parser(
        "bench",
        help="Measure streaming throughput, P95 batch latency, and tracemalloc peak memory.",
    )
    bench_cmd.add_argument("--items", type=int, default=400, help="Total sample count.")
    bench_cmd.add_argument("--batches", type=int, default=8, help="Number of streaming batches.")

    sub.add_parser(
        "fault-replay",
        aliases=["fuzz"],
        help="Verify five-mode numerical parity, padding isolation, retraction, and rollback.",
    )

    serve_cmd = sub.add_parser("serve", help="Start the standard-library ThreadingHTTPServer.")
    serve_cmd.add_argument("--host", default="127.0.0.1", help="Bind host address.")
    serve_cmd.add_argument("--port", type=int, default=8000, help="Bind port number.")
    return parser


def _print_json(payload: dict) -> None:
    sys.stdout.write(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n")


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    engine = TrashrackAlignmentEngine(db_path=args.db_path)

    try:
        if args.command == "demo":
            result = engine.run_demo()
            _print_json(result)
            return 0 if result["parity"]["passed"] else 1

        if args.command == "bench":
            report = engine.run_bench(items=args.items, batches=args.batches)
            _print_json(report.to_dict())
            return 0

        if args.command in ("fault-replay", "fuzz"):
            report = engine.run_fault_replay()
            _print_json(report.to_dict())
            return 0 if report.passed else 1

        if args.command == "serve":
            server = build_http_server(args.host, args.port, engine)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass
            finally:
                server.server_close()
            return 0
    finally:
        engine.close()

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
