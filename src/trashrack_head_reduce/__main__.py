"""Module entrypoint allowing `python3 -m trashrack_head_reduce <command>`."""

from __future__ import annotations

import os
import sys
from typing import Sequence

from .cli import main


def run_module_entrypoint(argv: Sequence[str] | None = None) -> int:
    """Normalizes runtime environment defaults and dispatches CLI subcommands."""
    effective_args = list(sys.argv[1:] if argv is None else argv)
    if not effective_args:
        effective_args = ["demo"]
    if "TRASHRACK_DB_PATH" not in os.environ:
        os.environ["TRASHRACK_DB_PATH"] = ":memory:"
    try:
        return main(effective_args)
    except KeyboardInterrupt:
        sys.stderr.write("Interrupted by user.\n")
        return 130
    except Exception as exc:  # pragma: no cover - defensive top-level guard
        sys.stderr.write(f"trashrack_head_reduce error: {exc}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(run_module_entrypoint())
