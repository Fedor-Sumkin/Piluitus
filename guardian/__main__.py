"""Guardian command-line entry point (foundation stage; no process control)."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

from .config import load_config
from .state_store import GuardianStateStore


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m guardian")
    subparsers = parser.add_subparsers(dest="command", required=True)
    validate = subparsers.add_parser("validate-config", help="validate Guardian TOML configuration")
    validate.add_argument("--config", default="guardian.toml")
    init = subparsers.add_parser("init-store", help="initialize Guardian-owned SQLite storage")
    init.add_argument("--config", default="guardian.toml")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config = load_config(Path(args.config))
        if args.command == "validate-config":
            print(
                "Guardian configuration valid "
                f"(mode={config.mode}, no_trade_threshold={config.triggers.no_trades_threshold_minutes}m)"
            )
            return 0
        database_path = Path(config.database_path)
        if not database_path.is_absolute():
            database_path = Path(args.config).expanduser().resolve().parent / database_path
        GuardianStateStore(database_path)
        print(f"Guardian SQLite store initialized: {database_path}")
        return 0
    except (OSError, ValueError) as exc:
        print(f"Guardian configuration/storage error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
