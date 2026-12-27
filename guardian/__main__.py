"""Guardian command-line entry point (foundation stage; no process control)."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

from .config import load_config
from .state_store import GuardianStateStore
from .telemetry import TelemetryError, read_snapshot


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m guardian")
    subparsers = parser.add_subparsers(dest="command", required=True)
    validate = subparsers.add_parser("validate-config", help="validate Guardian TOML configuration")
    validate.add_argument("--config", default="guardian.toml")
    init = subparsers.add_parser("init-store", help="initialize Guardian-owned SQLite storage")
    init.add_argument("--config", default="guardian.toml")
    inspect = subparsers.add_parser("inspect-telemetry", help="read the latest fresh PAPER telemetry snapshot")
    inspect.add_argument("--config", default="guardian.toml")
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
        if args.command == "inspect-telemetry":
            telemetry_path = Path(config.telemetry_path)
            if not telemetry_path.is_absolute():
                telemetry_path = Path(args.config).expanduser().resolve().parent / telemetry_path
            snapshot = read_snapshot(telemetry_path)
            market = snapshot.get("market", {})
            strategy = snapshot.get("strategy", {})
            execution = snapshot.get("execution", {})
            print(
                "Fresh PAPER telemetry "
                f"(pid={snapshot['process']['pid']}, "
                f"feed_connected={market.get('feed_connected')}, "
                f"fresh_bbo={market.get('fresh_bbo_count')}, "
                f"signal_evaluated_window={strategy.get('signal_evaluation_count')}, "
                f"open_positions={len(execution.get('active_positions', []))})"
            )
            return 0
        database_path = Path(config.database_path)
        if not database_path.is_absolute():
            database_path = Path(args.config).expanduser().resolve().parent / database_path
        GuardianStateStore(database_path)
        print(f"Guardian SQLite store initialized: {database_path}")
        return 0
    except (OSError, ValueError, TelemetryError) as exc:
        print(f"Guardian configuration/storage error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
