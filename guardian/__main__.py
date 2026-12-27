"""Guardian command-line entry point (foundation stage; no process control)."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys

from .config import load_config
from .incidents import build_incident_bundle, upload_incident_bundle
from .state_store import GuardianStateStore
from .telemetry import read_snapshot


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m guardian")
    subparsers = parser.add_subparsers(dest="command", required=True)
    validate = subparsers.add_parser("validate-config", help="validate Guardian TOML configuration")
    validate.add_argument("--config", default="guardian.toml")
    init = subparsers.add_parser("init-store", help="initialize Guardian-owned SQLite storage")
    init.add_argument("--config", default="guardian.toml")
    inspect = subparsers.add_parser("inspect-telemetry", help="read the latest fresh PAPER telemetry snapshot")
    inspect.add_argument("--config", default="guardian.toml")
    incident = subparsers.add_parser("incident", help="build a redacted PAPER incident bundle")
    incident.add_argument("--config", default="guardian.toml")
    incident.add_argument("--reason", required=True)
    incident.add_argument("--upload", action="store_true", help="upload bundle to the approved GitHub branch")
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
        if args.command == "incident":
            config_root = Path(args.config).expanduser().resolve().parent
            telemetry_path = Path(config.telemetry_path)
            if not telemetry_path.is_absolute():
                telemetry_path = config_root / telemetry_path
            bundle = build_incident_bundle(
                snapshot_path=telemetry_path,
                reason=args.reason,
                output_dir=config_root / "guardian_data" / "incidents",
                project_root=config_root,
            )
            if args.upload:
                url = upload_incident_bundle(bundle)
                print(f"Guardian incident uploaded: {url}")
            else:
                print(f"Guardian incident bundle created locally: {bundle}")
                print("Original logs were not modified. Re-run with --upload to send it to the approved branch.")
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
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"Guardian configuration/storage error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
