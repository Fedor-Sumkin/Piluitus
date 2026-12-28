"""Guardian command-line entry point; watchdog remains read-only."""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
import time

from .config import load_config
from .incidents import build_incident_bundle, upload_incident_bundle
from .state_store import GuardianStateStore
from .telemetry import read_snapshot
from .watchdog import run_watch_cycle


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m guardian")
    subparsers = parser.add_subparsers(dest="command", required=True)
    validate = subparsers.add_parser("validate-config", help="validate Guardian TOML configuration")
    validate.add_argument("--config", default="guardian.toml")
    init = subparsers.add_parser("init-store", help="initialize Guardian-owned SQLite storage")
    init.add_argument("--config", default="guardian.toml")
    inspect = subparsers.add_parser("inspect-telemetry", help="read the latest fresh PAPER telemetry snapshot")
    inspect.add_argument("--config", default="guardian.toml")
    watch = subparsers.add_parser("watch", help="run the read-only PAPER process watchdog")
    watch.add_argument("--config", default="guardian.toml")
    watch.add_argument("--once", action="store_true", help="perform one observation cycle and exit")
    incident = subparsers.add_parser("incident", help="build a redacted PAPER incident bundle")
    incident.add_argument("--config", default="guardian.toml")
    incident.add_argument("--reason", required=True)
    incident.add_argument("--upload", action="store_true", help="upload bundle to the approved GitHub branch")
    return parser


def _resolve_path(config_value: str, config_root: Path) -> Path:
    path = Path(config_value).expanduser()
    return path if path.is_absolute() else config_root / path


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config_path = Path(args.config).expanduser().resolve()
        config_root = config_path.parent
        config = load_config(config_path)
        if args.command == "validate-config":
            print(
                "Guardian configuration valid "
                f"(mode={config.mode}, no_trade_threshold={config.triggers.no_trades_threshold_minutes}m)"
            )
            return 0
        if args.command == "incident":
            telemetry_path = _resolve_path(config.telemetry_path, config_root)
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
            snapshot = read_snapshot(_resolve_path(config.telemetry_path, config_root))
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

        database_path = _resolve_path(config.database_path, config_root)
        store = GuardianStateStore(database_path)
        if args.command == "init-store":
            print(f"Guardian SQLite store initialized: {database_path}")
            return 0
        if args.command == "watch":
            telemetry_path = _resolve_path(config.telemetry_path, config_root)
            while True:
                status = run_watch_cycle(telemetry_path, store)
                print(
                    f"Guardian watchdog: {status['state']} "
                    f"(reason={status['reason'] or 'none'}, pid={status['pid']})",
                    flush=True,
                )
                if args.once:
                    return 0 if status["state"] == "observing" else 1
                time.sleep(config.poll_interval_seconds)
    except KeyboardInterrupt:
        print("Guardian watchdog stopped by operator.")
        return 0
    except (OSError, ValueError, RuntimeError) as exc:
        print(f"Guardian configuration/storage error: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
