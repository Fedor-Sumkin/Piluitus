"""Read-only audit of a published Futures diagnostic snapshot.

The report deliberately excludes account state, credentials and raw payload dumps.
It is suitable for a GitHub Actions artifact after a diagnostic upload.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sqlite3
from typing import Any, Iterable


def _json(value: Any) -> Any:
    try:
        return json.loads(value) if isinstance(value, str) else value
    except (TypeError, ValueError, json.JSONDecodeError):
        return None


def _read_only(path: Path) -> sqlite3.Connection:
    uri = path.resolve().as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=10.0)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA query_only=ON")
    return connection


def _tables(connection: sqlite3.Connection) -> set[str]:
    return {
        str(row[0])
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }


def _integrity(connection: sqlite3.Connection) -> str:
    row = connection.execute("PRAGMA quick_check").fetchone()
    return str(row[0]) if row else "NO_RESULT"


def _group_rows(
    connection: sqlite3.Connection,
    table: str,
    columns: tuple[str, ...],
) -> list[dict[str, Any]]:
    cols = ", ".join(f'"{column}"' for column in columns)
    group = ", ".join(f'"{column}"' for column in columns)
    query = (
        f'SELECT {cols}, COUNT(*) AS row_count FROM "{table}" '
        f"GROUP BY {group} ORDER BY row_count DESC"
    )
    return [dict(row) for row in connection.execute(query)]


def _research_database(path: Path) -> dict[str, Any]:
    connection = _read_only(path)
    try:
        tables = _tables(connection)
        result: dict[str, Any] = {
            "file": path.name,
            "size_bytes": path.stat().st_size,
            "integrity": _integrity(connection),
            "tables": {},
        }
        definitions = {
            "market_events": ("symbol", "event_type", "outcome"),
            "strategy_decisions": ("symbol", "status", "reason"),
            "paper_events": ("symbol", "event_type"),
            "system_metrics": ("component",),
            "runtime_events": ("level", "event_type"),
        }
        for table, groups in definitions.items():
            if table not in tables:
                continue
            count = int(connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
            times = connection.execute(
                f'SELECT MIN(recorded_at), MAX(recorded_at) FROM "{table}"'
            ).fetchone()
            result["tables"][table] = {
                "rows": count,
                "first_recorded_at": times[0],
                "last_recorded_at": times[1],
                "groups": _group_rows(connection, table, groups),
            }

        if "strategy_decisions" in tables:
            rows = connection.execute(
                "SELECT symbol,status,reason,payload_json,recorded_at "
                "FROM strategy_decisions ORDER BY recorded_at DESC LIMIT 10000"
            )
            confidence = []
            closed_bars = []
            reasons = Counter()
            decision_payloads = 0
            for row in rows:
                payload = _json(row["payload_json"])
                if not isinstance(payload, dict):
                    continue
                decision_payloads += 1
                for key in ("confidence", "score", "signal_confidence"):
                    value = payload.get(key)
                    if isinstance(value, (int, float)) and not isinstance(value, bool):
                        confidence.append(float(value))
                        break
                for key in ("closed_bar_count", "closed_bars", "bar_count"):
                    value = payload.get(key)
                    if isinstance(value, int) and not isinstance(value, bool):
                        closed_bars.append(value)
                        break
                for reason in payload.get("reasons", []) if isinstance(payload.get("reasons"), list) else []:
                    reasons[str(reason)] += 1
            result["strategy_payload_summary"] = {
                "parsed_rows": decision_payloads,
                "confidence_count": len(confidence),
                "confidence_min": min(confidence) if confidence else None,
                "confidence_max": max(confidence) if confidence else None,
                "closed_bar_count_min": min(closed_bars) if closed_bars else None,
                "closed_bar_count_max": max(closed_bars) if closed_bars else None,
                "payload_reasons": [
                    {"reason": key, "count": value}
                    for key, value in reasons.most_common(30)
                ],
            }

        if "market_events" in tables:
            reason_counts: Counter[str] = Counter()
            event_age_values: list[float] = []
            rows = connection.execute(
                "SELECT event_type,outcome,payload_json FROM market_events"
            )
            for row in rows:
                payload = _json(row["payload_json"])
                if not isinstance(payload, dict):
                    continue
                metrics = payload.get("last_event_metrics")
                if isinstance(metrics, dict):
                    for key, value in metrics.items():
                        if key in {"reason", "rejection_reason", "validation_reason"} and value:
                            reason_counts[str(value)] += int(payload.get("sample_count", 1) or 1)
                age = payload.get("last_exchange_event_age_sec")
                if isinstance(age, (int, float)) and not isinstance(age, bool):
                    event_age_values.append(float(age))
            result["market_event_payload_summary"] = {
                "last_event_reasons": [
                    {"reason": key, "count": value}
                    for key, value in reason_counts.most_common(30)
                ],
                "last_exchange_event_age_sample_count": len(event_age_values),
                "last_exchange_event_age_max_sec": max(event_age_values) if event_age_values else None,
            }
        return result
    finally:
        connection.close()


def _volume_database(path: Path) -> dict[str, Any]:
    connection = _read_only(path)
    try:
        tables = _tables(connection)
        result: dict[str, Any] = {
            "file": path.name,
            "size_bytes": path.stat().st_size,
            "integrity": _integrity(connection),
            "rows": [],
        }
        if "volume_diagnostics" not in tables:
            result["missing_table"] = "volume_diagnostics"
            return result
        rows = connection.execute(
            "SELECT symbol,event_type,payload,updated_at "
            "FROM volume_diagnostics ORDER BY symbol,event_type"
        )
        for row in rows:
            payload = _json(row["payload"])
            if not isinstance(payload, dict):
                result["rows"].append({
                    "symbol": row["symbol"],
                    "event_type": row["event_type"],
                    "payload_valid": False,
                })
                continue
            details = payload.get("sample_details")
            details = details if isinstance(details, list) else []
            source_counts = Counter(
                str(item.get("source") or "UNKNOWN")
                for item in details if isinstance(item, dict)
            )
            timestamp_fields = Counter(
                str(item.get("provider_timestamp_field") or "MISSING")
                for item in details if isinstance(item, dict)
            )
            sequence_fields = Counter(
                str(item.get("provider_sequence_field") or "MISSING")
                for item in details if isinstance(item, dict)
            )
            sides = Counter(
                str(item.get("side") or "UNKNOWN")
                for item in details if isinstance(item, dict)
            )
            examples = []
            for item in details[-5:]:
                if not isinstance(item, dict):
                    continue
                examples.append({
                    key: item.get(key)
                    for key in (
                        "quantity", "side", "price", "level_index",
                        "provider_timestamp", "provider_timestamp_field",
                        "provider_sequence", "provider_sequence_field",
                        "trade_id", "received_at_utc", "processing_at_utc",
                        "ingress_timestamp_available", "source",
                    )
                })
            result["rows"].append({
                "symbol": row["symbol"],
                "event_type": row["event_type"],
                "unit": payload.get("unit"),
                "event_count": payload.get("event_count"),
                "quantity_count": payload.get("quantity_count"),
                "events_without_quantity": payload.get("events_without_quantity"),
                "min_raw_quantity": payload.get("min_raw_quantity"),
                "max_raw_quantity": payload.get("max_raw_quantity"),
                "events_with_provider_timestamp": payload.get("events_with_provider_timestamp"),
                "events_with_provider_sequence": payload.get("events_with_provider_sequence"),
                "events_with_trade_id": payload.get("events_with_trade_id"),
                "events_with_ingress_timestamp": payload.get("events_with_ingress_timestamp"),
                "events_without_ingress_timestamp": payload.get("events_without_ingress_timestamp"),
                "quantity_samples_with_ingress_timestamp": payload.get("quantity_samples_with_ingress_timestamp"),
                "quantity_samples_without_ingress_timestamp": payload.get("quantity_samples_without_ingress_timestamp"),
                "first_received_at_utc": payload.get("first_received_at_utc"),
                "last_received_at_utc": payload.get("last_received_at_utc"),
                "last_processing_at_utc": payload.get("last_processing_at_utc"),
                "source_counts_in_retained_samples": dict(source_counts),
                "provider_timestamp_fields_in_retained_samples": dict(timestamp_fields),
                "provider_sequence_fields_in_retained_samples": dict(sequence_fields),
                "sides_in_retained_samples": dict(sides),
                "retained_sample_detail_count": len(details),
                "last_five_samples": examples,
                "updated_at": row["updated_at"],
            })
        return result
    finally:
        connection.close()


_FEED_RE = re.compile(
    r"\[FUTURES AUTO FEED\].*?state=(\w+).*?book_processed=(\d+)"
    r".*?trades_processed=(\d+).*?rejected=(\d+)"
)
_TIMESTAMP_RE = re.compile(r"^(\d{4}-\d\d-\d\d[ T][^ ]+)")
_LEVEL_RE = re.compile(r"\s(INFO|WARNING|ERROR|DEBUG)\s")


def _logs(repo_root: Path) -> dict[str, Any]:
    paths = [
        repo_root / "test-logs" / "futures.log",
        repo_root / "test-logs" / "diagnostics.jsonl",
    ]
    text_summary: dict[str, Any] = {}
    warnings: list[dict[str, str]] = []
    feed: list[dict[str, Any]] = []
    process_counters: dict[str, Counter[str]] = defaultdict(Counter)
    json_levels: Counter[str] = Counter()
    json_loggers: Counter[str] = Counter()
    for path in paths:
        if not path.is_file():
            continue
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        text_summary[path.name] = {"lines": len(lines), "size_bytes": path.stat().st_size}
        for line in lines:
            if path.name == "futures.log":
                match = _LEVEL_RE.search(line)
                level = match.group(1) if match else "UNKNOWN"
                process = "UNKNOWN"
                process_match = re.search(r"process(?:_id)?[ =:]+(\d+)", line)
                if process_match:
                    process = process_match.group(1)
                process_counters[process][level] += 1
                if level in {"WARNING", "ERROR"} and len(warnings) < 100:
                    warnings.append({"level": level, "message": line[:700]})
                found = _FEED_RE.search(line)
                if found:
                    feed.append({
                        "timestamp": line[:23],
                        "state": found.group(1),
                        "book_processed": int(found.group(2)),
                        "trades_processed": int(found.group(3)),
                        "rejected": int(found.group(4)),
                    })
            elif path.name == "diagnostics.jsonl":
                item = _json(line)
                if isinstance(item, dict):
                    json_levels[str(item.get("level") or "UNKNOWN")] += 1
                    json_loggers[str(item.get("logger") or "UNKNOWN")] += 1
    return {
        "files": text_summary,
        "process_log_levels": {
            process: dict(counts) for process, counts in sorted(process_counters.items())
        },
        "feed_samples": len(feed),
        "first_feed_sample": feed[0] if feed else None,
        "last_feed_samples": feed[-10:],
        "json_levels": dict(json_levels),
        "top_json_loggers": json_loggers.most_common(20),
        "warnings_and_errors_first_100": warnings,
    }


def build_audit(repo_root: Path) -> dict[str, Any]:
    log_dir = repo_root / "test-logs"
    research_paths = sorted(log_dir.glob("research_*.sqlite3"))
    legacy_research = log_dir / "research.sqlite3"
    if legacy_research.is_file():
        research_paths.append(legacy_research)
    volume_path = log_dir / "volume_diagnostics.sqlite3"
    return {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "repository": "Fedor-Sumkin/Piluitus",
        "branch": "futures",
        "logs": _logs(repo_root),
        "research_databases": [
            _research_database(path) for path in research_paths if path.is_file()
        ],
        "volume_database": (
            _volume_database(volume_path) if volume_path.is_file() else None
        ),
        "excluded_databases": [
            "data/futures/paper_state.sqlite3",
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repo-root", type=Path, default=Path.cwd())
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = build_audit(args.repo_root.resolve())
    rendered = json.dumps(report, ensure_ascii=False, indent=2, default=str)
    if args.output:
        args.output.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
