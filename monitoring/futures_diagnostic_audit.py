"""Read-only audit of a published Futures diagnostic snapshot.

The report deliberately excludes account state, credentials and raw payload dumps.
It is suitable for a GitHub Actions artifact after a diagnostic upload.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import json
from math import isfinite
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

        if "system_metrics" in tables:
            latest_metrics = connection.execute(
                "SELECT recorded_at,payload_json FROM system_metrics "
                "WHERE component='FUTURES_RUNTIME' "
                "ORDER BY recorded_at DESC,id DESC LIMIT 1"
            ).fetchone()
            if latest_metrics is not None:
                payload = _json(latest_metrics["payload_json"])
                payload = payload if isinstance(payload, dict) else {}
                result["latest_runtime_diagnostics"] = {
                    "recorded_at": latest_metrics["recorded_at"],
                    "research_pipeline": payload.get("research_pipeline", {}),
                    "feed_validation": payload.get("feed_validation", {}),
                    "automatic_data": payload.get("automatic_data", {}),
                    "paper_auto_start": payload.get("paper_auto_start", {}),
                    "paper_readiness": payload.get("paper_readiness", {}),
                    "journal": payload.get("journal", {}),
                }

        if "market_events" in tables:
            raw_samples_total = 0
            samples_by_group: dict[tuple[str, str, str], int] = defaultdict(int)
            rejection_reasons: Counter[str] = Counter()
            legacy_reason_fallbacks = 0
            last_exchange_ages: list[float] = []
            exchange_age_outliers: list[dict[str, Any]] = []
            rows = connection.execute(
                "SELECT symbol,event_type,outcome,recorded_at,payload_json FROM market_events"
            )
            for row in rows:
                payload = _json(row["payload_json"])
                if not isinstance(payload, dict):
                    continue
                count = payload.get("sample_count", 1)
                try:
                    sample_count = max(0, int(count))
                except (TypeError, ValueError, OverflowError):
                    sample_count = 1
                raw_samples_total += sample_count
                samples_by_group[(
                    str(row["symbol"]), str(row["event_type"]), str(row["outcome"])
                )] += sample_count

                reason_map = payload.get("rejection_reason_counts")
                if isinstance(reason_map, dict) and reason_map:
                    for reason, reason_count in reason_map.items():
                        try:
                            parsed_count = max(0, int(reason_count))
                        except (TypeError, ValueError, OverflowError):
                            continue
                        rejection_reasons[str(reason)] += parsed_count
                else:
                    metrics = payload.get("last_event_metrics")
                    reason = metrics.get("rejection_reason") if isinstance(metrics, dict) else None
                    if reason:
                        rejection_reasons[str(reason)] += sample_count
                        legacy_reason_fallbacks += sample_count

                age = payload.get("last_exchange_event_age_sec")
                if isinstance(age, (int, float)) and not isinstance(age, bool):
                    age_value = float(age)
                    last_exchange_ages.append(age_value)
                    exchange_age_outliers.append({
                        "symbol": str(row["symbol"]),
                        "event_type": str(row["event_type"]),
                        "outcome": str(row["outcome"]),
                        "recorded_at": row["recorded_at"],
                        "last_seen_at": payload.get("last_seen_at"),
                        "event_age_sec": age_value,
                        "sample_count": sample_count,
                    })

            result["market_event_sample_summary"] = {
                "aggregate_rows": result["tables"]["market_events"]["rows"],
                "raw_samples_total": raw_samples_total,
                "raw_samples_by_symbol_event_outcome": [
                    {
                        "symbol": symbol,
                        "event_type": event_type,
                        "outcome": outcome,
                        "sample_count": count,
                    }
                    for (symbol, event_type, outcome), count
                    in sorted(samples_by_group.items())
                ],
                "rejection_reason_counts": [
                    {"reason": key, "count": value}
                    for key, value in rejection_reasons.most_common(50)
                ],
                "legacy_reason_fallback_sample_count": legacy_reason_fallbacks,
                "aggregate_last_exchange_event_age_sample_count": len(last_exchange_ages),
                "aggregate_last_exchange_event_age_max_sec": (
                    max(last_exchange_ages) if last_exchange_ages else None
                ),
                "worst_exchange_event_age_aggregate_rows": sorted(
                    exchange_age_outliers,
                    key=lambda item: item["event_age_sec"],
                    reverse=True,
                )[:20],
            }

        if "strategy_decisions" in tables:
            rows = connection.execute(
                "SELECT symbol,status,reason,payload_json,recorded_at "
                "FROM strategy_decisions ORDER BY recorded_at"
            )
            sample_total = 0
            closed_bars: list[int] = []
            blockers: Counter[str] = Counter()
            evidence: Counter[str] = Counter()
            setups: Counter[str] = Counter()
            directions: Counter[str] = Counter()
            structure_reasons: Counter[str] = Counter()
            metric_ranges: dict[str, dict[str, float | int]] = {}
            parsed_rows = 0
            for row in rows:
                payload = _json(row["payload_json"])
                if not isinstance(payload, dict):
                    continue
                parsed_rows += 1
                try:
                    sample_count = max(0, int(payload.get("sample_count", 1) or 1))
                except (TypeError, ValueError, OverflowError):
                    sample_count = 1
                sample_total += sample_count

                closed = payload.get("closed_bar_count")
                if isinstance(closed, int) and not isinstance(closed, bool):
                    closed_bars.append(closed)

                for key, counter in (
                    ("blockers", blockers),
                    ("evidence", evidence),
                ):
                    values = payload.get(key)
                    if isinstance(values, list):
                        for value in values:
                            counter[str(value)] += sample_count
                for key, counter in (
                    ("setup", setups),
                    ("direction", directions),
                    ("structure_reason", structure_reasons),
                ):
                    value = payload.get(key)
                    if value not in (None, ""):
                        counter[str(value)] += sample_count

                raw_ranges = payload.get("metric_ranges")
                if not isinstance(raw_ranges, dict):
                    continue
                for name, raw_range in raw_ranges.items():
                    if not isinstance(raw_range, dict):
                        continue
                    values = [
                        raw_range.get(field)
                        for field in ("min", "max", "last")
                    ]
                    numeric = [
                        float(value) for value in values
                        if isinstance(value, (int, float)) and not isinstance(value, bool)
                    ]
                    if not numeric:
                        continue
                    raw_sum = raw_range.get("sum")
                    raw_count = raw_range.get("count")
                    try:
                        metric_sum = float(raw_sum)
                        metric_count = int(raw_count)
                        has_mean = (
                            isinstance(raw_sum, (int, float))
                            and not isinstance(raw_sum, bool)
                            and isinstance(raw_count, int)
                            and not isinstance(raw_count, bool)
                            and metric_count > 0
                        )
                    except (TypeError, ValueError, OverflowError):
                        has_mean = False
                        metric_sum = 0.0
                        metric_count = 0
                    target = metric_ranges.setdefault(
                        str(name),
                        {
                            "min": min(numeric),
                            "max": max(numeric),
                            "last": numeric[-1],
                            "aggregate_rows": 0,
                            "_mean_sum": 0.0,
                            "_mean_count": 0,
                            "_mean_complete": True,
                        },
                    )
                    target["min"] = min(float(target["min"]), min(numeric))
                    target["max"] = max(float(target["max"]), max(numeric))
                    target["last"] = float(raw_range.get("last", numeric[-1]))
                    target["aggregate_rows"] = int(target["aggregate_rows"]) + 1
                    has_mean = has_mean and isfinite(metric_sum)
                    if has_mean and target["_mean_complete"]:
                        target["_mean_sum"] = float(target["_mean_sum"]) + metric_sum
                        target["_mean_count"] = int(target["_mean_count"]) + metric_count
                    else:
                        # If any aggregate row comes from an older schema without
                        # sum/count, do not report a misleading partial mean.
                        target["_mean_complete"] = False
            # Finalize means only after all decision rows have been aggregated.
            # Removing the private accumulator fields inside the row loop would
            # make the next row for the same metric fail with KeyError.
            for target in metric_ranges.values():
                if target.get("_mean_complete") and target.get("_mean_count", 0):
                    target["mean"] = (
                        float(target["_mean_sum"]) / int(target["_mean_count"])
                    )
                    target["mean_sample_count"] = int(target["_mean_count"])
                target.pop("_mean_sum", None)
                target.pop("_mean_count", None)
                target.pop("_mean_complete", None)

            def top(counter: Counter[str]) -> list[dict[str, Any]]:
                return [
                    {"value": key, "sample_count": value}
                    for key, value in counter.most_common(30)
                ]

            result["strategy_payload_summary"] = {
                "parsed_aggregate_rows": parsed_rows,
                "raw_observation_samples_total": sample_total,
                "closed_bar_count_min": min(closed_bars) if closed_bars else None,
                "closed_bar_count_max": max(closed_bars) if closed_bars else None,
                "setup_sample_counts": top(setups),
                "direction_sample_counts": top(directions),
                "structure_reason_sample_counts": top(structure_reasons),
                "blocker_sample_counts": top(blockers),
                "evidence_sample_counts": top(evidence),
                "metric_ranges": metric_ranges,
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
    log_dir = repo_root / "test-logs"
    text_paths = []
    if log_dir.is_dir():
        text_paths.extend(log_dir.glob("futures*.log"))
        text_paths.extend(log_dir.glob("diagnostics*.jsonl"))
    text_paths = sorted(
        (path for path in text_paths if path.is_file() and not path.is_symlink()),
        key=lambda path: (path.stat().st_mtime_ns, path.name),
    )

    text_summary: dict[str, Any] = {}
    warnings: list[dict[str, str]] = []
    feed: list[dict[str, Any]] = []
    process_counters: dict[str, Counter[str]] = defaultdict(Counter)
    current_process = "UNKNOWN"
    json_levels: Counter[str] = Counter()
    json_loggers: Counter[str] = Counter()
    for path in text_paths:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        text_summary[path.name] = {"lines": len(lines), "size_bytes": path.stat().st_size}
        for line in lines:
            if path.name.startswith("futures") and path.name.endswith(".log"):
                started = re.search(r"Started server process\s*\[(\d+)\]", line)
                if started:
                    current_process = started.group(1)
                process_match = re.search(
                    r"(?:process_id|process)\s*[=:]\s*(\d+)", line
                )
                process = process_match.group(1) if process_match else current_process
                match = _LEVEL_RE.search(line)
                level = match.group(1) if match else "UNKNOWN"
                process_counters[process][level] += 1
                if level in {"WARNING", "ERROR"} and len(warnings) < 100:
                    warnings.append({"level": level, "file": path.name, "message": line[:700]})
                found = _FEED_RE.search(line)
                if found:
                    feed.append({
                        "timestamp": line[:23],
                        "file": path.name,
                        "process_id": process,
                        "state": found.group(1),
                        "book_processed": int(found.group(2)),
                        "trades_processed": int(found.group(3)),
                        "rejected": int(found.group(4)),
                    })
            elif path.name.startswith("diagnostics") and path.name.endswith(".jsonl"):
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
