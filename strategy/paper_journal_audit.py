"""Read-only integrity audit for realized PAPER trade journals.

The audit compares authoritative CLOSED trade records with the dedicated
closed-trade journal and the bounded dashboard history. It never mutates
storage and never changes trading decisions.

A missing row is only a confirmed integrity issue while the corresponding
journal is known not to have reached its retention limit. Once a bounded
journal is full, an absent older row is classified as retention-limited and
the audit reports incomplete coverage rather than a false corruption alert.
"""
from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any

DEFAULT_CLOSED_JOURNAL_LIMIT = 500
DEFAULT_HISTORY_JOURNAL_LIMIT = 100

_COMPARE_FIELDS = (
    "mode", "status", "ticker", "side", "volume", "entry_price",
    "exit_price", "pnl", "total_commission_rub", "exit_reason",
)


def _row(value: Any) -> dict[str, Any] | None:
    if isinstance(value, Mapping):
        return dict(value)
    if isinstance(value, (str, bytes, bytearray)):
        try:
            decoded = json.loads(value)
        except (json.JSONDecodeError, TypeError, UnicodeDecodeError):
            return None
        return dict(decoded) if isinstance(decoded, Mapping) else None
    return None


def _paper(row: Mapping[str, Any]) -> bool:
    mode = str(row.get("mode") or "").strip().upper()
    if mode == "LIVE":
        return False
    if mode == "PAPER":
        return True
    trade_id = str(row.get("id") or row.get("position_id") or "").strip()
    return trade_id.startswith(("PAPER_", "TRADE_"))


def _same_value(left: Any, right: Any) -> bool:
    if isinstance(left, bool) or isinstance(right, bool):
        return type(left) is type(right) and left == right
    if isinstance(left, (int, float)) and isinstance(right, (int, float)):
        a, b = float(left), float(right)
        return math.isfinite(a) and math.isfinite(b) and math.isclose(
            a, b, rel_tol=1e-9, abs_tol=1e-8,
        )
    return left == right


def _index(rows: Iterable[Any]) -> tuple[dict[str, list[dict[str, Any]]], int]:
    indexed: dict[str, list[dict[str, Any]]] = defaultdict(list)
    malformed = 0
    for raw in rows:
        row = _row(raw)
        if row is None:
            malformed += 1
            continue
        if not _paper(row):
            continue
        trade_id = str(row.get("id") or row.get("position_id") or "").strip()
        if trade_id:
            indexed[trade_id].append(row)
        else:
            malformed += 1
    return dict(indexed), malformed


def audit_paper_close_journals(
    trade_records: Iterable[Any],
    closed_journal: Iterable[Any],
    history_journal: Iterable[Any],
    *,
    closed_journal_limit: int = DEFAULT_CLOSED_JOURNAL_LIMIT,
    history_journal_limit: int = DEFAULT_HISTORY_JOURNAL_LIMIT,
) -> dict[str, Any]:
    """Compare exact PAPER trade IDs, respecting each journal's retention cap."""
    if (
        isinstance(closed_journal_limit, bool)
        or not isinstance(closed_journal_limit, int)
        or closed_journal_limit < 1
        or isinstance(history_journal_limit, bool)
        or not isinstance(history_journal_limit, int)
        or history_journal_limit < 1
    ):
        raise ValueError("PAPER journal retention limits must be positive integers")

    # Materialize once: the raw lengths determine whether a bounded journal
    # may have evicted older records, while _index filters PAPER rows only.
    closed_raw = list(closed_journal)
    history_raw = list(history_journal)
    closed_saturated = len(closed_raw) >= closed_journal_limit
    history_saturated = len(history_raw) >= history_journal_limit

    closed_records = []
    malformed_records = 0
    key_identity_conflicts: set[str] = set()
    for raw in trade_records:
        row = _row(raw)
        if row is None:
            malformed_records += 1
            continue
        if not _paper(row):
            continue

        trade_id = str(row.get("id") or row.get("position_id") or "").strip()
        journal_key_id = str(row.get("_journal_key_id") or "").strip()
        if journal_key_id and trade_id and journal_key_id != trade_id:
            key_identity_conflicts.update((journal_key_id, trade_id))

        if str(row.get("status") or "").strip().upper() == "CLOSED":
            if trade_id:
                row["id"] = trade_id
                closed_records.append(row)
            else:
                malformed_records += 1

    authoritative: dict[str, dict[str, Any]] = {}
    duplicate_records: list[str] = []
    for row in closed_records:
        trade_id = row["id"]
        if trade_id in authoritative:
            duplicate_records.append(trade_id)
        else:
            authoritative[trade_id] = row

    closed, malformed_closed = _index(closed_raw)
    history, malformed_history = _index(history_raw)
    issues: list[dict[str, str]] = []
    retention_limited: dict[str, list[str]] = {
        "CLOSED_JOURNAL": [],
        "HISTORY": [],
    }

    def issue(code: str, trade_id: str) -> None:
        issues.append({"code": code, "trade_id": trade_id})

    for trade_id in sorted(set(duplicate_records)):
        issue("DUPLICATE_AUTHORITATIVE_CLOSED_RECORD", trade_id)

    for trade_id in sorted(key_identity_conflicts):
        issue("TRADE_ID_STORAGE_KEY_MISMATCH", trade_id)

    for label, journal in (("CLOSED_JOURNAL", closed), ("HISTORY", history)):
        for trade_id, rows in journal.items():
            if len(rows) > 1:
                issue(f"DUPLICATE_{label}_ENTRY", trade_id)
            if trade_id not in authoritative:
                issue(f"ORPHAN_{label}_ENTRY", trade_id)

    journal_specs = (
        ("CLOSED_JOURNAL", closed, closed_saturated),
        ("HISTORY", history, history_saturated),
    )
    for trade_id, record in authoritative.items():
        for label, journal, saturated in journal_specs:
            rows = journal.get(trade_id, [])
            if not rows:
                if saturated:
                    retention_limited[label].append(trade_id)
                else:
                    issue(f"MISSING_{label}_ENTRY", trade_id)
                continue
            for journal_row in rows:
                conflicts = [
                    field for field in _COMPARE_FIELDS
                    if field in record and field in journal_row
                    and not _same_value(record[field], journal_row[field])
                ]
                if conflicts:
                    issue(f"CONFLICTING_{label}_PAYLOAD", trade_id)
                    break

    retention_limited_count = sum(len(ids) for ids in retention_limited.values())
    malformed_count = malformed_records + malformed_closed + malformed_history
    return {
        # healthy means no known integrity defect; complete separately states
        # whether retention limits prevent a full missing-row assessment.
        "healthy": not issues and malformed_count == 0,
        "complete": retention_limited_count == 0,
        "status": (
            "ISSUES_FOUND" if issues or malformed_count
            else "INCOMPLETE_RETENTION" if retention_limited_count
            else "HEALTHY"
        ),
        "authoritative_closed_paper_trades": len(authoritative),
        "closed_journal_unique_trades": len(closed),
        "history_unique_paper_trades": len(history),
        "closed_journal_row_count": len(closed_raw),
        "history_journal_row_count": len(history_raw),
        "closed_journal_limit": closed_journal_limit,
        "history_journal_limit": history_journal_limit,
        "closed_journal_saturated": closed_saturated,
        "history_journal_saturated": history_saturated,
        "retention_limited_missing_closed_journal_entries": len(
            retention_limited["CLOSED_JOURNAL"],
        ),
        "retention_limited_missing_history_entries": len(
            retention_limited["HISTORY"],
        ),
        "retention_limited_missing_entries": {
            label: ids[:200] for label, ids in retention_limited.items()
        },
        "duplicate_authoritative_records": len(duplicate_records),
        "malformed_authoritative_records": malformed_records,
        "malformed_closed_journal_rows": malformed_closed,
        "malformed_history_rows": malformed_history,
        "issue_count": len(issues),
        "issues": issues[:200],
    }
}
