"""Read-only integrity audit for realized PAPER trade journals.

The audit compares authoritative CLOSED trade records with the dedicated
closed-trade journal and the bounded dashboard history. It never mutates
storage and never changes trading decisions.
"""
from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any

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
) -> dict[str, Any]:
    """Compare exact PAPER trade IDs and overlapping persisted fields."""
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
            # Report both identities: either one may be referenced by a journal
            # row, and neither should be silently treated as authoritative.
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

    closed, malformed_closed = _index(closed_journal)
    history, malformed_history = _index(history_journal)
    issues: list[dict[str, str]] = []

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

    for trade_id, record in authoritative.items():
        for label, journal in (("CLOSED_JOURNAL", closed), ("HISTORY", history)):
            rows = journal.get(trade_id, [])
            if not rows:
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

    return {
        "healthy": not issues and not any((
            malformed_records, malformed_closed, malformed_history,
        )),
        "authoritative_closed_paper_trades": len(authoritative),
        "closed_journal_unique_trades": len(closed),
        "history_unique_paper_trades": len(history),
        "duplicate_authoritative_records": len(duplicate_records),
        "malformed_authoritative_records": malformed_records,
        "malformed_closed_journal_rows": malformed_closed,
        "malformed_history_rows": malformed_history,
        "issue_count": len(issues),
        "issues": issues[:200],
    }
