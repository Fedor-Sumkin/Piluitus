"""Read-only, unified integrity audit for a persisted PAPER session.

The audit joins restored OPEN positions with the authoritative close journal
audit. It reports inconsistencies for operators; it never repairs storage,
changes a position, or changes trading decisions.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from strategy.paper_journal_audit import audit_paper_close_journals
from strategy.paper_position_reconciliation import (
    audit_open_paper_position,
    audit_paper_restart_identity,
)


def _is_paper(row: Mapping[str, Any]) -> bool:
    mode = str(row.get("mode") or "").strip().upper()
    if mode == "LIVE":
        return False
    if mode == "PAPER":
        return True
    trade_id = str(row.get("id") or row.get("position_id") or "").strip()
    return trade_id.startswith(("PAPER_", "TRADE_"))


def audit_paper_session(
    trade_records: Iterable[Any],
    closed_journal: Iterable[Any],
    history_journal: Iterable[Any],
    *,
    closed_journal_limit: int = 500,
    history_journal_limit: int = 100,
) -> dict[str, Any]:
    """Audit OPEN restoration state and CLOSED journals as one PAPER session."""
    if isinstance(trade_records, (str, bytes, bytearray, Mapping)):
        raise ValueError("PAPER trade records must be an iterable of rows")
    try:
        records = list(trade_records)
    except TypeError as exc:
        raise ValueError("PAPER trade records must be iterable") from exc

    close_audit = audit_paper_close_journals(
        records,
        closed_journal,
        history_journal,
        closed_journal_limit=closed_journal_limit,
        history_journal_limit=history_journal_limit,
    )

    open_audits: list[dict[str, Any]] = []
    stale_review_ids: list[str] = []
    malformed_trade_rows = 0
    open_verified = 0
    open_review_required = 0

    for raw in records:
        if not isinstance(raw, Mapping):
            malformed_trade_rows += 1
            continue
        trade = dict(raw)
        if not _is_paper(trade):
            continue
        status = str(trade.get("status") or "").strip().upper()
        trade_id = str(trade.get("id") or trade.get("position_id") or "").strip()
        journal_key = str(trade.get("_journal_key_id") or trade_id).strip()

        if status == "STALE_REVIEW":
            stale_review_ids.append(trade_id or journal_key or "<missing-id>")
            open_audits.append({
                "trade_id": trade_id or None,
                "journal_key_id": journal_key or None,
                "status": "REVIEW_REQUIRED",
                "reasons": ["STALE_REVIEW_POSITION"],
            })
            open_review_required += 1
            continue
        if status != "OPEN":
            continue

        identity = audit_paper_restart_identity(journal_key, trade)
        position = audit_open_paper_position(
            trade,
            fallback_lot_size=trade.get("lot_size", 1),
        )
        reasons = list(dict.fromkeys(identity["reasons"] + position["reasons"]))
        valid = not reasons
        if valid:
            open_verified += 1
        else:
            open_review_required += 1
        open_audits.append({
            "trade_id": trade_id or None,
            "journal_key_id": journal_key or None,
            "status": "VERIFIED" if valid else "REVIEW_REQUIRED",
            "identity_audit": identity,
            "position_audit": position,
            "reasons": reasons,
        })

    open_audit_issues = sum(
        1 for row in open_audits if row["status"] != "VERIFIED"
    )
    close_issue_count = int(close_audit.get("issue_count", 0))
    close_malformed_count = sum(
        int(close_audit.get(key, 0) or 0)
        for key in (
            "malformed_authoritative_records",
            "malformed_closed_journal_rows",
            "malformed_history_rows",
        )
    )
    issue_count = (
        open_audit_issues + close_issue_count
        + close_malformed_count + malformed_trade_rows
    )
    healthy = (
        issue_count == 0
        and bool(close_audit.get("healthy", False))
    )
    complete = bool(close_audit.get("complete", False))
    status = (
        "ISSUES_FOUND" if not healthy
        else "INCOMPLETE_RETENTION" if not complete
        else "HEALTHY"
    )

    return {
        "status": status,
        "healthy": healthy,
        "complete": complete,
        "paper_trade_records": len(records),
        "open_positions_audited": len(open_audits) - len(stale_review_ids),
        "open_positions_verified": open_verified,
        "open_positions_requiring_review": open_review_required,
        "stale_review_positions": len(stale_review_ids),
        "stale_review_trade_ids": stale_review_ids[:200],
        "malformed_paper_trade_rows": malformed_trade_rows,
        "issue_count": issue_count,
        "open_position_audits": open_audits[:200],
        "close_journal_audit": close_audit,
    }
