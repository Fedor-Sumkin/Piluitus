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
    trade_id = str(
        row.get("_journal_key_id") or row.get("id") or row.get("position_id") or ""
    ).strip()
    if mode == "LIVE":
        # A legacy PAPER storage key is an identity claim too. Do not silently
        # exclude a row whose payload contradicts that claim.
        return trade_id.startswith(("PAPER_", "TRADE_"))
    if mode == "PAPER":
        return True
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

    paper_rows: list[tuple[dict[str, Any], str, str, str, bool]] = []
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
        mode_conflict = (
            str(trade.get("mode") or "").strip().upper() == "LIVE"
            and journal_key.startswith(("PAPER_", "TRADE_"))
        )
        ticker = str(trade.get("ticker") or "").strip().upper().split("@")[0]
        paper_rows.append((trade, status, trade_id, journal_key, mode_conflict))

    # Count identities across the complete PAPER snapshot, not only OPEN rows.
    # An ID that appears as both OPEN and CLOSED is a contradictory lifecycle
    # state and must never be treated as a safely restored position.
    all_id_counts: dict[str, int] = {}
    all_key_counts: dict[str, int] = {}
    id_statuses: dict[str, set[str]] = {}
    for _, status, trade_id, journal_key, _ in paper_rows:
        if trade_id:
            all_id_counts[trade_id] = all_id_counts.get(trade_id, 0) + 1
            id_statuses.setdefault(trade_id, set()).add(status)
        if journal_key:
            all_key_counts[journal_key] = all_key_counts.get(journal_key, 0) + 1

    # The runtime cannot safely restore two simultaneously open positions for
    # one ticker. Detect collisions across the complete snapshot before
    # evaluating individual rows, so the verdict is independent of row order.
    open_rows = [row for row in paper_rows if row[1] == "OPEN"]
    id_counts: dict[str, int] = {}
    key_counts: dict[str, int] = {}
    ticker_counts: dict[str, int] = {}
    for trade, _, trade_id, journal_key, _ in open_rows:
        ticker = str(trade.get("ticker") or "").strip().upper().split("@")[0]
        if trade_id:
            id_counts[trade_id] = id_counts.get(trade_id, 0) + 1
        if journal_key:
            key_counts[journal_key] = key_counts.get(journal_key, 0) + 1
        if ticker:
            ticker_counts[ticker] = ticker_counts.get(ticker, 0) + 1

    closed_mode_conflict_count = 0
    mode_conflict_keys: list[str] = []
    for trade, status, trade_id, journal_key, mode_conflict in paper_rows:
        if mode_conflict:
            mode_conflict_keys.append(journal_key or trade_id or "<missing-id>")
        if status == "CLOSED":
            if mode_conflict:
                closed_mode_conflict_count += 1
            continue
        if status == "STALE_REVIEW":
            stale_review_ids.append(trade_id or journal_key or "<missing-id>")
            open_audits.append({
                "trade_id": trade_id or None,
                "journal_key_id": journal_key or None,
                "status": "REVIEW_REQUIRED",
                "reasons": (
                    ["STALE_REVIEW_POSITION", "PAPER_KEY_LIVE_MODE_CONFLICT"]
                    if mode_conflict else ["STALE_REVIEW_POSITION"]
                ),
            })
            open_review_required += 1
            continue
        if status != "OPEN":
            if status not in {"CLOSED"}:
                open_audits.append({
                    "trade_id": trade_id or None,
                    "journal_key_id": journal_key or None,
                    "status": "REVIEW_REQUIRED",
                    "reasons": ["UNSUPPORTED_PAPER_TRADE_STATUS"],
                })
                open_review_required += 1
            continue

        identity = audit_paper_restart_identity(journal_key, trade)
        position = audit_open_paper_position(
            trade,
            fallback_lot_size=trade.get("lot_size", 1),
        )
        reasons = list(identity["reasons"] + position["reasons"])
        if mode_conflict:
            reasons.append("PAPER_KEY_LIVE_MODE_CONFLICT")
        if trade_id and id_counts.get(trade_id, 0) > 1:
            reasons.append("DUPLICATE_OPEN_TRADE_ID")
        if journal_key and key_counts.get(journal_key, 0) > 1:
            reasons.append("DUPLICATE_OPEN_JOURNAL_KEY")
        if trade_id and all_id_counts.get(trade_id, 0) > 1:
            reasons.append("DUPLICATE_PAPER_TRADE_ID")
        if journal_key and all_key_counts.get(journal_key, 0) > 1:
            reasons.append("DUPLICATE_PAPER_JOURNAL_KEY")
        if trade_id and len(id_statuses.get(trade_id, set())) > 1:
            reasons.append("PAPER_TRADE_ID_STATE_CONFLICT")
        ticker = str(trade.get("ticker") or "").strip().upper().split("@")[0]
        if ticker and ticker_counts.get(ticker, 0) > 1:
            reasons.append("DUPLICATE_OPEN_TICKER")
        reasons = list(dict.fromkeys(reasons))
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
        + closed_mode_conflict_count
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
        "open_positions_audited": len(open_rows),
        "open_positions_verified": open_verified,
        "open_positions_requiring_review": open_review_required,
        "stale_review_positions": len(stale_review_ids),
        "stale_review_trade_ids": stale_review_ids[:200],
        "unsupported_trade_statuses": sum(
            1 for row in open_audits
            if "UNSUPPORTED_PAPER_TRADE_STATUS" in row.get("reasons", [])
        ),
        "duplicate_open_trade_ids": sum(
            1 for value in id_counts.values() if value > 1
        ),
        "duplicate_open_journal_keys": sum(
            1 for value in key_counts.values() if value > 1
        ),
        "duplicate_open_tickers": sum(
            1 for value in ticker_counts.values() if value > 1
        ),
        "duplicate_paper_trade_ids": sum(
            1 for value in all_id_counts.values() if value > 1
        ),
        "duplicate_paper_journal_keys": sum(
            1 for value in all_key_counts.values() if value > 1
        ),
        "paper_trade_id_state_conflicts": sum(
            1 for statuses in id_statuses.values() if len(statuses) > 1
        ),
        "paper_trade_id_state_conflict_ids": sorted(
            trade_id for trade_id, statuses in id_statuses.items()
            if len(statuses) > 1
        )[:200],
        "paper_mode_identity_conflicts": len(mode_conflict_keys),
        "paper_mode_identity_conflict_keys": mode_conflict_keys[:200],
        "malformed_paper_trade_rows": malformed_trade_rows,
        "issue_count": issue_count,
        "open_position_audits": open_audits[:200],
        "close_journal_audit": close_audit,
    }
