"""Durable, broker-independent futures PAPER position and portfolio state.

The store is intentionally isolated from broker clients and order routers.
All monetary arithmetic is Decimal; SQLite transactions make fill application
atomic and fill_id unique, so replayed execution events cannot double-count.
"""
from __future__ import annotations

import sqlite3
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Mapping, Sequence

from futures.contracts import FuturesContractSpec
from futures.economics import calculate_gross_pnl, calculate_required_margin


class FuturesPaperStateError(ValueError):
    """Raised when PAPER state input is invalid or cannot be reconciled."""


def _money(value: Any, name: str, *, allow_zero: bool = True) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPaperStateError(f"{name} must be numeric") from None
    if not result.is_finite() or (result < 0 if allow_zero else result <= 0):
        qualifier = "non-negative" if allow_zero else "positive"
        raise FuturesPaperStateError(f"{name} must be finite and {qualifier}")
    return result


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _exact_contract_symbol(value: Any) -> str:
    """Normalize a full futures identity; never infer a venue from a ticker."""
    symbol = str(value or "").strip().upper()
    if (
        not symbol or symbol.count("@") != 1
        or any(character.isspace() for character in symbol)
    ):
        raise FuturesPaperStateError("futures contract symbol must include an explicit MIC")
    ticker, mic = symbol.split("@", 1)
    if not ticker or not mic:
        raise FuturesPaperStateError("futures contract symbol must include an explicit MIC")
    return symbol


@dataclass(frozen=True, slots=True)
class FuturesPaperPosition:
    symbol: str
    side: str
    quantity: int
    average_entry_price: Decimal
    entry_fees_remaining: Decimal
    realized_pnl: Decimal
    margin_reserved: Decimal
    updated_at: str


@dataclass(frozen=True, slots=True)
class FuturesPaperFillResult:
    fill_id: str
    duplicate: bool
    closed_quantity: int
    opened_quantity: int
    realized_pnl_delta: Decimal
    position: FuturesPaperPosition | None


@dataclass(frozen=True, slots=True)
class FuturesPaperOrder:
    order_id: str
    symbol: str
    side: str
    quantity: int
    filled_quantity: int
    status: str
    created_at: str
    updated_at: str


@dataclass(frozen=True, slots=True)
class FuturesPaperReconciliation:
    consistent: bool
    issues: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class FuturesSessionRiskStats:
    realized_pnl: Decimal
    completed_trades: int
    consecutive_losses: int


@dataclass(frozen=True, slots=True)
class FuturesPaperLedgerSnapshot:
    """Immutable view of related PAPER ledger values read in one transaction."""

    positions: tuple[FuturesPaperPosition, ...]
    realized_pnl: Decimal
    fees_total: Decimal
    margin_reserved: Decimal
    session_risk_stats: FuturesSessionRiskStats | None = None


class FuturesPaperStateStore:
    """SQLite-backed PAPER ledger; never submits or queries broker orders."""

    ORDER_STATUSES = frozenset({
        "NEW", "WORKING", "PARTIAL", "FILLED", "CANCEL_PENDING",
        "CANCELLED", "REJECTED", "EXPIRED",
    })
    TERMINAL_ORDER_STATUSES = frozenset({"FILLED", "CANCELLED", "REJECTED", "EXPIRED"})
    ORDER_STATUS_TRANSITIONS = {
        "NEW": frozenset({"WORKING", "CANCEL_PENDING", "CANCELLED", "REJECTED", "EXPIRED"}),
        "WORKING": frozenset({"CANCEL_PENDING", "CANCELLED", "REJECTED", "EXPIRED"}),
        "PARTIAL": frozenset({"CANCEL_PENDING", "CANCELLED", "REJECTED", "EXPIRED"}),
        "CANCEL_PENDING": frozenset({"CANCELLED", "REJECTED", "EXPIRED"}),
    }

    def __init__(self, database_path: str | Path) -> None:
        if str(database_path) == ":memory:":
            raise FuturesPaperStateError("a durable file-backed database path is required")
        self.database_path = str(Path(database_path).expanduser())
        Path(self.database_path).resolve().parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=10.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 10000")
        return connection

    def _initialize(self) -> None:
        with self._connect() as db:
            db.execute("PRAGMA journal_mode = WAL")
            db.executescript("""
                CREATE TABLE IF NOT EXISTS positions (
                    symbol TEXT PRIMARY KEY,
                    side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
                    quantity INTEGER NOT NULL CHECK(quantity > 0),
                    average_entry_price TEXT NOT NULL,
                    entry_fees_remaining TEXT NOT NULL,
                    realized_pnl TEXT NOT NULL,
                    margin_reserved TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS fills (
                    fill_id TEXT PRIMARY KEY,
                    order_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    quantity INTEGER NOT NULL,
                    price TEXT NOT NULL,
                    fee TEXT NOT NULL,
                    applied_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS orders (
                    order_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL CHECK(side IN ('BUY','SELL')),
                    quantity INTEGER NOT NULL CHECK(quantity > 0),
                    filled_quantity INTEGER NOT NULL DEFAULT 0,
                    status TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS paper_execution_reports (
                    order_id TEXT PRIMARY KEY REFERENCES orders(order_id) ON DELETE CASCADE,
                    report_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS account (
                    singleton INTEGER PRIMARY KEY CHECK(singleton = 1),
                    realized_pnl TEXT NOT NULL,
                    fees_total TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS trade_outcomes (
                    close_fill_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    realized_pnl TEXT NOT NULL,
                    closed_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_trade_outcomes_closed_at
                    ON trade_outcomes(closed_at, close_fill_id);
                CREATE TABLE IF NOT EXISTS reconciliation_events (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    attempted_at TEXT NOT NULL,
                    source TEXT NOT NULL,
                    observed_at TEXT,
                    trusted INTEGER NOT NULL CHECK(trusted IN (0,1)),
                    consistent INTEGER NOT NULL CHECK(consistent IN (0,1)),
                    reasons_json TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_reconciliation_events_attempted
                    ON reconciliation_events(attempted_at);
                CREATE TABLE IF NOT EXISTS realized_events (
                    fill_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    realized_pnl_delta TEXT NOT NULL,
                    occurred_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_realized_events_occurred_at
                    ON realized_events(occurred_at, fill_id);
                INSERT OR IGNORE INTO account(singleton, realized_pnl, fees_total)
                VALUES(1, '0', '0');
            """)
            fill_columns = {
                row["name"] for row in db.execute("PRAGMA table_info(fills)")
            }
            if "sequence_id" not in fill_columns:
                db.execute("ALTER TABLE fills ADD COLUMN sequence_id INTEGER")
                legacy_ids = db.execute(
                    "SELECT fill_id FROM fills ORDER BY rowid"
                ).fetchall()
                for sequence_id, row in enumerate(legacy_ids, start=1):
                    db.execute(
                        "UPDATE fills SET sequence_id=? WHERE fill_id=?",
                        (sequence_id, row["fill_id"]),
                    )
            sequence_rows = db.execute(
                "SELECT fill_id, sequence_id FROM fills ORDER BY sequence_id"
            ).fetchall()
            sequence_ids = [row["sequence_id"] for row in sequence_rows]
            if any(
                isinstance(value, bool) or not isinstance(value, int) or value <= 0
                for value in sequence_ids
            ):
                raise FuturesPaperStateError(
                    "fill ledger contains a missing or invalid sequence_id; manual reconciliation required"
                )
            if len(sequence_ids) != len(set(sequence_ids)):
                raise FuturesPaperStateError(
                    "fill ledger contains duplicate sequence_id values; manual reconciliation required"
                )
            db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS idx_fills_sequence_id "
                "ON fills(sequence_id)"
            )
            db.execute(
                "CREATE INDEX IF NOT EXISTS idx_fills_order_id "
                "ON fills(order_id, sequence_id)"
            )
            db.executescript("""
                CREATE TRIGGER IF NOT EXISTS trg_fills_no_update
                BEFORE UPDATE ON fills
                BEGIN
                    SELECT RAISE(ABORT, 'PAPER fill ledger is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS trg_fills_no_delete
                BEFORE DELETE ON fills
                BEGIN
                    SELECT RAISE(ABORT, 'PAPER fill ledger is append-only');
                END;
                CREATE TRIGGER IF NOT EXISTS trg_paper_execution_reports_no_update
                BEFORE UPDATE ON paper_execution_reports
                BEGIN
                    SELECT RAISE(ABORT, 'PAPER execution reports are immutable');
                END;
                CREATE TRIGGER IF NOT EXISTS trg_paper_execution_reports_no_delete
                BEFORE DELETE ON paper_execution_reports
                BEGIN
                    SELECT RAISE(ABORT, 'PAPER execution reports are immutable');
                END;
            """)

    @staticmethod
    def _position(row: sqlite3.Row | None) -> FuturesPaperPosition | None:
        if row is None:
            return None
        return FuturesPaperPosition(
            symbol=row["symbol"], side=row["side"], quantity=int(row["quantity"]),
            average_entry_price=Decimal(row["average_entry_price"]),
            entry_fees_remaining=Decimal(row["entry_fees_remaining"]),
            realized_pnl=Decimal(row["realized_pnl"]),
            margin_reserved=Decimal(row["margin_reserved"]), updated_at=row["updated_at"],
        )

    @staticmethod
    def _order(row: sqlite3.Row | None) -> FuturesPaperOrder | None:
        if row is None:
            return None
        return FuturesPaperOrder(
            order_id=row["order_id"], symbol=row["symbol"], side=row["side"],
            quantity=int(row["quantity"]), filled_quantity=int(row["filled_quantity"]),
            status=row["status"], created_at=row["created_at"], updated_at=row["updated_at"],
        )

    def get_position(self, symbol: str) -> FuturesPaperPosition | None:
        with self._connect() as db:
            row = db.execute("SELECT * FROM positions WHERE symbol = ?", (symbol.strip().upper(),)).fetchone()
        return self._position(row)

    def get_position_and_cycle_id(
        self, symbol: str,
    ) -> tuple[FuturesPaperPosition | None, str | None]:
        """Read the current position and its opening fill from one SQLite snapshot."""
        contract_symbol = _exact_contract_symbol(symbol)
        with self._connect() as db:
            db.execute("BEGIN")
            fills = db.execute(
                "SELECT fill_id, side, quantity FROM fills WHERE symbol=? ORDER BY sequence_id",
                (contract_symbol,),
            ).fetchall()
            position_row = db.execute(
                "SELECT * FROM positions WHERE symbol=?",
                (contract_symbol,),
            ).fetchone()

        side = None
        quantity = 0
        cycle_id = None
        for fill in fills:
            fill_side = str(fill["side"])
            fill_quantity = int(fill["quantity"])
            if fill_side not in {"BUY", "SELL"} or fill_quantity <= 0:
                raise FuturesPaperStateError("fill ledger cannot establish position cycle")
            if quantity == 0:
                side, quantity, cycle_id = fill_side, fill_quantity, str(fill["fill_id"])
            elif side == fill_side:
                quantity += fill_quantity
            else:
                closed = min(quantity, fill_quantity)
                old_remaining = quantity - closed
                new_remaining = fill_quantity - closed
                if old_remaining:
                    quantity = old_remaining
                elif new_remaining:
                    side, quantity, cycle_id = fill_side, new_remaining, str(fill["fill_id"])
                else:
                    side, quantity, cycle_id = None, 0, None

        position = self._position(position_row)
        if position is None:
            if quantity:
                raise FuturesPaperStateError("fill ledger has an open cycle but position is missing")
            return None, None
        if (
            quantity != position.quantity
            or side != position.side
            or not cycle_id
        ):
            raise FuturesPaperStateError(
                "fill ledger position cycle does not match persisted position"
            )
        return position, cycle_id

    def get_position_cycle_id(self, symbol: str) -> str | None:
        """Return the opening fill ID for the currently persisted position cycle."""
        return self.get_position_and_cycle_id(symbol)[1]

    def get_order(self, order_id: str) -> FuturesPaperOrder | None:
        """Return one durable PAPER order by its local simulator ID."""
        with self._connect() as db:
            row = db.execute("SELECT * FROM orders WHERE order_id = ?", (str(order_id or "").strip(),)).fetchone()
        return self._order(row)

    def list_positions(self) -> tuple[FuturesPaperPosition, ...]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM positions ORDER BY symbol").fetchall()
        return tuple(self._position(row) for row in rows if row is not None)

    def read_portfolio_snapshot(
        self, *, session_start: datetime | None = None,
        session_end: datetime | None = None,
    ) -> FuturesPaperLedgerSnapshot:
        """Read account, positions and optional session-risk inputs atomically.

        The account row, open positions, realized events and completed outcomes
        all belong to one SQLite read snapshot. Risk gates must not combine
        values from opposite sides of a concurrent fill commit.
        """
        if (session_start is None) != (session_end is None):
            raise FuturesPaperStateError(
                "both session boundaries are required for a risk snapshot"
            )
        start_iso = end_iso = None
        if session_start is not None and session_end is not None:
            if (
                not isinstance(session_start, datetime)
                or not isinstance(session_end, datetime)
                or session_start.tzinfo is None
                or session_end.tzinfo is None
                or session_start.utcoffset() is None
                or session_end.utcoffset() is None
            ):
                raise FuturesPaperStateError("session boundaries must be timezone-aware")
            start = session_start.astimezone(timezone.utc)
            end = session_end.astimezone(timezone.utc)
            if end <= start:
                raise FuturesPaperStateError("session_end must be after session_start")
            start_iso, end_iso = start.isoformat(), end.isoformat()

        with self._connect() as db:
            db.execute("BEGIN")
            account_rows = db.execute(
                "SELECT realized_pnl, fees_total FROM account WHERE singleton=1"
            ).fetchall()
            if len(account_rows) != 1:
                raise FuturesPaperStateError(
                    "PAPER account ledger row is missing or duplicated"
                )
            position_rows = db.execute(
                "SELECT * FROM positions ORDER BY symbol"
            ).fetchall()
            account = account_rows[0]
            positions = tuple(
                position for row in position_rows
                if (position := self._position(row)) is not None
            )
            session_stats = None
            if start_iso is not None and end_iso is not None:
                outcomes = db.execute(
                    """SELECT realized_pnl FROM trade_outcomes
                       WHERE closed_at >= ? AND closed_at < ?
                       ORDER BY closed_at, close_fill_id""",
                    (start_iso, end_iso),
                ).fetchall()
                events = db.execute(
                    """SELECT realized_pnl_delta FROM realized_events
                       WHERE occurred_at >= ? AND occurred_at < ?
                       ORDER BY occurred_at, fill_id""",
                    (start_iso, end_iso),
                ).fetchall()
                outcome_values = [Decimal(row["realized_pnl"]) for row in outcomes]
                event_values = [Decimal(row["realized_pnl_delta"]) for row in events]
                streak = 0
                for value in reversed(outcome_values):
                    if value < 0:
                        streak += 1
                    else:
                        break
                session_stats = FuturesSessionRiskStats(
                    realized_pnl=sum(event_values, Decimal(0)),
                    completed_trades=len(outcome_values),
                    consecutive_losses=streak,
                )

            return FuturesPaperLedgerSnapshot(
                positions=positions,
                realized_pnl=Decimal(account["realized_pnl"]),
                fees_total=Decimal(account["fees_total"]),
                margin_reserved=sum(
                    (position.margin_reserved for position in positions),
                    Decimal(0),
                ),
                session_risk_stats=session_stats,
            )

    def portfolio_totals(self) -> dict[str, Decimal]:
        """Return account totals derived from one consistent portfolio snapshot."""
        snapshot = self.read_portfolio_snapshot()
        return {
            "realized_pnl": snapshot.realized_pnl,
            "fees_total": snapshot.fees_total,
            "margin_reserved": snapshot.margin_reserved,
        }

    def completed_trade_totals(self) -> dict[str, Decimal | int]:
        """Return PnL/count from fully closed position cycles only."""
        with self._connect() as db:
            rows = db.execute(
                "SELECT realized_pnl FROM trade_outcomes ORDER BY closed_at, close_fill_id"
            ).fetchall()
        total = sum((Decimal(row["realized_pnl"]) for row in rows), Decimal(0))
        return {"count": len(rows), "realized_pnl": total}

    def list_completed_trades(self, *, limit: int = 100) -> tuple[dict[str, str | int | None], ...]:
        """Return the newest fully closed trade cycles for the operator dashboard."""
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
            raise FuturesPaperStateError("completed trade limit must be between 1 and 500")
        with self._connect() as db:
            rows = db.execute(
                """SELECT outcomes.close_fill_id, outcomes.symbol, outcomes.realized_pnl,
                          outcomes.closed_at, fills.order_id, fills.price, fills.quantity
                   FROM trade_outcomes AS outcomes
                   LEFT JOIN fills ON fills.fill_id = outcomes.close_fill_id
                   ORDER BY outcomes.closed_at DESC, outcomes.close_fill_id DESC
                   LIMIT ?""",
                (limit,),
            ).fetchall()
        return tuple({
            "close_fill_id": str(row["close_fill_id"]),
            "symbol": str(row["symbol"]),
            "realized_pnl": str(Decimal(row["realized_pnl"])),
            "closed_at": str(row["closed_at"]),
            "order_id": str(row["order_id"]) if row["order_id"] is not None else None,
            "exit_price": str(row["price"]) if row["price"] is not None else None,
            "exit_quantity": int(row["quantity"]) if row["quantity"] is not None else None,
        } for row in rows)

    def completed_trade_pnl_for_order(self, order_id: str, symbol: str) -> Decimal:
        """Return the completed-cycle PnL created by one local exit order.

        Never derive a trade result from the account-wide PnL delta: unrelated
        positions may close concurrently while this order is committed or recovered.
        """
        order_key = str(order_id or "").strip()
        contract_symbol = _exact_contract_symbol(symbol)
        if not order_key:
            raise FuturesPaperStateError("order_id is required for completed trade lookup")
        with self._connect() as db:
            rows = db.execute(
                """SELECT outcomes.close_fill_id, outcomes.symbol, outcomes.realized_pnl
                   FROM trade_outcomes AS outcomes
                   JOIN fills ON fills.fill_id = outcomes.close_fill_id
                   WHERE fills.order_id=? AND outcomes.symbol=?
                   ORDER BY outcomes.close_fill_id""",
                (order_key, contract_symbol),
            ).fetchall()
        if len(rows) != 1:
            raise FuturesPaperStateError(
                "PAPER exit order must link to exactly one completed trade cycle"
            )
        try:
            realized_pnl = Decimal(rows[0]["realized_pnl"])
        except (InvalidOperation, TypeError, ValueError):
            raise FuturesPaperStateError(
                "completed trade PnL for PAPER exit order is invalid"
            ) from None
        if not realized_pnl.is_finite():
            raise FuturesPaperStateError(
                "completed trade PnL for PAPER exit order is invalid"
            )
        return realized_pnl

    def apply_fill(
        self, *, spec: FuturesContractSpec, fill_id: str, order_id: str,
        side: str, quantity: int, price: Decimal | str | int | float,
        fee: Decimal | str | int | float,
    ) -> FuturesPaperFillResult:
        """Apply one fill atomically; duplicate fill IDs are acknowledged, not replayed."""
        contract_symbol = _exact_contract_symbol(spec.symbol)
        fill_id = str(fill_id or "").strip()
        order_id = str(order_id or "").strip()
        if not fill_id or not order_id:
            raise FuturesPaperStateError("fill_id and order_id are required")
        if side not in {"BUY", "SELL"}:
            raise FuturesPaperStateError("side must be BUY or SELL")
        if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
            raise FuturesPaperStateError("fill quantity must be a positive integer")
        if quantity % spec.quantity_step:
            raise FuturesPaperStateError("fill quantity is not aligned to contract quantity_step")
        fill_price = _money(price, "price", allow_zero=False)
        fill_fee = _money(fee, "fee")
        fill_tick = spec.price_tick_for(fill_price)
        if fill_tick is None or fill_price % fill_tick:
            raise FuturesPaperStateError("fill price is not aligned to a verified contract price tick band")
        if not spec.has_complete_pnl_spec:
            raise FuturesPaperStateError("verified price_cost/tick_value is required for position accounting")

        timestamp = _now_iso()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT * FROM fills WHERE fill_id=?", (fill_id,)).fetchone()
            if existing:
                stored_identity = (
                    existing["order_id"], existing["symbol"], existing["side"],
                    int(existing["quantity"]),
                )
                expected_identity = (order_id, contract_symbol, side, quantity)
                try:
                    same_amounts = (
                        Decimal(existing["price"]) == fill_price
                        and Decimal(existing["fee"]) == fill_fee
                    )
                except (InvalidOperation, TypeError, ValueError):
                    same_amounts = False
                if stored_identity != expected_identity or not same_amounts:
                    raise FuturesPaperStateError("fill_id already exists with different fill data")
                row = db.execute("SELECT * FROM positions WHERE symbol=?", (contract_symbol,)).fetchone()
                db.commit()
                return FuturesPaperFillResult(fill_id, True, 0, 0, Decimal(0), self._position(row))

            order = db.execute("SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
            if order is None:
                raise FuturesPaperStateError("fill does not belong to a recorded PAPER order")
            if order["symbol"] != contract_symbol or order["side"] != side:
                raise FuturesPaperStateError("fill does not match the recorded order identity")
            if order["status"] in self.TERMINAL_ORDER_STATUSES:
                raise FuturesPaperStateError("cannot apply a fill to a terminal PAPER order")
            if int(order["quantity"]) % spec.quantity_step:
                raise FuturesPaperStateError("recorded order quantity is not aligned to contract quantity_step")
            remaining_order_quantity = int(order["quantity"]) - int(order["filled_quantity"])
            if quantity > remaining_order_quantity:
                raise FuturesPaperStateError("fill quantity exceeds the recorded order's remaining quantity")

            row = db.execute("SELECT * FROM positions WHERE symbol=?", (contract_symbol,)).fetchone()
            current = self._position(row)
            closed = opened = 0
            realized_delta = Decimal(0)
            remaining_qty = 0
            remaining_side = side
            average = fill_price
            entry_fees = Decimal(0)
            position_realized = Decimal(0)
            closed_trade_pnl: Decimal | None = None

            if current is None or current.side == side:
                old_qty = current.quantity if current else 0
                remaining_qty = old_qty + quantity
                average = (
                    fill_price if current is None
                    else (current.average_entry_price * old_qty + fill_price * quantity) / remaining_qty
                )
                entry_fees = (current.entry_fees_remaining if current else Decimal(0)) + fill_fee
                position_realized = current.realized_pnl if current else Decimal(0)
                opened = quantity
            else:
                closed = min(current.quantity, quantity)
                realized_gross = calculate_gross_pnl(
                    spec, current.average_entry_price, fill_price, closed, current.side
                )
                allocated_entry_fee = current.entry_fees_remaining * Decimal(closed) / Decimal(current.quantity)
                allocated_exit_fee = fill_fee * Decimal(closed) / Decimal(quantity)
                realized_delta = realized_gross - allocated_entry_fee - allocated_exit_fee
                position_realized = current.realized_pnl + realized_delta
                remaining_old = current.quantity - closed
                remaining_new = quantity - closed
                if remaining_old:
                    remaining_qty = remaining_old
                    remaining_side = current.side
                    average = current.average_entry_price
                    entry_fees = current.entry_fees_remaining - allocated_entry_fee
                elif remaining_new:
                    closed_trade_pnl = position_realized
                    remaining_qty = remaining_new
                    remaining_side = side
                    average = fill_price
                    entry_fees = fill_fee - allocated_exit_fee
                    opened = remaining_new
                    position_realized = Decimal(0)
                else:
                    closed_trade_pnl = position_realized
                    remaining_qty = 0
                    entry_fees = Decimal(0)

            next_fill_sequence = int(db.execute(
                "SELECT COALESCE(MAX(sequence_id), 0) + 1 FROM fills"
            ).fetchone()[0])
            db.execute(
                "INSERT INTO fills(fill_id,order_id,symbol,side,quantity,price,fee,applied_at,sequence_id) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (fill_id, order_id, contract_symbol, side, quantity, str(fill_price),
                 str(fill_fee), timestamp, next_fill_sequence),
            )
            if closed:
                db.execute(
                    "INSERT INTO realized_events(fill_id,symbol,realized_pnl_delta,occurred_at) VALUES(?,?,?,?)",
                    (fill_id, contract_symbol, str(realized_delta), timestamp),
                )
            if closed_trade_pnl is not None:
                db.execute(
                    "INSERT INTO trade_outcomes(close_fill_id,symbol,realized_pnl,closed_at) VALUES(?,?,?,?)",
                    (fill_id, contract_symbol, str(closed_trade_pnl), timestamp),
                )

            account_rows = db.execute(
                "SELECT singleton, realized_pnl, fees_total FROM account ORDER BY singleton"
            ).fetchall()
            account_matches = [row for row in account_rows if row["singleton"] == 1]
            if len(account_matches) != 1:
                raise FuturesPaperStateError(
                    "PAPER account ledger row is missing or duplicated"
                )
            account = account_matches[0]
            db.execute(
                "UPDATE account SET realized_pnl=?, fees_total=? WHERE singleton=1",
                (
                    str(Decimal(account["realized_pnl"]) + realized_delta),
                    str(Decimal(account["fees_total"]) + fill_fee),
                ),
            )

            if remaining_qty:
                margin = calculate_required_margin(spec, remaining_qty, remaining_side)
                db.execute("""
                    INSERT INTO positions(symbol,side,quantity,average_entry_price,entry_fees_remaining,
                                          realized_pnl,margin_reserved,updated_at)
                    VALUES(?,?,?,?,?,?,?,?)
                    ON CONFLICT(symbol) DO UPDATE SET side=excluded.side, quantity=excluded.quantity,
                      average_entry_price=excluded.average_entry_price,
                      entry_fees_remaining=excluded.entry_fees_remaining,
                      realized_pnl=excluded.realized_pnl, margin_reserved=excluded.margin_reserved,
                      updated_at=excluded.updated_at
                """, (contract_symbol, remaining_side, remaining_qty, str(average), str(entry_fees),
                      str(position_realized), str(margin), timestamp))
            else:
                db.execute("DELETE FROM positions WHERE symbol=?", (contract_symbol,))

            if order is not None:
                new_filled = int(order["filled_quantity"]) + quantity
                if new_filled == int(order["quantity"]):
                    new_status = "FILLED"
                elif order["status"] == "CANCEL_PENDING":
                    # A fill can race with cancellation; keep cancellation pending
                    # until the broker/simulator confirms the terminal outcome.
                    new_status = "CANCEL_PENDING"
                else:
                    new_status = "PARTIAL"
                db.execute("UPDATE orders SET filled_quantity=?, status=?, updated_at=? WHERE order_id=?",
                           (new_filled, new_status, timestamp, order_id))
            new_row = db.execute("SELECT * FROM positions WHERE symbol=?", (contract_symbol,)).fetchone()
            db.commit()
            return FuturesPaperFillResult(
                fill_id, False, closed, opened, realized_delta, self._position(new_row)
            )

    def record_order(
        self, *, order_id: str, symbol: str, side: str, quantity: int,
        status: str = "NEW", created_at: str | None = None,
        execution_report_json: str | None = None,
    ) -> FuturesPaperOrder:
        order_id = str(order_id or "").strip()
        symbol = _exact_contract_symbol(symbol)
        if not order_id or side not in {"BUY", "SELL"}:
            raise FuturesPaperStateError("valid order_id, symbol and side are required")
        if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
            raise FuturesPaperStateError("order quantity must be a positive integer")
        if status != "NEW":
            raise FuturesPaperStateError("new PAPER orders must start in NEW status")
        if execution_report_json is not None:
            if not isinstance(execution_report_json, str) or not execution_report_json.strip():
                raise FuturesPaperStateError("execution report payload must be non-empty JSON text")
            try:
                payload = json.loads(execution_report_json)
            except (TypeError, ValueError):
                raise FuturesPaperStateError("execution report payload is invalid JSON") from None
            if not isinstance(payload, dict):
                raise FuturesPaperStateError("execution report payload must be a JSON object")
            try:
                report_symbol = _exact_contract_symbol(payload.get("symbol"))
            except FuturesPaperStateError:
                report_symbol = ""
            if (
                report_symbol != symbol
                or payload.get("side") != side
                or type(payload.get("requested_quantity")) is not int
                or payload.get("requested_quantity") != quantity
            ):
                raise FuturesPaperStateError(
                    "execution report identity does not match its PAPER order"
                )
        now = _now_iso()
        created = created_at or now
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
            if existing is not None:
                if (existing["symbol"], existing["side"], int(existing["quantity"])) != (symbol, side, quantity):
                    raise FuturesPaperStateError("order_id already exists with different order parameters")
                row = existing
            else:
                db.execute(
                    "INSERT INTO orders(order_id,symbol,side,quantity,filled_quantity,status,created_at,updated_at) "
                    "VALUES(?,?,?,?,0,?,?,?)",
                    (order_id, symbol, side, quantity, status, created, now),
                )
                row = db.execute("SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()

            if execution_report_json is not None:
                saved_report = db.execute(
                    "SELECT report_json FROM paper_execution_reports WHERE order_id=?",
                    (order_id,),
                ).fetchone()
                if saved_report is None:
                    if existing is not None and (
                        existing["status"] != "NEW" or int(existing["filled_quantity"]) != 0
                    ):
                        raise FuturesPaperStateError(
                            "cannot attach an execution report to an order that has already advanced"
                        )
                    db.execute(
                        "INSERT INTO paper_execution_reports(order_id,report_json,created_at) VALUES(?,?,?)",
                        (order_id, execution_report_json, now),
                    )
                elif saved_report["report_json"] != execution_report_json:
                    raise FuturesPaperStateError(
                        "order_id already has a different persisted execution report"
                    )
        result = self._order(row)
        assert result is not None
        return result

    def get_execution_report(self, order_id: str) -> str | None:
        """Return the immutable simulator report reserved with a local PAPER order."""
        with self._connect() as db:
            row = db.execute(
                "SELECT report_json FROM paper_execution_reports WHERE order_id=?",
                (str(order_id or "").strip(),),
            ).fetchone()
        return str(row["report_json"]) if row is not None else None

    def update_order_status(self, order_id: str, status: str) -> FuturesPaperOrder:
        if status not in self.ORDER_STATUSES:
            raise FuturesPaperStateError("invalid PAPER order status")
        now = _now_iso()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
            if row is None:
                raise FuturesPaperStateError("unknown PAPER order_id")
            current = row["status"]
            if status == current:
                updated = row
            else:
                if current in self.TERMINAL_ORDER_STATUSES:
                    raise FuturesPaperStateError("terminal PAPER order status cannot be changed")
                if status not in self.ORDER_STATUS_TRANSITIONS.get(current, frozenset()):
                    raise FuturesPaperStateError(
                        f"invalid PAPER order status transition: {current}->{status}"
                    )
                db.execute(
                    "UPDATE orders SET status=?, updated_at=? WHERE order_id=?",
                    (status, now, order_id),
                )
                updated = db.execute("SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
        result = self._order(updated)
        assert result is not None
        return result

    def list_orders(self) -> tuple[FuturesPaperOrder, ...]:
        with self._connect() as db:
            rows = db.execute("SELECT * FROM orders ORDER BY created_at, order_id").fetchall()
        return tuple(self._order(row) for row in rows if row is not None)

    def list_recent_orders(self, *, limit: int = 50) -> tuple[FuturesPaperOrder, ...]:
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 500:
            raise FuturesPaperStateError("recent order limit must be between 1 and 500")
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM orders ORDER BY created_at DESC, order_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return tuple(self._order(row) for row in rows if row is not None)

    def find_stuck_orders(self, *, now: datetime, max_age_seconds: Decimal | str | int) -> tuple[FuturesPaperOrder, ...]:
        age_limit = _money(max_age_seconds, "max_age_seconds", allow_zero=False)
        if (
            not isinstance(now, datetime)
            or now.tzinfo is None
            or now.utcoffset() is None
        ):
            raise FuturesPaperStateError("now must be timezone-aware")
        cutoff = now.astimezone(timezone.utc).timestamp() - float(age_limit)
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM orders WHERE status NOT IN ('FILLED','CANCELLED','REJECTED','EXPIRED')"
            ).fetchall()
        stuck = []
        for row in rows:
            order = self._order(row)
            assert order is not None
            try:
                updated_at = datetime.fromisoformat(order.updated_at)
            except (TypeError, ValueError, OverflowError):
                # An undecodable timestamp cannot prove that the order is fresh.
                stuck.append(order)
                continue
            if updated_at.tzinfo is None or updated_at.utcoffset() is None:
                # Do not interpret naive timestamps in the host machine timezone.
                stuck.append(order)
                continue
            if updated_at.astimezone(timezone.utc).timestamp() <= cutoff:
                stuck.append(order)
        return tuple(stuck)

    def session_risk_stats(
        self, *, session_start: datetime, session_end: datetime
    ) -> FuturesSessionRiskStats:
        """Return session risk statistics from one atomic portfolio snapshot."""
        snapshot = self.read_portfolio_snapshot(
            session_start=session_start,
            session_end=session_end,
        )
        if snapshot.session_risk_stats is None:
            raise FuturesPaperStateError("session risk statistics were not included in the snapshot")
        return snapshot.session_risk_stats

    def audit_ledger(
        self, *, require_execution_reports: bool = False,
        require_fee_breakdown: bool = False,
    ) -> FuturesPaperReconciliation:
        """Read-only consistency audit for persisted PAPER fills and aggregates.

        Position economics are not recomputed: historical contract specifications
        are not part of this ledger, so doing so would require unsupported assumptions.
        All rows are read from one SQLite snapshot.
        """
        if not isinstance(require_execution_reports, bool) or not isinstance(require_fee_breakdown, bool):
            raise FuturesPaperStateError("strict ledger audit flags must be booleans")
        issues: list[str] = []

        def decimal_value(value: Any, label: str) -> Decimal | None:
            try:
                parsed = Decimal(str(value))
            except (InvalidOperation, TypeError, ValueError):
                issues.append(f"INVALID_DECIMAL:{label}")
                return None
            if not parsed.is_finite():
                issues.append(f"NON_FINITE_DECIMAL:{label}")
                return None
            return parsed

        def timestamp_value(value: Any, label: str) -> datetime | None:
            if not isinstance(value, str) or not value.strip():
                issues.append(f"INVALID_TIMESTAMP:{label}")
                return None
            try:
                parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
            except (TypeError, ValueError, OverflowError):
                issues.append(f"INVALID_TIMESTAMP:{label}")
                return None
            if parsed.tzinfo is None or parsed.utcoffset() is None:
                issues.append(f"NAIVE_TIMESTAMP:{label}")
                return None
            return parsed.astimezone(timezone.utc)

        with self._connect() as db:
            db.execute("BEGIN")
            # Full integrity_check additionally validates index/table consistency
            # and UNIQUE constraints; quick_check intentionally skips some checks.
            integrity_rows = db.execute("PRAGMA integrity_check").fetchall()
            for row in integrity_rows:
                result = str(row[0])
                if result.lower() != "ok":
                    issues.append(f"SQLITE_INTEGRITY:{result[:256]}")

            # Never issue ledger SELECTs against a partially deleted schema.
            existing_tables = {
                str(row["name"]) for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            required_tables = {
                "positions", "fills", "orders", "paper_execution_reports",
                "account", "trade_outcomes", "reconciliation_events",
                "realized_events",
            }
            missing_tables = sorted(required_tables - existing_tables)
            if missing_tables:
                issues.extend(f"MISSING_LEDGER_TABLE:{name}" for name in missing_tables)
                return FuturesPaperReconciliation(False, tuple(issues))

            # Validate the complete core column contract before any table-specific
            # SELECT. A damaged database must produce blockers, never leak
            # sqlite3.OperationalError into the startup/recovery path.
            required_columns = {
                "positions": {
                    "symbol", "side", "quantity", "average_entry_price",
                    "entry_fees_remaining", "realized_pnl", "margin_reserved",
                    "updated_at",
                },
                "fills": {
                    "fill_id", "order_id", "symbol", "side", "quantity",
                    "price", "fee", "applied_at", "sequence_id",
                },
                "orders": {
                    "order_id", "symbol", "side", "quantity", "filled_quantity",
                    "status", "created_at", "updated_at",
                },
                "paper_execution_reports": {"order_id", "report_json", "created_at"},
                "account": {"singleton", "realized_pnl", "fees_total"},
                "trade_outcomes": {"close_fill_id", "symbol", "realized_pnl", "closed_at"},
                "reconciliation_events": {
                    "id", "attempted_at", "source", "observed_at",
                    "trusted", "consistent", "reasons_json",
                },
                "realized_events": {"fill_id", "symbol", "realized_pnl_delta", "occurred_at"},
            }
            required_affinities = {
                "positions": {
                    "symbol": "TEXT", "side": "TEXT", "quantity": "INTEGER",
                    "average_entry_price": "TEXT", "entry_fees_remaining": "TEXT",
                    "realized_pnl": "TEXT", "margin_reserved": "TEXT",
                    "updated_at": "TEXT",
                },
                "fills": {
                    "fill_id": "TEXT", "order_id": "TEXT", "symbol": "TEXT",
                    "side": "TEXT", "quantity": "INTEGER", "price": "TEXT",
                    "fee": "TEXT", "applied_at": "TEXT", "sequence_id": "INTEGER",
                },
                "orders": {
                    "order_id": "TEXT", "symbol": "TEXT", "side": "TEXT",
                    "quantity": "INTEGER", "filled_quantity": "INTEGER",
                    "status": "TEXT", "created_at": "TEXT", "updated_at": "TEXT",
                },
                "paper_execution_reports": {
                    "order_id": "TEXT", "report_json": "TEXT", "created_at": "TEXT",
                },
                "account": {
                    "singleton": "INTEGER", "realized_pnl": "TEXT", "fees_total": "TEXT",
                },
                "trade_outcomes": {
                    "close_fill_id": "TEXT", "symbol": "TEXT",
                    "realized_pnl": "TEXT", "closed_at": "TEXT",
                },
                "reconciliation_events": {
                    "id": "INTEGER", "attempted_at": "TEXT", "source": "TEXT",
                    "observed_at": "TEXT", "trusted": "INTEGER",
                    "consistent": "INTEGER", "reasons_json": "TEXT",
                },
                "realized_events": {
                    "fill_id": "TEXT", "symbol": "TEXT",
                    "realized_pnl_delta": "TEXT", "occurred_at": "TEXT",
                },
            }

            def sqlite_affinity(declared_type: Any) -> str:
                value = str(declared_type or "").upper()
                if "INT" in value:
                    return "INTEGER"
                if any(token in value for token in ("CHAR", "CLOB", "TEXT")):
                    return "TEXT"
                if "BLOB" in value or not value.strip():
                    return "BLOB"
                if any(token in value for token in ("REAL", "FLOA", "DOUB")):
                    return "REAL"
                return "NUMERIC"

            required_not_null = {
                "positions": {
                    "side", "quantity", "average_entry_price", "entry_fees_remaining",
                    "realized_pnl", "margin_reserved", "updated_at",
                },
                "fills": {
                    "order_id", "symbol", "side", "quantity", "price", "fee", "applied_at",
                },
                "orders": {
                    "symbol", "side", "quantity", "filled_quantity", "status",
                    "created_at", "updated_at",
                },
                "paper_execution_reports": {"report_json", "created_at"},
                "account": {"realized_pnl", "fees_total"},
                "trade_outcomes": {"symbol", "realized_pnl", "closed_at"},
                "reconciliation_events": {"attempted_at", "source", "trusted", "consistent", "reasons_json"},
                "realized_events": {"symbol", "realized_pnl_delta", "occurred_at"},
            }
            schema_blocked = False
            for table_name, expected_columns in required_columns.items():
                column_rows = db.execute(
                    f"PRAGMA table_info('{table_name}')"
                ).fetchall()
                actual_columns = {str(column["name"]) for column in column_rows}
                for column_name in sorted(expected_columns - actual_columns):
                    issues.append(f"MISSING_LEDGER_COLUMN:{table_name}:{column_name}")
                    schema_blocked = True
                for column in column_rows:
                    column_name = str(column["name"])
                    expected_affinity = required_affinities[table_name].get(column_name)
                    if (
                        expected_affinity is not None
                        and sqlite_affinity(column["type"]) != expected_affinity
                    ):
                        issues.append(
                            f"INVALID_LEDGER_COLUMN_AFFINITY:{table_name}:{column_name}:"
                            f"expected={expected_affinity}:actual={sqlite_affinity(column['type'])}"
                        )
                        schema_blocked = True
                    if (
                        column_name in required_not_null[table_name]
                        and int(column["notnull"]) != 1
                    ):
                        issues.append(
                            f"INVALID_LEDGER_NOT_NULL:{table_name}:{column_name}"
                        )
                        schema_blocked = True
            if schema_blocked:
                return FuturesPaperReconciliation(False, tuple(issues))

            # Durable protections are part of the ledger contract, not just
            # initialization conveniences. Detect out-of-band schema drift.
            required_triggers = {
                "trg_fills_no_update", "trg_fills_no_delete",
                "trg_paper_execution_reports_no_update",
                "trg_paper_execution_reports_no_delete",
            }
            trigger_rows = {
                str(row["name"]): str(row["sql"] or "")
                for row in db.execute(
                    "SELECT name, sql FROM sqlite_master WHERE type='trigger'"
                ).fetchall()
            }
            trigger_contracts = {
                "trg_fills_no_update": ("before update on fills", "raise(abort", "append-only"),
                "trg_fills_no_delete": ("before delete on fills", "raise(abort", "append-only"),
                "trg_paper_execution_reports_no_update": (
                    "before update on paper_execution_reports", "raise(abort", "immutable"
                ),
                "trg_paper_execution_reports_no_delete": (
                    "before delete on paper_execution_reports", "raise(abort", "immutable"
                ),
            }
            for trigger_name in sorted(required_triggers):
                definition = trigger_rows.get(trigger_name)
                if definition is None:
                    issues.append(f"MISSING_LEDGER_IMMUTABILITY_TRIGGER:{trigger_name}")
                    continue
                normalized = " ".join(definition.lower().replace('"', "").split())
                required_fragments = trigger_contracts[trigger_name]
                if not all(fragment in normalized for fragment in required_fragments):
                    issues.append(f"INVALID_LEDGER_IMMUTABILITY_TRIGGER:{trigger_name}")

            required_primary_keys = {
                "positions": "symbol",
                "fills": "fill_id",
                "orders": "order_id",
                "paper_execution_reports": "order_id",
                "account": "singleton",
                "realized_events": "fill_id",
                "trade_outcomes": "close_fill_id",
            }
            for table_name, expected_column in required_primary_keys.items():
                primary_key_columns = [
                    str(column["name"])
                    for column in sorted(
                        db.execute(f"PRAGMA table_info('{table_name}')").fetchall(),
                        key=lambda column: int(column["pk"]),
                    )
                    if int(column["pk"]) > 0
                ]
                if primary_key_columns != [expected_column]:
                    issues.append(
                        f"INVALID_LEDGER_PRIMARY_KEY:{table_name}:{expected_column}"
                    )

            # Reports must retain their relational link to local PAPER orders.
            report_foreign_keys = db.execute(
                "PRAGMA foreign_key_list('paper_execution_reports')"
            ).fetchall()
            report_fk_contract = [
                (
                    int(row["seq"]), str(row["table"]), str(row["from"]),
                    str(row["to"]), str(row["on_update"]).upper(),
                    str(row["on_delete"]).upper(), str(row["match"]).upper(),
                )
                for row in report_foreign_keys
            ]
            expected_report_fk_contract = [
                (0, "orders", "order_id", "order_id", "NO ACTION", "CASCADE", "NONE")
            ]
            if report_fk_contract != expected_report_fk_contract:
                issues.append("INVALID_LEDGER_FOREIGN_KEY:paper_execution_reports.order_id")

            # The report-to-order link is the sole declared FK in the current
            # PAPER ledger schema. Unexpected relationships are schema drift,
            # even when the current rows happen not to violate them.
            for table_name in sorted(required_tables - {"paper_execution_reports"}):
                unexpected = db.execute(
                    f"PRAGMA foreign_key_list('{table_name}')"
                ).fetchall()
                if unexpected:
                    issues.append(f"UNEXPECTED_LEDGER_FOREIGN_KEY:{table_name}")
            foreign_key_violations = db.execute("PRAGMA foreign_key_check").fetchall()
            for violation in foreign_key_violations:
                issues.append(
                    "SQLITE_FOREIGN_KEY_VIOLATION:"
                    f"{str(violation['table'])}:{str(violation['rowid'])}:"
                    f"{str(violation['parent'])}:{str(violation['fkid'])}"
                )

            # Required lookup indexes are part of the durable ledger contract.
            # Validate their actual key columns and flags, not merely their names.
            index_contracts = (
                ("fills", "idx_fills_sequence_id", ("sequence_id",), True,
                 "MISSING_FILL_SEQUENCE_UNIQUENESS_INDEX",
                 "INVALID_FILL_SEQUENCE_UNIQUENESS_INDEX"),
                ("fills", "idx_fills_order_id", ("order_id", "sequence_id"), False,
                 "MISSING_FILLS_ORDER_LOOKUP_INDEX",
                 "INVALID_FILLS_ORDER_LOOKUP_INDEX"),
                ("trade_outcomes", "idx_trade_outcomes_closed_at",
                 ("closed_at", "close_fill_id"), False,
                 "MISSING_TRADE_OUTCOMES_LOOKUP_INDEX",
                 "INVALID_TRADE_OUTCOMES_LOOKUP_INDEX"),
                ("reconciliation_events", "idx_reconciliation_events_attempted",
                 ("attempted_at",), False,
                 "MISSING_RECONCILIATION_EVENTS_LOOKUP_INDEX",
                 "INVALID_RECONCILIATION_EVENTS_LOOKUP_INDEX"),
                ("realized_events", "idx_realized_events_occurred_at",
                 ("occurred_at", "fill_id"), False,
                 "MISSING_REALIZED_EVENTS_LOOKUP_INDEX",
                 "INVALID_REALIZED_EVENTS_LOOKUP_INDEX"),
            )
            for table_name, index_name, expected_columns, expected_unique, missing_code, invalid_code in index_contracts:
                index_rows = db.execute(
                    f"PRAGMA index_list('{table_name}')"
                ).fetchall()
                index_row = next(
                    (row for row in index_rows if str(row["name"]) == index_name),
                    None,
                )
                if index_row is None:
                    issues.append(missing_code)
                    continue
                index_columns = tuple(
                    str(row["name"])
                    for row in db.execute(
                        f"PRAGMA index_info('{index_name}')"
                    ).fetchall()
                )
                is_unique = int(index_row["unique"]) == 1
                is_partial = int(index_row["partial"]) == 1
                if (
                    index_columns != expected_columns
                    or is_unique != expected_unique
                    or is_partial
                ):
                    issues.append(invalid_code)

            fills = db.execute("SELECT * FROM fills ORDER BY sequence_id").fetchall()
            orders = db.execute("SELECT * FROM orders ORDER BY order_id").fetchall()
            execution_reports = db.execute(
                "SELECT * FROM paper_execution_reports ORDER BY order_id"
            ).fetchall()
            account_rows = db.execute(
                "SELECT singleton, realized_pnl, fees_total FROM account ORDER BY singleton"
            ).fetchall()
            account_matches = [row for row in account_rows if row["singleton"] == 1]
            account = account_matches[0] if len(account_matches) == 1 else None
            if len(account_matches) != 1:
                issues.append("INVALID_ACCOUNT_SINGLETON_ROW_COUNT")
            realized_events = db.execute(
                "SELECT * FROM realized_events ORDER BY rowid"
            ).fetchall()
            outcomes = db.execute(
                "SELECT * FROM trade_outcomes ORDER BY close_fill_id"
            ).fetchall()
            reconciliation_events = db.execute(
                "SELECT * FROM reconciliation_events ORDER BY id"
            ).fetchall()
            positions = db.execute("SELECT * FROM positions ORDER BY symbol").fetchall()
            sidecar_tables = {
                str(row["name"]) for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
            sidecar_names = {
                "futures_paper_exit_state", "futures_paper_exit_outcomes"
            }
            present_sidecars = sidecar_names & sidecar_tables
            sidecar_schema_blocked = False
            if present_sidecars and present_sidecars != sidecar_names:
                issues.append("PAPER_EXIT_SIDECAR_SCHEMA_INCOMPLETE")
                sidecar_schema_blocked = True

            sidecar_contracts = {
                "futures_paper_exit_state": {
                    "columns": {"symbol", "payload_json", "updated_at", "state_version"},
                    "not_null": {"payload_json", "updated_at", "state_version"},
                    "primary_key": ["symbol"],
                },
                "futures_paper_exit_outcomes": {
                    "columns": {"id", "symbol", "payload_json", "created_at"},
                    "not_null": {"symbol", "payload_json", "created_at"},
                    "primary_key": ["id"],
                },
            }
            if present_sidecars == sidecar_names:
                for table_name, contract in sidecar_contracts.items():
                    column_rows = db.execute(
                        f"PRAGMA table_info('{table_name}')"
                    ).fetchall()
                    actual_columns = {str(column["name"]) for column in column_rows}
                    for missing in sorted(contract["columns"] - actual_columns):
                        issues.append(f"MISSING_EXIT_SIDECAR_COLUMN:{table_name}:{missing}")
                        sidecar_schema_blocked = True
                    primary_key = [
                        str(column["name"])
                        for column in sorted(
                            column_rows, key=lambda column: int(column["pk"])
                        )
                        if int(column["pk"]) > 0
                    ]
                    if primary_key != contract["primary_key"]:
                        issues.append(f"INVALID_EXIT_SIDECAR_PRIMARY_KEY:{table_name}")
                        sidecar_schema_blocked = True
                    sidecar_affinities = {
                        "futures_paper_exit_state": {
                            "symbol": "TEXT", "payload_json": "TEXT",
                            "updated_at": "TEXT", "state_version": "INTEGER",
                        },
                        "futures_paper_exit_outcomes": {
                            "id": "INTEGER", "symbol": "TEXT",
                            "payload_json": "TEXT", "created_at": "TEXT",
                        },
                    }[table_name]
                    for column in column_rows:
                        name = str(column["name"])
                        expected_affinity = sidecar_affinities.get(name)
                        if (
                            expected_affinity is not None
                            and sqlite_affinity(column["type"]) != expected_affinity
                        ):
                            issues.append(
                                f"INVALID_EXIT_SIDECAR_COLUMN_AFFINITY:{table_name}:{name}:"
                                f"expected={expected_affinity}:actual={sqlite_affinity(column['type'])}"
                            )
                            sidecar_schema_blocked = True
                        if name in contract["not_null"] and int(column["notnull"]) != 1:
                            issues.append(
                                f"INVALID_EXIT_SIDECAR_NOT_NULL:{table_name}:{name}"
                            )
                            sidecar_schema_blocked = True
                    if table_name == "futures_paper_exit_state":
                        definition = db.execute(
                            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
                            (table_name,),
                        ).fetchone()
                        normalized_sql = " ".join(
                            str(definition["sql"] or "").lower().replace('"', "").split()
                        ) if definition else ""
                        if "check(state_version > 0)" not in normalized_sql:
                            issues.append("MISSING_EXIT_STATE_VERSION_CHECK")
                            sidecar_schema_blocked = True

            # Validate safety-critical CHECK clauses by their normalized SQL
            # contract. PRAGMA table_info alone does not expose CHECK semantics.
            check_contracts = {
                "positions": ("check(side in ('buy','sell'))", "check(quantity > 0)"),
                "orders": ("check(side in ('buy','sell'))", "check(quantity > 0)"),
                "account": ("check(singleton = 1)",),
                "reconciliation_events": (
                    "check(trusted in (0,1))", "check(consistent in (0,1))",
                ),
            }
            for table_name, fragments in check_contracts.items():
                definition = db.execute(
                    "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
                    (table_name,),
                ).fetchone()
                normalized_sql = " ".join(
                    str(definition["sql"] or "").lower().replace('"', "").split()
                ) if definition else ""
                for fragment in fragments:
                    if fragment not in normalized_sql:
                        issues.append(f"MISSING_LEDGER_CHECK:{table_name}:{fragment}")
                        schema_blocked = True
            if schema_blocked or sidecar_schema_blocked:
                return FuturesPaperReconciliation(False, tuple(issues))

            exit_state_rows = (
                db.execute(
                    "SELECT symbol,payload_json,updated_at,state_version "
                    "FROM futures_paper_exit_state ORDER BY symbol"
                ).fetchall()
                if "futures_paper_exit_state" in sidecar_tables else []
            )
            exit_outcome_rows = (
                db.execute(
                    "SELECT id,symbol,payload_json,created_at "
                    "FROM futures_paper_exit_outcomes ORDER BY id"
                ).fetchall()
                if "futures_paper_exit_outcomes" in sidecar_tables else []
            )


        # SQLite affinity is permissive: a damaged database can still contain
        # BLOBs or unexpected storage classes. Validate actual values before
        # converting identifiers, quantities, timestamps or exact decimals.
        storage_contracts = {
            "positions": {"text": ("symbol", "side", "average_entry_price", "entry_fees_remaining",
                "realized_pnl", "margin_reserved", "updated_at"), "integer": ("quantity",), "key": "symbol"},
            "fills": {"text": ("fill_id", "order_id", "symbol", "side", "price", "fee", "applied_at"),
                "integer": ("quantity", "sequence_id"), "key": "fill_id"},
            "orders": {"text": ("order_id", "symbol", "side", "status", "created_at", "updated_at"),
                "integer": ("quantity", "filled_quantity"), "key": "order_id"},
            "paper_execution_reports": {"text": ("order_id", "report_json", "created_at"),
                "integer": (), "key": "order_id"},
            "account": {"text": ("realized_pnl", "fees_total"), "integer": ("singleton",), "key": "singleton"},
            "trade_outcomes": {"text": ("close_fill_id", "symbol", "realized_pnl", "closed_at"),
                "integer": (), "key": "close_fill_id"},
            "reconciliation_events": {"text": ("attempted_at", "source", "reasons_json"),
                "integer": ("id", "trusted", "consistent"), "key": "id"},
            "realized_events": {"text": ("fill_id", "symbol", "realized_pnl_delta", "occurred_at"),
                "integer": (), "key": "fill_id"},
            "futures_paper_exit_state": {"text": ("symbol", "payload_json", "updated_at"),
                "integer": ("state_version",), "key": "symbol"},
            "futures_paper_exit_outcomes": {"text": ("symbol", "payload_json", "created_at"),
                "integer": ("id",), "key": "id"},
        }
        loaded_rows = {
            "positions": positions, "fills": fills, "orders": orders,
            "paper_execution_reports": execution_reports, "account": account_rows,
            "trade_outcomes": outcomes, "reconciliation_events": reconciliation_events,
            "realized_events": realized_events,
            "futures_paper_exit_state": exit_state_rows,
            "futures_paper_exit_outcomes": exit_outcome_rows,
        }
        for table_name, rows in loaded_rows.items():
            contract = storage_contracts[table_name]
            for row in rows:
                key_label = str(row[contract["key"]])[:96]
                for column_name in contract["text"]:
                    if not isinstance(row[column_name], str):
                        issues.append(
                            f"INVALID_LEDGER_STORAGE_CLASS:{table_name}:{column_name}:{key_label}"
                        )
                for column_name in contract["integer"]:
                    if type(row[column_name]) is not int:
                        issues.append(
                            f"INVALID_LEDGER_STORAGE_CLASS:{table_name}:{column_name}:{key_label}"
                        )
                if table_name == "reconciliation_events":
                    observed = row["observed_at"]
                    if observed is not None and not isinstance(observed, str):
                        issues.append(
                            f"INVALID_LEDGER_STORAGE_CLASS:reconciliation_events:observed_at:{key_label}"
                        )

        def audit_unique_keys(rows: Sequence[sqlite3.Row], field: str, table: str) -> None:
            seen: set[str] = set()
            duplicates: set[str] = set()
            for row in rows:
                value = str(row[field])
                if value in seen:
                    duplicates.add(value)
                seen.add(value)
            for value in sorted(duplicates):
                issues.append(f"DUPLICATE_LEDGER_KEY:{table}:{value}")

        audit_unique_keys(fills, "fill_id", "fills")
        audit_unique_keys(orders, "order_id", "orders")
        audit_unique_keys(execution_reports, "order_id", "paper_execution_reports")
        audit_unique_keys(realized_events, "fill_id", "realized_events")
        audit_unique_keys(outcomes, "close_fill_id", "trade_outcomes")
        audit_unique_keys(account_rows, "singleton", "account")

        sequence_ids: set[int] = set()
        for row in fills:
            sequence_id = row["sequence_id"]
            fill_id = str(row["fill_id"])
            if type(sequence_id) is not int or sequence_id <= 0:
                issues.append(f"INVALID_FILL_SEQUENCE:{fill_id}")
            elif sequence_id in sequence_ids:
                issues.append(f"DUPLICATE_FILL_SEQUENCE:{sequence_id}")
            else:
                sequence_ids.add(sequence_id)

        orders_by_id = {str(row["order_id"]): row for row in orders}
        reports_by_id = {str(row["order_id"]): row for row in execution_reports}
        if require_execution_reports:
            for order_id in sorted(set(orders_by_id) - set(reports_by_id)):
                issues.append(f"MISSING_PAPER_EXECUTION_REPORT:{order_id}")
        fills_by_id = {str(row["fill_id"]): row for row in fills}
        for row in orders:
            order_id = str(row["order_id"])
            try:
                _exact_contract_symbol(row["symbol"])
            except FuturesPaperStateError:
                issues.append(f"INVALID_ORDER_CONTRACT_IDENTITY:{order_id}")
            if row["side"] not in {"BUY", "SELL"}:
                issues.append(f"INVALID_ORDER_SIDE:{order_id}")
            try:
                order_quantity = int(row["quantity"])
                order_filled = int(row["filled_quantity"])
            except (TypeError, ValueError, OverflowError):
                order_quantity, order_filled = 0, -1
            if (
                order_quantity <= 0 or order_filled < 0
                or order_filled > order_quantity
                or isinstance(row["quantity"], float) and not float(row["quantity"]).is_integer()
                or isinstance(row["filled_quantity"], float) and not float(row["filled_quantity"]).is_integer()
            ):
                issues.append(f"INVALID_ORDER_QUANTITY:{order_id}")
            created = timestamp_value(row["created_at"], f"ORDER_CREATED_AT:{order_id}")
            updated = timestamp_value(row["updated_at"], f"ORDER_UPDATED_AT:{order_id}")
            if created is not None and updated is not None and updated < created:
                issues.append(f"ORDER_TIMESTAMP_REGRESSION:{order_id}")
        for row in fills:
            fill_id = str(row["fill_id"])
            try:
                _exact_contract_symbol(row["symbol"])
            except FuturesPaperStateError:
                issues.append(f"INVALID_FILL_CONTRACT_IDENTITY:{fill_id}")
            fill_at = timestamp_value(row["applied_at"], f"FILL_APPLIED_AT:{fill_id}")
            linked_order = orders_by_id.get(str(row["order_id"]))
            if linked_order is not None and fill_at is not None:
                order_created = timestamp_value(
                    linked_order["created_at"], f"ORDER_CREATED_AT:{row['order_id']}"
                )
                order_updated = timestamp_value(
                    linked_order["updated_at"], f"ORDER_UPDATED_AT:{row['order_id']}"
                )
                if order_created is not None and fill_at < order_created:
                    issues.append(f"FILL_BEFORE_ORDER_CREATED:{fill_id}:{row['order_id']}")
                if order_updated is not None and fill_at > order_updated:
                    issues.append(f"FILL_AFTER_ORDER_UPDATE:{fill_id}:{row['order_id']}")
        for row in positions:
            try:
                _exact_contract_symbol(row["symbol"])
            except FuturesPaperStateError:
                issues.append(f"INVALID_POSITION_CONTRACT_IDENTITY:{row['symbol']}")
        for report_row in execution_reports:
            order_id = str(report_row["order_id"])
            timestamp_value(report_row["created_at"], f"EXECUTION_REPORT_CREATED_AT:{order_id}")
            order_row = orders_by_id.get(order_id)
            if order_row is None:
                issues.append(f"ORPHAN_PAPER_EXECUTION_REPORT:{order_id}")
                continue
            report_created = timestamp_value(
                report_row["created_at"], f"EXECUTION_REPORT_CREATED_AT:{order_id}"
            )
            order_created = timestamp_value(
                order_row["created_at"], f"ORDER_CREATED_AT:{order_id}"
            )
            order_updated = timestamp_value(
                order_row["updated_at"], f"ORDER_UPDATED_AT:{order_id}"
            )
            if (
                report_created is not None and order_created is not None
                and report_created < order_created
            ):
                issues.append(f"EXECUTION_REPORT_BEFORE_ORDER:{order_id}")
            if (
                report_created is not None and order_updated is not None
                and report_created > order_updated
            ):
                issues.append(f"EXECUTION_REPORT_AFTER_ORDER_UPDATE:{order_id}")
            try:
                report_data = json.loads(report_row["report_json"])
            except (TypeError, ValueError):
                issues.append(f"INVALID_PAPER_EXECUTION_REPORT:{order_id}")
                continue
            if not isinstance(report_data, dict):
                issues.append(f"INVALID_PAPER_EXECUTION_REPORT:{order_id}")
                continue
            try:
                report_symbol = _exact_contract_symbol(report_data.get("symbol"))
            except FuturesPaperStateError:
                report_symbol = ""
            report_invalid = (
                not report_symbol
                or report_symbol != str(order_row["symbol"]).upper()
                or report_data.get("side") != order_row["side"]
                or type(report_data.get("requested_quantity")) is not int
                or report_data.get("requested_quantity") != int(order_row["quantity"])
                or type(report_data.get("filled_quantity")) is not int
                or type(report_data.get("remaining_quantity")) is not int
                or report_data.get("side") not in {"BUY", "SELL"}
                or not isinstance(report_data.get("status"), str)
                or not isinstance(report_data.get("fills"), list)
                or any(
                    not isinstance(report_data.get(field), str)
                    for field in ("total_fee", "latency_ms", "adverse_selection_ticks")
                )
                or (
                    "slippage_ticks" in report_data
                    and not isinstance(report_data.get("slippage_ticks"), str)
                )
                or (
                    report_data.get("average_price") is not None
                    and not isinstance(report_data.get("average_price"), str)
                )
                or not isinstance(report_data.get("reason"), str)
                or not report_data.get("reason", "").strip()
                or (
                    report_data.get("fee_breakdown_version") is not None
                    and type(report_data.get("fee_breakdown_version")) is not int
                )
                or report_data.get("fee_breakdown_version") not in (None, 1)
                or (
                    require_fee_breakdown
                    and report_data.get("fee_breakdown_version") != 1
                )
            )
            if not report_invalid:
                requested = report_data["requested_quantity"]
                filled = report_data["filled_quantity"]
                remaining = report_data["remaining_quantity"]
                if requested <= 0 or filled < 0 or remaining < 0 or filled + remaining != requested:
                    report_invalid = True
                expected_status = "FILLED" if filled == requested else "PARTIAL" if filled else "UNFILLED"
                if report_data["status"] != expected_status:
                    report_invalid = True
                fill_quantity = 0
                fill_fees = Decimal(0)
                weighted_notional = Decimal(0)
                expected_fill_ids: set[str] = set()
                expected_fill_ids_ordered: list[str] = []
                for index, item in enumerate(report_data["fills"]):
                    if (
                        not isinstance(item, dict)
                        or type(item.get("quantity")) is not int
                        or item.get("quantity", 0) <= 0
                        or not isinstance(item.get("price"), str)
                        or not isinstance(item.get("fee"), str)
                        or not isinstance(item.get("source"), str)
                        or not item.get("source", "").strip()
                    ):
                        report_invalid = True
                        continue
                    item_price = decimal_value(item["price"], f"REPORT_PRICE:{order_id}")
                    item_fee = decimal_value(item["fee"], f"REPORT_FEE:{order_id}")
                    if item_price is None or item_price <= 0 or item_fee is None or item_fee < 0:
                        report_invalid = True
                        continue
                    if report_data.get("fee_breakdown_version") == 1 or require_fee_breakdown:
                        exchange_raw = item.get("exchange_fee")
                        broker_raw = item.get("broker_commission")
                        if not isinstance(exchange_raw, str) or not isinstance(broker_raw, str):
                            report_invalid = True
                        else:
                            exchange_component = decimal_value(
                                exchange_raw, f"REPORT_EXCHANGE_FEE:{order_id}"
                            )
                            broker_component = decimal_value(
                                broker_raw, f"REPORT_BROKER_COMMISSION:{order_id}"
                            )
                            if (
                                exchange_component is None or exchange_component < 0
                                or broker_component is None or broker_component < 0
                                or exchange_component + broker_component != item_fee
                            ):
                                report_invalid = True
                    fill_id = f"{order_id}:fill:{index}"

                    expected_fill_ids.add(fill_id)
                    expected_fill_ids_ordered.append(fill_id)
                    persisted_fill = fills_by_id.get(fill_id)
                    if persisted_fill is not None:
                        persisted_quantity = persisted_fill["quantity"]
                        if (
                            type(persisted_quantity) is not int
                            or persisted_fill["order_id"] != order_id
                            or persisted_fill["symbol"] != report_symbol
                            or persisted_fill["side"] != report_data["side"]
                            or persisted_quantity != item["quantity"]
                            or persisted_fill["price"] != str(item_price)
                            or persisted_fill["fee"] != str(item_fee)
                        ):
                            report_invalid = True
                    fill_quantity += item["quantity"]
                    fill_fees += item_fee
                    weighted_notional += item_price * item["quantity"]
                linked_fill_ids = {
                    str(fill["fill_id"]) for fill in fills
                    if str(fill["order_id"]) == order_id
                }
                # A crash may leave a valid prefix of deterministic fills unapplied.
                # Such a report remains recoverable; only unexpected ledger fills are corruption.
                expected_applied_prefix = set(expected_fill_ids_ordered[:len(linked_fill_ids)])
                if (
                    not linked_fill_ids.issubset(expected_fill_ids)
                    or linked_fill_ids != expected_applied_prefix
                ):
                    report_invalid = True
                total_fee = decimal_value(report_data.get("total_fee"), f"REPORT_TOTAL_FEE:{order_id}")
                if fill_quantity != filled or total_fee is None or total_fee < 0 or fill_fees != total_fee:
                    report_invalid = True
                average_raw = report_data.get("average_price")
                if filled:
                    average = decimal_value(average_raw, f"REPORT_AVERAGE_PRICE:{order_id}")
                    if average is None or average <= 0 or weighted_notional / filled != average:
                        report_invalid = True
                elif average_raw is not None:
                    report_invalid = True
                for field in ("latency_ms", "adverse_selection_ticks", "slippage_ticks"):
                    # Older persisted reports predate slippage_ticks; interpret only
                    # that absent legacy field as zero, never accept malformed values.
                    raw_value = report_data.get(field, "0") if field == "slippage_ticks" else report_data.get(field)
                    value = decimal_value(raw_value, f"REPORT_{field.upper()}:{order_id}")
                    if value is None or value < 0:
                        report_invalid = True
                    elif field in {"adverse_selection_ticks", "slippage_ticks"} and value != value.to_integral_value():
                        report_invalid = True
                if not isinstance(report_data.get("reason"), str):
                    report_invalid = True

                # Terminal orders are never revisited by startup recovery. They
                # must therefore prove that every immutable report fill was
                # applied and that the terminal state matches the report.
                order_status = str(order_row["status"])
                if order_status in self.TERMINAL_ORDER_STATUSES:
                    expected_terminal_status = (
                        "FILLED" if report_data.get("status") == "FILLED"
                        else "CANCELLED" if report_data.get("status") in {"PARTIAL", "UNFILLED"}
                        else None
                    )
                    try:
                        persisted_order_filled = int(order_row["filled_quantity"])
                    except (TypeError, ValueError, OverflowError):
                        persisted_order_filled = -1
                    if (
                        expected_terminal_status is None
                        or order_status != expected_terminal_status
                    ):
                        issues.append(
                            f"TERMINAL_ORDER_REPORT_STATUS_MISMATCH:{order_id}:"
                            f"order={order_status}:report={report_data.get('status')}"
                        )
                    if (
                        persisted_order_filled != filled
                        or linked_fill_ids != expected_fill_ids
                    ):
                        issues.append(
                            f"TERMINAL_ORDER_REPORT_NOT_FULLY_APPLIED:{order_id}:"
                            f"order_filled={persisted_order_filled}:report_filled={filled}"
                        )
            if report_invalid:
                issues.append(f"INVALID_PAPER_EXECUTION_REPORT:{order_id}")

        fill_by_id = {str(row["fill_id"]): row for row in fills}
        fill_quantities: dict[str, int | None] = {}
        for row in fills:
            fill_id = str(row["fill_id"])
            raw_quantity = row["quantity"]
            if type(raw_quantity) is not int or raw_quantity <= 0:
                issues.append(f"INVALID_FILL_QUANTITY:{fill_id}")
                fill_quantities[fill_id] = None
            else:
                fill_quantities[fill_id] = raw_quantity

        fills_by_order: dict[str, list[sqlite3.Row]] = {}
        fees_total = Decimal(0)
        for row in fills:
            fill_id = str(row["fill_id"])
            order_id = str(row["order_id"])
            fills_by_order.setdefault(order_id, []).append(row)
            if order_id not in orders_by_id:
                issues.append(f"ORPHAN_FILL_ORDER:{fill_id}:{order_id}")
            quantity = fill_quantities[fill_id]
            if row["side"] not in {"BUY", "SELL"} or not str(row["symbol"]).strip():
                issues.append(f"INVALID_FILL_IDENTITY:{fill_id}")
            price = decimal_value(row["price"], f"FILL_PRICE:{fill_id}")
            fee = decimal_value(row["fee"], f"FILL_FEE:{fill_id}")
            if price is not None and price <= 0:
                issues.append(f"INVALID_FILL_PRICE:{fill_id}")
            if fee is not None:
                if fee < 0:
                    issues.append(f"NEGATIVE_FILL_FEE:{fill_id}")
                else:
                    fees_total += fee

        for order in orders:
            order_id = str(order["order_id"])
            try:
                quantity = int(order["quantity"])
                filled_quantity = int(order["filled_quantity"])
            except (TypeError, ValueError):
                issues.append(f"INVALID_ORDER_QUANTITY:{order_id}")
                continue
            linked_fills = fills_by_order.get(order_id, [])
            ledger_filled = 0
            for fill in linked_fills:
                fill_quantity = fill_quantities.get(str(fill["fill_id"]))
                if fill_quantity is not None:
                    ledger_filled += fill_quantity
                if fill["symbol"] != order["symbol"] or fill["side"] != order["side"]:
                    issues.append(f"ORDER_FILL_IDENTITY_MISMATCH:{order_id}:{fill['fill_id']}")
            if ledger_filled != filled_quantity:
                issues.append(
                    f"ORDER_FILL_QUANTITY_MISMATCH:{order_id}:stored={filled_quantity}:ledger={ledger_filled}"
                )
            if quantity <= 0 or filled_quantity < 0 or filled_quantity > quantity:
                issues.append(f"INVALID_ORDER_QUANTITY:{order_id}")
            status = str(order["status"])
            if status not in self.ORDER_STATUSES:
                issues.append(f"INVALID_ORDER_STATUS:{order_id}:{status}")
            elif (
                (status == "FILLED" and filled_quantity != quantity)
                or (status == "PARTIAL" and not 0 < filled_quantity < quantity)
                or (status in {"NEW", "WORKING"} and filled_quantity != 0)
                or (status in {"CANCEL_PENDING", "CANCELLED", "REJECTED", "EXPIRED"}
                    and filled_quantity >= quantity)
            ):
                issues.append(
                    f"ORDER_STATUS_FILL_MISMATCH:{order_id}:status={status}:filled={filled_quantity}:quantity={quantity}"
                )

        realized_total = Decimal(0)
        realized_by_fill: dict[str, sqlite3.Row] = {}
        for event in realized_events:
            fill_id = str(event["fill_id"])
            event_at = timestamp_value(event["occurred_at"], f"REALIZED_EVENT_AT:{fill_id}")
            realized_by_fill[fill_id] = event
            fill = fill_by_id.get(fill_id)
            if fill is None:
                issues.append(f"ORPHAN_REALIZED_EVENT:{fill_id}")
            else:
                if event["symbol"] != fill["symbol"]:
                    issues.append(f"REALIZED_EVENT_SYMBOL_MISMATCH:{fill_id}")
                fill_at = timestamp_value(fill["applied_at"], f"FILL_APPLIED_AT:{fill_id}")
                if event_at is not None and fill_at is not None and event_at != fill_at:
                    issues.append(f"REALIZED_EVENT_TIMESTAMP_MISMATCH:{fill_id}")
            value = decimal_value(event["realized_pnl_delta"], f"REALIZED_EVENT:{fill_id}")
            if value is not None:
                realized_total += value

        for outcome in outcomes:
            fill_id = str(outcome["close_fill_id"])
            outcome_at = timestamp_value(outcome["closed_at"], f"TRADE_OUTCOME_AT:{fill_id}")
            fill = fill_by_id.get(fill_id)
            if fill is not None:
                fill_at = timestamp_value(fill["applied_at"], f"FILL_APPLIED_AT:{fill_id}")
                if outcome_at is not None and fill_at is not None and outcome_at != fill_at:
                    issues.append(f"TRADE_OUTCOME_TIMESTAMP_MISMATCH:{fill_id}")
        outcome_by_fill = {str(row["close_fill_id"]): row for row in outcomes}
        # Reconstruct only side/quantity transitions from the immutable fill
        # sequence. This does not need historical contract specs and lets the
        # audit detect missing or misplaced realized/outcome records.
        position_state: dict[str, tuple[str, int]] = {}
        for fill in fills:
            fill_id = str(fill["fill_id"])
            symbol = str(fill["symbol"])
            side = str(fill["side"])
            quantity = fill_quantities.get(fill_id)
            if quantity is None or side not in {"BUY", "SELL"}:
                continue
            current = position_state.get(symbol)
            closes_position = current is not None and current[0] != side
            completes_cycle = closes_position and quantity >= current[1]
            has_event = fill_id in realized_by_fill
            has_outcome = fill_id in outcome_by_fill
            if closes_position and not has_event:
                issues.append(f"MISSING_REALIZED_EVENT:{fill_id}")
            elif not closes_position and has_event:
                issues.append(f"UNEXPECTED_REALIZED_EVENT:{fill_id}")
            if completes_cycle and not has_outcome:
                issues.append(f"MISSING_TRADE_OUTCOME:{fill_id}")
            elif not completes_cycle and has_outcome:
                issues.append(f"UNEXPECTED_TRADE_OUTCOME:{fill_id}")

            if current is None or current[0] == side:
                position_state[symbol] = (side, (current[1] if current else 0) + quantity)
            elif quantity < current[1]:
                position_state[symbol] = (current[0], current[1] - quantity)
            elif quantity == current[1]:
                position_state.pop(symbol, None)
            else:
                position_state[symbol] = (side, quantity - current[1])

        persisted_position_state: dict[str, tuple[str, int]] = {}
        for position in positions:
            symbol = str(position["symbol"])
            try:
                quantity = int(position["quantity"])
            except (TypeError, ValueError):
                continue
            persisted_position_state[symbol] = (str(position["side"]), quantity)
        for symbol in sorted(set(position_state) | set(persisted_position_state)):
            if position_state.get(symbol) != persisted_position_state.get(symbol):
                issues.append(
                    f"POSITION_FILL_STATE_MISMATCH:{symbol}:"
                    f"fills={position_state.get(symbol)}:stored={persisted_position_state.get(symbol)}"
                )

        cycle_realized: dict[str, Decimal] = {}
        for fill in fills:
            fill_id = str(fill["fill_id"])
            symbol = str(fill["symbol"])
            event = realized_by_fill.get(fill_id)
            if event is not None:
                delta = decimal_value(event["realized_pnl_delta"], f"REALIZED_EVENT:{fill_id}")
                if delta is not None:
                    cycle_realized[symbol] = cycle_realized.get(symbol, Decimal(0)) + delta

            outcome = outcome_by_fill.get(fill_id)
            if outcome is not None:
                if outcome["symbol"] != symbol:
                    issues.append(f"TRADE_OUTCOME_SYMBOL_MISMATCH:{fill_id}")
                reported = decimal_value(outcome["realized_pnl"], f"TRADE_OUTCOME:{fill_id}")
                if event is None:
                    issues.append(f"ORPHAN_TRADE_OUTCOME:{fill_id}")
                elif reported is not None:
                    accumulated = cycle_realized.get(symbol, Decimal(0))
                    if reported != accumulated:
                        issues.append(
                            f"TRADE_OUTCOME_PNL_MISMATCH:{fill_id}:stored={reported}:ledger={accumulated}"
                        )
                    cycle_realized[symbol] = Decimal(0)

        active_positions = {str(row["symbol"]): row for row in positions}
        for symbol, position in active_positions.items():
            stored_position_realized = decimal_value(
                position["realized_pnl"], f"POSITION_REALIZED_PNL:{symbol}"
            )
            if stored_position_realized is not None:
                ledger_position_realized = cycle_realized.get(symbol, Decimal(0))
                if stored_position_realized != ledger_position_realized:
                    issues.append(
                        f"POSITION_REALIZED_PNL_MISMATCH:{symbol}:"
                        f"stored={stored_position_realized}:ledger={ledger_position_realized}"
                    )

        # Reconstruct open-position entry economics from immutable fills.
        # This is independent of historical contract specs: only price/fee allocation
        # and quantity transitions are replayed.
        entry_state: dict[str, dict[str, Any]] = {}
        for fill in fills:
            symbol = str(fill["symbol"])
            side = str(fill["side"])
            quantity = fill_quantities.get(str(fill["fill_id"]))
            if quantity is None:
                continue
            price = decimal_value(fill["price"], f"ENTRY_PRICE:{fill['fill_id']}")
            fee = decimal_value(fill["fee"], f"ENTRY_FEE:{fill['fill_id']}")
            if quantity <= 0 or side not in {"BUY", "SELL"} or price is None or price <= 0 or fee is None or fee < 0:
                continue
            current = entry_state.get(symbol)
            if current is None or current["side"] == side:
                old_quantity = current["quantity"] if current else 0
                next_quantity = old_quantity + quantity
                next_average = (
                    price if current is None
                    else (current["average"] * old_quantity + price * quantity) / next_quantity
                )
                next_fees = (current["fees"] if current else Decimal(0)) + fee
                entry_state[symbol] = {
                    "side": side, "quantity": next_quantity,
                    "average": next_average, "fees": next_fees,
                }
                continue

            closed = min(current["quantity"], quantity)
            allocated_entry_fee = current["fees"] * Decimal(closed) / Decimal(current["quantity"])
            allocated_exit_fee = fee * Decimal(closed) / Decimal(quantity)
            remaining_old = current["quantity"] - closed
            remaining_new = quantity - closed
            if remaining_old:
                current["quantity"] = remaining_old
                current["fees"] -= allocated_entry_fee
            elif remaining_new:
                entry_state[symbol] = {
                    "side": side, "quantity": remaining_new,
                    "average": price, "fees": fee - allocated_exit_fee,
                }
            else:
                entry_state.pop(symbol, None)

        for symbol, position in active_positions.items():
            replayed = entry_state.get(symbol)
            if replayed is None:
                issues.append(f"POSITION_ENTRY_ECONOMICS_UNRECONSTRUCTABLE:{symbol}")
                continue
            try:
                stored_quantity = int(position["quantity"])
            except (TypeError, ValueError):
                stored_quantity = 0
            if (
                replayed["side"] != str(position["side"])
                or replayed["quantity"] != stored_quantity
            ):
                issues.append(
                    f"POSITION_ENTRY_REPLAY_STATE_MISMATCH:{symbol}:"
                    f"ledger={(replayed['side'], replayed['quantity'])}:"
                    f"stored={(position['side'], stored_quantity)}"
                )
            stored_average = decimal_value(
                position["average_entry_price"], f"POSITION_AVERAGE_ENTRY:{symbol}"
            )
            stored_entry_fees = decimal_value(
                position["entry_fees_remaining"], f"POSITION_ENTRY_FEES:{symbol}"
            )
            if stored_average is not None and stored_average != replayed["average"]:
                issues.append(
                    f"POSITION_AVERAGE_ENTRY_MISMATCH:{symbol}:"
                    f"stored={stored_average}:ledger={replayed['average']}"
                )
            if stored_entry_fees is not None and stored_entry_fees != replayed["fees"]:
                issues.append(
                    f"POSITION_ENTRY_FEES_MISMATCH:{symbol}:"
                    f"stored={stored_entry_fees}:ledger={replayed['fees']}"
                )

        for outcome in outcomes:
            fill_id = str(outcome["close_fill_id"])
            if fill_id not in fill_by_id:
                issues.append(f"ORPHAN_TRADE_OUTCOME:{fill_id}")

        # Exit sidecar state and outcomes share this database but have a
        # separate write lifecycle. Audit their references against the same
        # read snapshot as the immutable order/report/fill ledger.
        positions_by_symbol = {str(row["symbol"]): row for row in positions}
        reports_by_id = {str(row["order_id"]): row for row in execution_reports}
        seen_exit_outcome_orders: set[str] = set()
        for row in exit_state_rows:
            symbol = str(row["symbol"])
            try:
                _exact_contract_symbol(symbol)
            except FuturesPaperStateError:
                issues.append(f"INVALID_EXIT_STATE_CONTRACT_IDENTITY:{symbol}")
            timestamp_value(row["updated_at"], f"EXIT_STATE_UPDATED_AT:{symbol}")
            if type(row["state_version"]) is not int or row["state_version"] <= 0:
                issues.append(f"INVALID_EXIT_STATE_VERSION:{symbol}")
            try:
                state = json.loads(row["payload_json"])
            except (TypeError, ValueError):
                state = None
            if not isinstance(state, dict):
                issues.append(f"INVALID_EXIT_STATE_PAYLOAD:{symbol}")
                continue
            pending = state.get("pending_exit")
            if pending is None:
                continue
            if not isinstance(pending, dict):
                issues.append(f"INVALID_PENDING_EXIT_INTENT:{symbol}")
                continue
            order_id = pending.get("order_id")
            reason = pending.get("reason")
            revision = pending.get("revision")
            created_at = timestamp_value(
                pending.get("created_at"), f"PENDING_EXIT_CREATED_AT:{symbol}"
            )
            if (
                not isinstance(order_id, str) or not order_id.strip()
                or not isinstance(reason, str) or not reason.strip()
                or type(revision) is not int or revision < 0
                or pending.get("schema_version", 1) != 1
            ):
                issues.append(f"INVALID_PENDING_EXIT_INTENT:{symbol}")
                continue
            order_id = order_id.strip()
            order_row = orders_by_id.get(order_id)
            report_row = reports_by_id.get(order_id)
            # Intent-only is a legitimate crash window before the simulator's
            # atomic order/report commit, provided its position still exists.
            if order_row is None and report_row is None:
                if symbol not in positions_by_symbol:
                    issues.append(f"PENDING_EXIT_WITHOUT_ORDER_POSITION_CLOSED:{symbol}:{order_id}")
                continue
            if order_row is None or report_row is None:
                issues.append(f"PENDING_EXIT_ORDER_REPORT_PAIR_INCOMPLETE:{symbol}:{order_id}")
                continue
            if str(order_row["symbol"]).upper() != symbol:
                issues.append(f"PENDING_EXIT_ORDER_SYMBOL_MISMATCH:{symbol}:{order_id}")
            expected_side = pending.get("exit_side")
            expected_quantity = pending.get("requested_quantity")
            if expected_side is not None and expected_side != order_row["side"]:
                issues.append(f"PENDING_EXIT_ORDER_SIDE_MISMATCH:{symbol}:{order_id}")
            if expected_quantity is not None and (
                type(expected_quantity) is not int
                or expected_quantity != int(order_row["quantity"])
            ):
                issues.append(f"PENDING_EXIT_ORDER_QUANTITY_MISMATCH:{symbol}:{order_id}")
            try:
                report_data = json.loads(report_row["report_json"])
            except (TypeError, ValueError):
                report_data = None
            if (
                not isinstance(report_data, dict)
                or str(report_data.get("symbol", "")).upper() != symbol
                or report_data.get("side") != order_row["side"]
                or type(report_data.get("requested_quantity")) is not int
                or report_data.get("requested_quantity") != int(order_row["quantity"])
            ):
                issues.append(f"PENDING_EXIT_REPORT_IDENTITY_MISMATCH:{symbol}:{order_id}")
            if created_at is None:
                issues.append(f"INVALID_PENDING_EXIT_CREATED_AT:{symbol}:{order_id}")

        for row in exit_outcome_rows:
            outcome_id = row["id"]
            symbol = str(row["symbol"])
            timestamp_value(row["created_at"], f"EXIT_OUTCOME_CREATED_AT:{outcome_id}")
            try:
                _exact_contract_symbol(symbol)
            except FuturesPaperStateError:
                issues.append(f"INVALID_EXIT_OUTCOME_CONTRACT_IDENTITY:{outcome_id}")
            try:
                outcome = json.loads(row["payload_json"])
            except (TypeError, ValueError):
                outcome = None
            if not isinstance(outcome, dict):
                issues.append(f"INVALID_EXIT_OUTCOME_PAYLOAD:{outcome_id}")
                continue
            order_id = outcome.get("paper_order_id")
            # Preserve readability of legacy diagnostic rows that predate
            # order-linked outcomes; new manager writes always include an ID.
            if order_id is None:
                continue
            if not isinstance(order_id, str) or not order_id.strip():
                issues.append(f"INVALID_EXIT_OUTCOME_ORDER_ID:{outcome_id}")
                continue
            order_id = order_id.strip()
            if order_id in seen_exit_outcome_orders:
                issues.append(f"DUPLICATE_EXIT_OUTCOME_ORDER_ID:{order_id}")
            seen_exit_outcome_orders.add(order_id)
            order_row = orders_by_id.get(order_id)
            report_row = reports_by_id.get(order_id)
            if order_row is None or report_row is None:
                issues.append(f"ORPHAN_EXIT_OUTCOME:{order_id}")
                continue
            if str(order_row["symbol"]).upper() != symbol:
                issues.append(f"EXIT_OUTCOME_ORDER_SYMBOL_MISMATCH:{order_id}")
            if str(order_row["status"]) not in self.TERMINAL_ORDER_STATUSES:
                issues.append(f"EXIT_OUTCOME_ORDER_NOT_TERMINAL:{order_id}")
            try:
                report_data = json.loads(report_row["report_json"])
            except (TypeError, ValueError):
                report_data = None
            if not isinstance(report_data, dict):
                issues.append(f"EXIT_OUTCOME_REPORT_INVALID:{order_id}")
                continue
            outcome_filled = outcome.get("filled_quantity")
            linked_order_fills = [
                fill for fill in fills if str(fill["order_id"]) == order_id
            ]
            applied_quantity = 0
            weighted_exit_notional = Decimal(0)
            for fill in linked_order_fills:
                try:
                    fill_quantity = fill_quantities.get(str(fill["fill_id"]))
                    if fill_quantity is None:
                        raise ValueError
                    fill_price = decimal_value(
                        fill["price"], f"EXIT_OUTCOME_FILL_PRICE:{order_id}"
                    )
                    if fill_quantity <= 0 or fill_price is None or fill_price <= 0:
                        raise ValueError
                    applied_quantity += fill_quantity
                    weighted_exit_notional += fill_price * fill_quantity
                except (TypeError, ValueError, OverflowError):
                    issues.append(f"EXIT_OUTCOME_FILL_INVALID:{order_id}")
            report_filled = report_data.get("filled_quantity")
            if (
                str(report_data.get("symbol", "")).upper() != symbol
                or type(outcome_filled) is not int
                or type(report_filled) is not int
                or outcome_filled <= 0
                or outcome_filled != report_filled
                or applied_quantity != outcome_filled
            ):
                issues.append(f"EXIT_OUTCOME_REPORT_MISMATCH:{order_id}")
            average_exit = decimal_value(
                outcome.get("average_exit_price"), f"EXIT_OUTCOME_AVERAGE_PRICE:{order_id}"
            ) if outcome.get("average_exit_price") is not None else None
            expected_average = (
                weighted_exit_notional / applied_quantity if applied_quantity else None
            )
            if (
                expected_average is None and outcome.get("average_exit_price") is not None
                or expected_average is not None and average_exit != expected_average
            ):
                issues.append(f"EXIT_OUTCOME_AVERAGE_PRICE_MISMATCH:{order_id}")
            for field in ("realized_net_pnl", "mfe_ticks", "mfe_r", "mae_ticks"):
                value = decimal_value(outcome.get(field), f"EXIT_OUTCOME_{field.upper()}:{order_id}")
                if value is None:
                    continue
                if field in {"mfe_ticks", "mfe_r", "mae_ticks"} and value < 0:
                    issues.append(f"EXIT_OUTCOME_METRIC_NEGATIVE:{order_id}:{field}")

            # A final exit outcome represents one completed position cycle.
            # Its cycle PnL must match the authoritative completed-trade row
            # linked to one of this PAPER order's applied fills.
            completed_cycles = [
                outcome_by_fill[str(fill["fill_id"])]
                for fill in linked_order_fills
                if str(fill["fill_id"]) in outcome_by_fill
            ]
            if len(completed_cycles) != 1:
                issues.append(
                    f"EXIT_OUTCOME_TRADE_CYCLE_LINK_MISMATCH:{order_id}:"
                    f"completed_cycles={len(completed_cycles)}"
                )
            else:
                completed = completed_cycles[0]
                completed_fill_id = str(completed["close_fill_id"])
                completed_pnl = decimal_value(
                    completed["realized_pnl"],
                    f"EXIT_OUTCOME_TRADE_CYCLE_PNL:{order_id}",
                )
                exit_cycle_pnl = decimal_value(
                    outcome.get("realized_net_pnl"),
                    f"EXIT_OUTCOME_REALIZED_NET_PNL:{order_id}",
                )
                if completed["symbol"] != symbol:
                    issues.append(f"EXIT_OUTCOME_TRADE_CYCLE_SYMBOL_MISMATCH:{order_id}")
                if completed_pnl is not None and exit_cycle_pnl is not None and completed_pnl != exit_cycle_pnl:
                    issues.append(
                        f"EXIT_OUTCOME_REALIZED_PNL_MISMATCH:{order_id}:"
                        f"trade={completed_pnl}:exit={exit_cycle_pnl}:"
                        f"close_fill={completed_fill_id}"
                    )

        for event in reconciliation_events:
            event_id = event["id"]
            attempted = timestamp_value(
                event["attempted_at"], f"RECONCILIATION_ATTEMPTED_AT:{event_id}"
            )
            observed = (
                timestamp_value(event["observed_at"], f"RECONCILIATION_OBSERVED_AT:{event_id}")
                if event["observed_at"] is not None else None
            )
            if type(event["trusted"]) is not int or event["trusted"] not in (0, 1):
                issues.append(f"INVALID_RECONCILIATION_TRUST_FLAG:{event_id}")
            if type(event["consistent"]) is not int or event["consistent"] not in (0, 1):
                issues.append(f"INVALID_RECONCILIATION_CONSISTENCY_FLAG:{event_id}")
            if not isinstance(event["source"], str) or not event["source"].strip():
                issues.append(f"INVALID_RECONCILIATION_SOURCE:{event_id}")
            try:
                reasons = json.loads(event["reasons_json"])
            except (TypeError, ValueError):
                reasons = None
            if not isinstance(reasons, list) or any(
                not isinstance(reason, str) or not reason.strip() for reason in reasons
            ):
                issues.append(f"INVALID_RECONCILIATION_REASONS:{event_id}")
            if attempted is not None and observed is not None and observed > attempted:
                issues.append(f"RECONCILIATION_OBSERVATION_AFTER_ATTEMPT:{event_id}")

        if account is None:
            issues.append("ACCOUNT_ROW_MISSING")
        else:
            stored_fees = decimal_value(account["fees_total"], "ACCOUNT_FEES_TOTAL")
            stored_realized = decimal_value(account["realized_pnl"], "ACCOUNT_REALIZED_PNL")
            if stored_fees is not None and stored_fees != fees_total:
                issues.append(
                    f"ACCOUNT_FEES_MISMATCH:stored={stored_fees}:ledger={fees_total}"
                )
            if stored_realized is not None and stored_realized != realized_total:
                issues.append(
                    f"ACCOUNT_REALIZED_PNL_MISMATCH:stored={stored_realized}:ledger={realized_total}"
                )

        for position in positions:
            symbol = str(position["symbol"])
            try:
                position_quantity = int(position["quantity"])
            except (TypeError, ValueError):
                position_quantity = 0
            if position["side"] not in {"BUY", "SELL"} or position_quantity <= 0:
                issues.append(f"INVALID_POSITION_IDENTITY:{symbol}")
            for field in ("average_entry_price", "entry_fees_remaining", "realized_pnl", "margin_reserved"):
                value = decimal_value(position[field], f"POSITION_{field.upper()}:{symbol}")
                if value is not None and field != "realized_pnl" and value < 0:
                    issues.append(f"NEGATIVE_POSITION_VALUE:{symbol}:{field}")
            average = decimal_value(position["average_entry_price"], f"POSITION_PRICE:{symbol}")
            if average is not None and average == 0:
                issues.append(f"INVALID_POSITION_PRICE:{symbol}")

        return FuturesPaperReconciliation(not issues, tuple(issues))

    def reconcile(self, expected_positions: Mapping[str, tuple[str, int]]) -> FuturesPaperReconciliation:
        """Compare local positions with a strictly validated independent PAPER snapshot."""
        if not isinstance(expected_positions, Mapping):
            raise FuturesPaperStateError("expected_positions must be a mapping")
        expected: dict[str, tuple[str, int]] = {}
        for raw_symbol, raw_position in expected_positions.items():
            symbol = _exact_contract_symbol(raw_symbol)
            if not isinstance(raw_position, (tuple, list)) or len(raw_position) != 2:
                raise FuturesPaperStateError("expected position must contain side and quantity")
            side, quantity = raw_position
            if side not in {"BUY", "SELL"}:
                raise FuturesPaperStateError("expected position side must be BUY or SELL")
            if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
                raise FuturesPaperStateError("expected position quantity must be a positive integer")
            if symbol in expected:
                raise FuturesPaperStateError(f"duplicate expected position: {symbol}")
            expected[symbol] = (side, quantity)

        actual = {p.symbol: (p.side, p.quantity) for p in self.list_positions()}
        issues = []
        for symbol in sorted(set(actual) | set(expected)):
            if actual.get(symbol) != expected.get(symbol):
                issues.append(f"POSITION_MISMATCH:{symbol}:stored={actual.get(symbol)}:expected={expected.get(symbol)}")
        return FuturesPaperReconciliation(not issues, tuple(issues))

    def record_reconciliation(
        self,
        *,
        source: str,
        trusted: bool,
        consistent: bool,
        reasons: tuple[str, ...] | list[str],
        observed_at: datetime | None,
        attempted_at: datetime | None = None,
    ) -> int:
        """Persist a metadata-only reconciliation audit event; never store account payloads."""
        attempt = attempted_at if attempted_at is not None else datetime.now(timezone.utc)
        if type(trusted) is not bool or type(consistent) is not bool:
            raise FuturesPaperStateError("reconciliation trust and consistency flags must be booleans")
        if not isinstance(source, str) or not source.strip():
            raise FuturesPaperStateError("reconciliation source is required")
        if (
            not isinstance(attempt, datetime)
            or attempt.tzinfo is None or attempt.utcoffset() is None
            or (
                observed_at is not None
                and (
                    not isinstance(observed_at, datetime)
                    or observed_at.tzinfo is None or observed_at.utcoffset() is None
                )
            )
        ):
            raise FuturesPaperStateError("reconciliation audit timestamps must be timezone-aware")
        if not isinstance(reasons, (tuple, list)) or any(
            not isinstance(reason, str) or not reason.strip() for reason in reasons
        ):
            raise FuturesPaperStateError("reconciliation reasons must be non-empty strings")
        reason_list = [reason.strip()[:512] for reason in reasons]
        with self._connect() as db:
            cursor = db.execute(
                """INSERT INTO reconciliation_events
                   (attempted_at, source, observed_at, trusted, consistent, reasons_json)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (
                    attempt.astimezone(timezone.utc).isoformat(),
                    str(source or "UNKNOWN")[:64],
                    observed_at.astimezone(timezone.utc).isoformat() if observed_at else None,
                    int(bool(trusted)),
                    int(bool(consistent)),
                    json.dumps(reason_list, ensure_ascii=False),
                ),
            )
            return int(cursor.lastrowid)

    def reconciliation_history(self, *, limit: int = 100) -> tuple[dict[str, Any], ...]:
        """Return newest reconciliation audit events without sensitive broker payloads."""
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 1000:
            raise FuturesPaperStateError("reconciliation history limit must be between 1 and 1000")
        with self._connect() as db:
            rows = db.execute(
                """SELECT id, attempted_at, source, observed_at, trusted, consistent, reasons_json
                   FROM reconciliation_events ORDER BY id DESC LIMIT ?""",
                (limit,),
            ).fetchall()
        return tuple({
            "id": int(row["id"]),
            "attempted_at": row["attempted_at"],
            "source": row["source"],
            "observed_at": row["observed_at"],
            "trusted": bool(row["trusted"]),
            "consistent": bool(row["consistent"]),
            "reasons": tuple(json.loads(row["reasons_json"])),
        } for row in rows)

    def latest_reconciliation(self) -> dict[str, Any] | None:
        """Return the newest persisted account reconciliation metadata, if any."""
        rows = self.reconciliation_history(limit=1)
        return rows[0] if rows else None

    def export_state(self) -> dict[str, Any]:
        """Export positions, orders and totals from one consistent ledger snapshot."""
        with self._connect() as db:
            db.execute("BEGIN")
            account_rows = db.execute(
                "SELECT realized_pnl, fees_total FROM account WHERE singleton=1"
            ).fetchall()
            if len(account_rows) != 1:
                raise FuturesPaperStateError(
                    "PAPER account ledger row is missing or duplicated"
                )
            account = account_rows[0]
            position_rows = db.execute(
                "SELECT * FROM positions ORDER BY symbol"
            ).fetchall()
            order_rows = db.execute(
                "SELECT * FROM orders ORDER BY created_at DESC, order_id DESC"
            ).fetchall()
            totals = {
                "realized_pnl": Decimal(account["realized_pnl"]),
                "fees_total": Decimal(account["fees_total"]),
                "margin_reserved": sum(
                    (Decimal(row["margin_reserved"]) for row in position_rows),
                    Decimal(0),
                ),
            }
            return {
                "positions": [
                    {
                        "symbol": row["symbol"], "side": row["side"],
                        "quantity": int(row["quantity"]),
                        "average_entry_price": str(Decimal(row["average_entry_price"])),
                        "entry_fees_remaining": str(Decimal(row["entry_fees_remaining"])),
                        "realized_pnl": str(Decimal(row["realized_pnl"])),
                        "margin_reserved": str(Decimal(row["margin_reserved"])),
                        "updated_at": row["updated_at"],
                    } for row in position_rows
                ],
                "orders": [
                    {
                        "order_id": row["order_id"], "symbol": row["symbol"],
                        "side": row["side"], "quantity": int(row["quantity"]),
                        "filled_quantity": int(row["filled_quantity"]),
                        "status": row["status"], "created_at": row["created_at"],
                        "updated_at": row["updated_at"],
                    } for row in order_rows
                ],
                "totals": {key: str(value) for key, value in totals.items()},
            }
