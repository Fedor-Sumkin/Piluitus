"""MOEX ISS futures metadata adapter.

ISS is used for exchange-side minimum tick, monetary step value and trading dates.
Monetary step value is accepted only from the explicit STEPPRICE field; it is
never inferred from MINSTEP or contract size.
"""
from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import quote

import httpx


def canonical_moex_futures_secid(symbol: str) -> str:
    """Restore MOEX's canonical case for compact exchange trading symbols."""
    code = str(symbol or "").strip().upper()
    if not code:
        return ""
    # MOEX ISS is addressed by the short Contract Trading Symbol
    # (SiH7), not the descriptive product name (Si-3.27).
    if re.fullmatch(r"SI[FGHJKMNQUVXZ]\d{1,2}", code):
        return "Si" + code[2:]
    if re.fullmatch(r"EU[FGHJKMNQUVXZ]\d{1,2}", code):
        return "Eu" + code[2:]
    # Descriptive names are not SECIDs and must never be sent as ISS paths.
    if "-" in code:
        return ""
    return code


def parse_moex_futures_security(
    payload: dict[str, Any], expected_symbol: str
) -> dict[str, Any] | None:
    block = payload.get("securities")
    if not isinstance(block, dict):
        return None
    columns = block.get("columns")
    rows = block.get("data")
    if not isinstance(columns, list) or not isinstance(rows, list):
        return None

    expected = str(expected_symbol or "").strip().upper()
    for row in rows:
        if isinstance(row, dict):
            record = row
        elif isinstance(row, (list, tuple)) and len(row) == len(columns):
            record = dict(zip(columns, row))
        else:
            continue
        secid = str(record.get("SECID") or "").strip().upper()
        # BOARDID is part of the identity. Never silently assume RFUD when
        # the source omits it: a row from another board must not be accepted.
        board = str(record.get("BOARDID") or "").strip().upper()
        if secid != expected or board != "RFUD":
            continue
        try:
            tick = Decimal(str(record.get("MINSTEP")))
            decimals = int(record.get("DECIMALS"))
            if not tick.is_finite() or tick <= 0 or decimals < 0 or decimals > 12:
                return None
        except (InvalidOperation, TypeError, ValueError, OverflowError):
            return None
        last_trade_date = str(record.get("LASTTRADEDATE") or "").strip()
        if not last_trade_date:
            return None

        # STEPPRICE is the exchange-published monetary value of one minimum
        # price step. Keep it independent from MINSTEP and contract size.
        tick_value = None
        raw_tick_value = record.get("STEPPRICE")
        if raw_tick_value not in (None, ""):
            try:
                parsed_tick_value = Decimal(str(raw_tick_value))
                if parsed_tick_value.is_finite() and parsed_tick_value > 0:
                    tick_value = parsed_tick_value
            except (InvalidOperation, TypeError, ValueError, OverflowError):
                tick_value = None

        lot_volume = None
        try:
            raw_lot_volume = Decimal(str(record.get("LOTVOLUME")))
            if raw_lot_volume.is_finite() and raw_lot_volume > 0 and raw_lot_volume == raw_lot_volume.to_integral_value():
                lot_volume = int(raw_lot_volume)
        except (InvalidOperation, TypeError, ValueError, OverflowError):
            pass

        initial_margin = None
        try:
            raw_margin = Decimal(str(record.get("INITIALMARGIN")))
            if raw_margin.is_finite() and raw_margin > 0:
                initial_margin = raw_margin
        except (InvalidOperation, TypeError, ValueError, OverflowError):
            pass

        def optional_nonnegative_fee(name: str) -> Decimal | None:
            raw_fee = record.get(name)
            if raw_fee in (None, ""):
                return None
            try:
                value = Decimal(str(raw_fee))
            except (InvalidOperation, TypeError, ValueError, OverflowError):
                return None
            return value if value.is_finite() and value >= 0 else None

        return {
            "symbol": secid,
            "board": board,
            "price_tick": tick,
            "tick_value": tick_value,
            "lot_volume": lot_volume,
            "initial_margin": initial_margin,
            "buy_sell_fee": optional_nonnegative_fee("BUYSELLFEE"),
            "scalper_fee": optional_nonnegative_fee("SCALPERFEE"),
            "negotiated_fee": optional_nonnegative_fee("NEGOTIATEDFEE"),
            "exercise_fee": optional_nonnegative_fee("EXERCISEFEE"),
            "decimals": decimals,
            "last_trade_date": last_trade_date,
            "expiration_date": str(record.get("LASTDELDATE") or "").strip() or None,
            "metadata_source": "MOEX_ISS_FORTS_RFUD",
        }
    return None


async def fetch_moex_futures_security(
    symbol: str, *, timeout_sec: float = 6.0
) -> dict[str, Any] | None:
    """Fetch one exact RFUD contract row from public MOEX ISS."""
    normalized = str(symbol or "").strip().upper()
    if not normalized or len(normalized) > 40:
        return None
    request_secid = canonical_moex_futures_secid(normalized)
    if not request_secid:
        return None
    url = (
        "https://iss.moex.com/iss/engines/futures/markets/forts/"
        f"boards/RFUD/securities/{quote(request_secid, safe='')}.json"
    )
    params = {
        "iss.meta": "off",
        "iss.only": "securities",
        "securities.columns": (
            "SECID,BOARDID,SHORTNAME,SECNAME,DECIMALS,MINSTEP,STEPPRICE,"
            "LOTVOLUME,INITIALMARGIN,LASTTRADEDATE,LASTDELDATE,"
            "BUYSELLFEE,SCALPERFEE,NEGOTIATEDFEE,EXERCISEFEE"
        ),
    }
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_sec, connect=3.0),
            headers={"Accept": "application/json", "User-Agent": "PILUITUS-futures-metadata/1.0"},
        ) as client:
            response = await client.get(url, params=params)
            response.raise_for_status()
            payload = response.json()
        return parse_moex_futures_security(payload, normalized) if isinstance(payload, dict) else None
    except (httpx.RequestError, httpx.HTTPStatusError, ValueError, TypeError):
        return None
