"""MOEX ISS futures metadata adapter.

ISS is used for exchange-side minimum tick, monetary step value and trading dates.
Monetary step value is accepted only from the explicit STEPPRICE field; it is
never inferred from MINSTEP or contract size.
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import re
import ssl
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import quote

import httpx


def _moex_ssl_context() -> ssl.SSLContext:
    """Create a verified TLS context using system roots plus optional private CA."""
    context = ssl.create_default_context()
    ca_bundle = os.environ.get("MOEX_ISS_CA_BUNDLE", "").strip()
    if ca_bundle:
        context.load_verify_locations(cafile=ca_bundle)
    return context


def _request_failure_diagnostics(exc: BaseException) -> dict[str, Any]:
    """Return bounded, credential-safe details for a failed public ISS request."""
    root: BaseException = exc
    for _ in range(5):
        nested = root.__cause__ or root.__context__
        if not isinstance(nested, BaseException):
            break
        root = nested

    details: dict[str, Any] = {
        "status": "REQUEST_FAILED",
        "error_type": type(exc).__name__,
    }
    if root is not exc:
        details["cause_type"] = type(root).__name__
    errno = getattr(root, "errno", None)
    if isinstance(errno, int) and not isinstance(errno, bool):
        details["error_errno"] = errno
    root_message = str(root).lower()
    if isinstance(root, ssl.SSLCertVerificationError):
        details["error_category"] = "TLS_CERTIFICATE_VERIFY"
    elif isinstance(root, ssl.SSLError):
        details["error_category"] = "TLS_HANDSHAKE"
    elif errno == 11001 or "getaddrinfo failed" in root_message or "name or service not known" in root_message:
        details["error_category"] = "DNS_RESOLUTION"
    elif isinstance(root, (TimeoutError,)):
        details["error_category"] = "NETWORK_TIMEOUT"
    elif isinstance(root, OSError):
        details["error_category"] = "NETWORK_SOCKET"

    message = str(root).strip()
    if message:
        # Keep low-level DNS/socket diagnostics while removing URLs and
        # credential-like fragments before the message reaches operational logs.
        message = re.sub(
            r"""https?://[^\s'"<>]+""", "[url]", message, flags=re.IGNORECASE
        )
        message = re.sub(
            r"""(?i)\bBearer\s+[^\s,;]+""", "Bearer [redacted]", message
        )
        message = re.sub(
            r"""(?i)\b(token|authorization|password)=([^\s,;&]+)""",
            r"""\1=[redacted]""", message,
        )
        message = " ".join(message.split())[:180]
        if message:
            details["error_detail"] = message
    return details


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
        # Expiry metadata is useful for registry validation, but is not a
        # prerequisite for volume-unit calibration. Keep the exact RFUD row.
        last_trade_date = str(record.get("LASTTRADEDATE") or "").strip()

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
            "lot_volume_source": "MOEX_ISS_FORTS_RFUD" if lot_volume is not None else None,
            "initial_margin": initial_margin,
            "initial_margin_time": str(record.get("IMTIME") or "").strip() or None,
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
            "LOTVOLUME,INITIALMARGIN,IMTIME,LASTTRADEDATE,LASTDELDATE,"
            "BUYSELLFEE,SCALPERFEE,NEGOTIATEDFEE,EXERCISEFEE"
        ),
    }
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_sec, connect=3.0),
            headers={"Accept": "application/json", "User-Agent": "PILUITUS-futures-metadata/1.0"},
            verify=_moex_ssl_context(),
        ) as client:
            response = await client.get(url, params=params)
            response.raise_for_status()
            payload = response.json()
        return parse_moex_futures_security(payload, normalized) if isinstance(payload, dict) else None
    except (httpx.RequestError, httpx.HTTPStatusError, ValueError, TypeError):
        return None


def _iss_records(payload: Any, block_name: str) -> list[dict[str, Any]]:
    block = payload.get(block_name) if isinstance(payload, dict) else None
    if not isinstance(block, dict):
        return []
    columns, rows = block.get("columns"), block.get("data")
    if not isinstance(columns, list) or not isinstance(rows, list):
        return []
    records = []
    for row in rows:
        if isinstance(row, dict):
            records.append(dict(row))
        elif isinstance(row, (list, tuple)) and len(row) == len(columns):
            records.append(dict(zip(columns, row)))
    return records


def _moex_timestamp(date_value: Any, time_value: Any):
    from datetime import datetime
    from zoneinfo import ZoneInfo

    if date_value in (None, "") or time_value in (None, ""):
        return None
    try:
        combined = datetime.fromisoformat(
            f"{str(date_value).strip()}T{str(time_value).strip()}"
        )
    except ValueError:
        try:
            combined = datetime.fromisoformat(str(time_value).strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    if combined.tzinfo is None:
        combined = combined.replace(tzinfo=ZoneInfo("Europe/Moscow"))
    return combined.astimezone(ZoneInfo("UTC")).isoformat()


def parse_moex_futures_orderbook(
    payload: dict[str, Any], expected_symbol: str
) -> dict[str, Any] | None:
    """Parse one exact RFUD book snapshot; timestamps and sequence are mandatory."""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    expected = str(expected_symbol or "").strip().upper()
    rows = _iss_records(payload, "orderbook")
    if not rows:
        return None
    valid = []
    for row in rows:
        secid = str(row.get("SECID") or "").strip().upper()
        board = str(row.get("BOARDID") or "").strip().upper()
        if secid != expected or board != "RFUD":
            return None
        side = str(row.get("BUYSELL") or "").strip().upper()
        if side not in {"B", "BUY", "S", "SELL"}:
            return None
        try:
            price = Decimal(str(row.get("PRICE")))
            quantity = Decimal(str(row.get("QUANTITY")))
            if (
                not price.is_finite() or price <= 0
                or not quantity.is_finite() or quantity <= 0
                or quantity != quantity.to_integral_value()
            ):
                return None
        except (InvalidOperation, TypeError, ValueError):
            return None
        valid.append((row, side, price, int(quantity)))
    if not valid:
        return None

    date_value = None
    securities = _iss_records(payload, "securities")
    for record in securities:
        if (
            str(record.get("SECID") or "").strip().upper() == expected
            and str(record.get("BOARDID") or "").strip().upper() == "RFUD"
        ):
            date_value = record.get("TRADEDATE")
            break

    dataversion = _iss_records(payload, "dataversion")
    sequence_values = [
        str(row.get("SEQNUM")).strip()
        for row, _, _, _ in valid
        if row.get("SEQNUM") not in (None, "")
    ]
    # A single SEQNUM must identify every level in the same atomic snapshot.
    if sequence_values and (
        len(sequence_values) != len(valid) or len(set(sequence_values)) != 1
    ):
        return None
    sequence = sequence_values[0] if sequence_values else None
    version_date = date_value
    if dataversion:
        version = dataversion[0]
        if sequence is None:
            raw_sequence = version.get("SEQNUM", version.get("seqnum"))
            sequence = str(raw_sequence).strip() if raw_sequence not in (None, "") else None
        version_date = version.get(
            "TRADEDATE", version.get("trade_date", version.get("tradedate", date_value))
        )
    snapshot_timestamp = None
    # SEQNUM is a version/sequence identifier, not a wall-clock timestamp.
    # Use the exchange-published UPDATETIME with dataversion.trade_date.
    timestamps = []
    for row, _, _, _ in valid:
        update_time = row.get("UPDATETIME")
        parsed = _moex_timestamp(version_date, update_time)
        if parsed is None and update_time not in (None, ""):
            try:
                parsed_dt = datetime.fromisoformat(str(update_time).replace("Z", "+00:00"))
                if parsed_dt.tzinfo is None:
                    parsed_dt = parsed_dt.replace(tzinfo=ZoneInfo("Europe/Moscow"))
                parsed = parsed_dt.astimezone(ZoneInfo("UTC")).isoformat()
            except ValueError:
                parsed = None
        if parsed:
            timestamps.append(parsed)
    if len(timestamps) == len(valid) and len(set(timestamps)) == 1:
        snapshot_timestamp = timestamps[0]

    if snapshot_timestamp is None or sequence in (None, ""):
        return None

    bids, asks = [], []
    for _, side, price, quantity in valid:
        target = bids if side in {"B", "BUY"} else asks
        target.append({"price": str(price), "quantity": quantity})
    bids.sort(key=lambda item: Decimal(item["price"]), reverse=True)
    asks.sort(key=lambda item: Decimal(item["price"]))
    if not bids or not asks or Decimal(bids[0]["price"]) >= Decimal(asks[0]["price"]):
        return None
    return {
        "secid": expected,
        "board": "RFUD",
        "timestamp": snapshot_timestamp,
        "sequence": str(sequence),
        "bids": bids,
        "asks": asks,
        "source": "MOEX_ISS_FORTS_RFUD",
    }


def parse_moex_futures_trades(
    payload: dict[str, Any], expected_symbol: str
) -> list[dict[str, Any]]:
    """Parse exact-board MOEX prints; QUANTITY remains exchange lots."""
    expected = str(expected_symbol or "").strip().upper()
    result = []
    for row in _iss_records(payload, "trades"):
        secid = str(row.get("SECID") or "").strip().upper()
        board = str(row.get("BOARDNAME") or row.get("BOARDID") or "").strip().upper()
        if secid != expected or board != "RFUD":
            continue
        trade_id = row.get("TRADENO")
        timestamp = _moex_timestamp(row.get("TRADEDATE"), row.get("TRADETIME"))
        try:
            price = Decimal(str(row.get("PRICE")))
            quantity = Decimal(str(row.get("QUANTITY")))
        except (InvalidOperation, TypeError, ValueError):
            continue
        side = str(row.get("BUYSELL") or "").strip().upper()
        if (
            trade_id in (None, "") or timestamp is None
            or not price.is_finite() or price <= 0
            or not quantity.is_finite() or quantity <= 0
            or quantity != quantity.to_integral_value()
            or side not in {"B", "BUY", "S", "SELL"}
        ):
            continue
        result.append({
            "trade_id": str(trade_id),
            "timestamp": timestamp,
            "price": str(price),
            "quantity_lots": int(quantity),
            "side": side,
        })
    return result


def _response_body_diagnostics(response: Any) -> dict[str, Any]:
    """Describe a bounded response sample without logging secrets or full bodies."""
    raw = getattr(response, "content", b"") or b""
    if isinstance(raw, str):
        raw = raw.encode("utf-8", errors="replace")
    if not isinstance(raw, (bytes, bytearray)):
        raw = b""
    body = bytes(raw)
    encoding = str(getattr(response, "encoding", None) or "utf-8")
    preview = body[:1024].decode(encoding, errors="replace")
    preview = re.sub(r"<[^>]{0,256}>", " ", preview)
    preview = re.sub(r"https?://[^\s'\"<>]+", "[url]", preview, flags=re.IGNORECASE)
    preview = re.sub(r"(?i)\bBearer\s+[^\s,;]+", "Bearer [redacted]", preview)
    preview = re.sub(
        r"(?i)\b(token|authorization|password|secret)=([^\s,;&]+)",
        r"\1=[redacted]", preview,
    )
    preview = " ".join("".join(ch if ch.isprintable() else " " for ch in preview).split())
    headers = getattr(response, "headers", {}) or {}
    content_type = headers.get("content-type") if hasattr(headers, "get") else None
    content_length = headers.get("content-length") if hasattr(headers, "get") else None
    try:
        parsed_length = int(content_length) if content_length is not None else len(body)
    except (TypeError, ValueError, OverflowError):
        parsed_length = len(body)
    return {
        "content_type": str(content_type)[:120] if content_type else None,
        "content_length": max(0, parsed_length),
        "body_bytes_received": len(body),
        "body_sha256": hashlib.sha256(body).hexdigest() if body else None,
        "body_preview": preview[:240] or None,
    }

async def fetch_moex_futures_unit_reference(
    symbol: str, *, timeout_sec: float = 6.0, trade_limit: int = 5000
) -> dict[str, Any]:
    """Fetch metadata, one live book snapshot and recent trades from independent MOEX ISS."""
    normalized = str(symbol or "").strip().upper()
    if normalized.count("@") != 1 or normalized.split("@", 1)[1] != "RTSX":
        return {"symbol": normalized, "status": "BLOCKED", "reason": "EXACT_RTSX_SYMBOL_REQUIRED"}
    request_secid = canonical_moex_futures_secid(normalized.split("@", 1)[0])
    if not request_secid:
        return {"symbol": normalized, "status": "BLOCKED", "reason": "MOEX_SECID_NOT_SUPPORTED"}
    base = (
        "https://iss.moex.com/iss/engines/futures/markets/forts/"
        f"boards/RFUD/securities/{quote(request_secid, safe='')}"
    )
    common = {
        "iss.meta": "off",
        "securities.columns": (
            "SECID,BOARDID,DECIMALS,MINSTEP,STEPPRICE,LOTVOLUME,"
            "INITIALMARGIN,IMTIME,HIGHLIMIT,LOWLIMIT,LASTTRADEDATE,LASTDELDATE"
        ),
    }
    headers = {
        "Accept": "application/json",
        "User-Agent": "PILUITUS-futures-unit-calibration/1.0",
    }
    request_diagnostics: dict[str, dict[str, Any]] = {}
    request_attempts: dict[str, int] = {}

    async def request_with_retry(client: httpx.AsyncClient, source: str, url: str, params: dict[str, str]):
        # MOEX documents temporary 5xx responses as retryable. Retry network
        # failures once as well (including transient DNS/socket failures), but
        # keep the total delay bounded and never retry client-side 4xx errors.
        for attempt in range(1, 3):
            request_attempts[source] = attempt
            try:
                response = await client.get(url, params=params)
            except httpx.RequestError:
                if attempt >= 2:
                    raise
                await asyncio.sleep(0.15 * attempt)
                continue
            if 500 <= response.status_code <= 599 and attempt < 2:
                await asyncio.sleep(0.15 * attempt)
                continue
            if attempt < 2:
                try:
                    response.json()
                except (ValueError, TypeError):
                    # HTTP 200 may still carry a transient proxy/WAF HTML
                    # page or a truncated body. Retry once, then preserve the
                    # final response details for safe diagnostics.
                    await asyncio.sleep(0.15 * attempt)
                    continue
            return response
        raise RuntimeError("MOEX request retry loop exhausted")

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_sec, connect=3.0),
            headers=headers,
            verify=_moex_ssl_context(),
        ) as client:
            responses = await asyncio.gather(
                request_with_retry(client, "metadata", base + ".json", {
                    **common, "iss.only": "securities",
                }),
                request_with_retry(client, "orderbook", base + "/orderbook.json", {
                    **common, "iss.only": "orderbook,dataversion",
                    "orderbook.columns": "SECID,BOARDID,BUYSELL,PRICE,QUANTITY,SEQNUM,UPDATETIME",
                    "dataversion.columns": "data_version,seqnum,trade_date,trade_session_date",
                }),
                request_with_retry(client, "trades", base + "/trades.json", {
                    "iss.meta": "off", "iss.only": "trades",
                    "trades.columns": (
                        "TRADENO,BOARDNAME,SECID,TRADEDATE,TRADETIME,"
                        "PRICE,QUANTITY,BUYSELL"
                    ),
                    "limit": str(max(100, min(int(trade_limit), 5000))),
                    "reversed": "1",
                }),
                return_exceptions=True,
            )

        def decode_response(response: Any, source: str) -> dict[str, Any] | None:
            if isinstance(response, BaseException):
                request_diagnostics[source] = {
                    **_request_failure_diagnostics(response),
                    "attempts": request_attempts.get(source, 1),
                }
                return None
            try:
                response.raise_for_status()
            except httpx.HTTPStatusError as exc:
                request_diagnostics[source] = {
                    "status": "HTTP_ERROR",
                    "http_status": getattr(exc.response, "status_code", None),
                    "attempts": request_attempts.get(source, 1),
                }
                return None
            except httpx.RequestError as exc:
                request_diagnostics[source] = {
                    **_request_failure_diagnostics(exc),
                    "attempts": request_attempts.get(source, 1),
                }
                return None
            try:
                payload = response.json()
            except (ValueError, TypeError):
                request_diagnostics[source] = {
                    "status": "INVALID_JSON",
                    "http_status": getattr(response, "status_code", None),
                    "attempts": request_attempts.get(source, 1),
                    **_response_body_diagnostics(response),
                }
                return None
            if not isinstance(payload, dict):
                request_diagnostics[source] = {
                    "status": "INVALID_PAYLOAD",
                    "http_status": getattr(response, "status_code", None),
                }
                return None
            request_diagnostics[source] = {
                "status": "OK",
                "http_status": getattr(response, "status_code", None),
                "attempts": request_attempts.get(source, 1),
            }
            return payload

        metadata_payload = decode_response(responses[0], "metadata")
        book_payload = decode_response(responses[1], "orderbook")
        trades_payload = decode_response(responses[2], "trades")
        metadata = (
            parse_moex_futures_security(metadata_payload, request_secid.upper())
            if metadata_payload else None
        )

        # Some public MOEX views omit LOTVOLUME even while returning the exact
        # RFUD security row. Use a reviewed family value only if the live row's
        # tick matches it; live Book and Trade observations remain mandatory.
        if metadata is not None:
            from futures.moex_reference import get_moex_contract_reference

            metadata = dict(metadata)
            reviewed = get_moex_contract_reference(normalized)
            reviewed_lot_volume = reviewed.get("lot_volume") if reviewed else None
            if metadata.get("lot_volume") is None:
                if (
                    isinstance(reviewed_lot_volume, int)
                    and not isinstance(reviewed_lot_volume, bool)
                    and reviewed_lot_volume > 0
                    and reviewed.get("price_tick") == metadata.get("price_tick")
                ):
                    metadata["lot_volume"] = reviewed_lot_volume
                    metadata["lot_volume_source"] = (
                        "MOEX_REVIEWED_CONTRACT_REFERENCE"
                    )
                    metadata["lot_volume_reference_source"] = reviewed.get("source")
            else:
                metadata["lot_volume_source"] = "MOEX_ISS_FORTS_RFUD"
                if (
                    isinstance(reviewed_lot_volume, int)
                    and not isinstance(reviewed_lot_volume, bool)
                    and reviewed_lot_volume > 0
                    and reviewed.get("price_tick") == metadata.get("price_tick")
                    and reviewed_lot_volume != metadata.get("lot_volume")
                ):
                    metadata["lot_volume_conflict"] = True
                    metadata["reviewed_lot_volume"] = reviewed_lot_volume

        book_rows = _iss_records(book_payload, "orderbook") if book_payload else []
        book = (
            parse_moex_futures_orderbook(book_payload, request_secid.upper())
            if book_payload else None
        )
        if book_payload is not None:
            request_diagnostics["orderbook"].update({
                "parse_status": "OK" if book is not None else "INVALID_ORDERBOOK_SNAPSHOT",
                "raw_rows": len(book_rows),
                "bid_levels": len(book.get("bids", [])) if book else 0,
                "ask_levels": len(book.get("asks", [])) if book else 0,
            })
        raw_trade_rows = _iss_records(trades_payload, "trades") if trades_payload else []
        trades = (
            parse_moex_futures_trades(trades_payload, request_secid.upper())
            if trades_payload else []
        )
        if trades_payload is not None:
            request_diagnostics["trades"].update({
                "raw_rows": len(raw_trade_rows),
                "parsed_rows": len(trades),
                "parse_status": "OK" if trades else "NO_VALID_TRADE_ROWS",
            })
        metadata_ready = bool(
            metadata
            and isinstance(metadata.get("lot_volume"), int)
            and not isinstance(metadata.get("lot_volume"), bool)
            and metadata["lot_volume"] > 0
            and metadata.get("lot_volume_conflict") is not True
        )
        raw_trade_timestamps = []
        for row in raw_trade_rows:
            if (
                str(row.get("SECID") or "").strip().upper() != request_secid.upper()
                or str(row.get("BOARDNAME") or row.get("BOARDID") or "").strip().upper() != "RFUD"
            ):
                continue
            timestamp = _moex_timestamp(row.get("TRADEDATE"), row.get("TRADETIME"))
            if timestamp is not None:
                raw_trade_timestamps.append(timestamp)
        oldest_trade_timestamp = min(raw_trade_timestamps, default=None)
        bounded_limit = max(100, min(int(trade_limit), 5000))
        trades_truncated = bool(len(raw_trade_rows) >= bounded_limit)
        return {
            "symbol": normalized,
            "status": "REFERENCE_READY" if metadata_ready else "REFERENCE_INCOMPLETE",
            "metadata": metadata,
            "book": ({**book, "symbol": normalized} if book else None),
            "trades": trades,
            "source": "MOEX_ISS_FORTS_RFUD",
            "book_available": book is not None,
            "trades_available": trades_payload is not None,
            "trades_truncated": trades_truncated,
            "oldest_trade_timestamp": oldest_trade_timestamp,
            "newest_trade_timestamp": max(raw_trade_timestamps, default=None),
            "trade_timestamp_count": len(raw_trade_timestamps),
            "request_diagnostics": request_diagnostics,
            "reason": (
                None if metadata_ready else
                "MOEX_METADATA_RESPONSE_UNAVAILABLE" if metadata_payload is None else
                "MOEX_SECURITY_ROW_MISSING_OR_INVALID" if metadata is None else
                "MOEX_LOT_VOLUME_REFERENCE_CONFLICT"
                if metadata.get("lot_volume_conflict") is True else
                "MOEX_LOT_VOLUME_MISSING"
            ),
        }
    except (httpx.RequestError, httpx.HTTPStatusError, ValueError, TypeError, OverflowError) as exc:
        return {
            "symbol": normalized, "status": "REFERENCE_UNAVAILABLE",
            "reason": f"MOEX_ISS_{type(exc).__name__}",
        }
