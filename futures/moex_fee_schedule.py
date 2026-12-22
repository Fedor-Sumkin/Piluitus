"""Read current MOEX FORTS fee metadata without using MOEX as a market-data source.

Only contract fee fields are consumed. Finam remains the sole source for prices,
order books, trades, and all execution market data.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Any, Callable, Mapping, Sequence
from urllib.parse import urlencode
from urllib.request import Request, urlopen


MOEX_FORTS_SECURITIES_URL = (
    "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json"
)
MOEX_FORTS_FEE_COLUMNS = (
    "SECID",
    "BUYSELLFEE",
    "SCALPERFEE",
    "NEGOTIATEDFEE",
    "EXERCISEFEE",
    "IMTIME",
)
MOEX_FORTS_DATAVERSION_COLUMNS = ("trade_session_date", "seqnum")
_MOSCOW_TZ = timezone(timedelta(hours=3), name="Europe/Moscow")


class MoexFeeSourceError(ValueError):
    """Raised when MOEX fee metadata cannot be verified."""


def _parse_decimal(value: object, field: str, *, optional: bool = False) -> Decimal | None:
    if value in (None, ""):
        if optional:
            return None
        raise MoexFeeSourceError(f"MOEX_FEE_FIELD_MISSING:{field}")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise MoexFeeSourceError(f"MOEX_FEE_FIELD_INVALID:{field}") from None
    if not result.is_finite() or result < 0:
        raise MoexFeeSourceError(f"MOEX_FEE_FIELD_INVALID:{field}")
    return result


def _parse_date(value: object, field: str) -> date:
    try:
        parsed = date.fromisoformat(str(value or "").strip()[:10])
    except ValueError:
        raise MoexFeeSourceError(f"MOEX_FEE_DATE_INVALID:{field}") from None
    return parsed


def _parse_moscow_datetime(value: object, field: str) -> datetime:
    raw = str(value or "").strip()
    if not raw:
        raise MoexFeeSourceError(f"MOEX_FEE_DATETIME_MISSING:{field}")
    try:
        parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        raise MoexFeeSourceError(f"MOEX_FEE_DATETIME_INVALID:{field}") from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=_MOSCOW_TZ)
    return parsed


def _parse_positive_int(value: object, field: str) -> int:
    try:
        parsed = int(str(value).strip())
    except (TypeError, ValueError):
        raise MoexFeeSourceError(f"MOEX_FEE_INTEGER_INVALID:{field}") from None
    if parsed <= 0:
        raise MoexFeeSourceError(f"MOEX_FEE_INTEGER_INVALID:{field}")
    return parsed


def _iss_rows(payload: Mapping[str, Any], block_name: str) -> list[dict[str, Any]]:
    block = payload.get(block_name)
    if isinstance(block, Mapping):
        columns = block.get("columns")
        data = block.get("data")
        if not isinstance(columns, Sequence) or isinstance(columns, (str, bytes)):
            raise MoexFeeSourceError("MOEX_ISS_COLUMNS_MISSING")
        if not isinstance(data, Sequence) or isinstance(data, (str, bytes)):
            raise MoexFeeSourceError("MOEX_ISS_DATA_MISSING")
        normalized_columns = [str(value).strip().upper() for value in columns]
        rows = []
        for raw_row in data:
            if not isinstance(raw_row, Sequence) or isinstance(raw_row, (str, bytes)):
                raise MoexFeeSourceError("MOEX_ISS_ROW_INVALID")
            if len(raw_row) != len(normalized_columns):
                raise MoexFeeSourceError("MOEX_ISS_ROW_SHAPE_INVALID")
            rows.append(dict(zip(normalized_columns, raw_row)))
        return rows
    if isinstance(block, Sequence) and not isinstance(block, (str, bytes)):
        if all(isinstance(row, Mapping) for row in block):
            return [
                {str(key).strip().upper(): value for key, value in row.items()}
                for row in block
            ]
    raise MoexFeeSourceError(f"MOEX_ISS_{block_name.upper()}_BLOCK_INVALID")


def _fetch_json(url: str, timeout: float) -> Mapping[str, Any]:
    request = Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "Piluitus-Futures/1.0 fee-metadata",
        },
    )
    with urlopen(request, timeout=timeout) as response:
        if getattr(response, "status", 200) != 200:
            raise MoexFeeSourceError("MOEX_ISS_HTTP_STATUS_INVALID")
        payload = json.loads(response.read().decode("utf-8"))
    if not isinstance(payload, Mapping):
        raise MoexFeeSourceError("MOEX_ISS_RESPONSE_INVALID")
    return payload


@dataclass(frozen=True, slots=True)
class MoexFuturesFeeSchedule:
    symbol: str
    security_id: str
    buy_sell_fee: Decimal
    scalper_fee: Decimal | None
    negotiated_fee: Decimal | None
    exercise_fee: Decimal | None
    trade_session_date: date
    im_time: datetime
    data_version_seqnum: int
    fetched_at: datetime

    def to_paper_fee_mapping(self) -> dict[str, object]:
        """Create a one-session, conservative taker schedule for PAPER sizing."""
        fee = self.buy_sell_fee
        return {
            "currency": "RUB",
            "round_trip_per_contract": str(fee * Decimal("2")),
            "execution_per_contract": str(fee),
            "exit_per_contract": str(fee),
            "source": "MOEX_ISS_FORTS_SECURITIES",
            "source_url": MOEX_FORTS_SECURITIES_URL,
            "fee_scope": "MOEX_EXCHANGE_PASSTHROUGH",
            "effective_from": self.trade_session_date.isoformat(),
            "effective_until": self.trade_session_date.isoformat(),
            "verified": True,
            "moex_security_id": self.security_id,
            "moex_buy_sell_fee": str(self.buy_sell_fee),
            "moex_scalper_fee": (
                str(self.scalper_fee) if self.scalper_fee is not None else None
            ),
            "moex_negotiated_fee": (
                str(self.negotiated_fee) if self.negotiated_fee is not None else None
            ),
            "moex_exercise_fee": (
                str(self.exercise_fee) if self.exercise_fee is not None else None
            ),
            "moex_trade_session_date": self.trade_session_date.isoformat(),
            "moex_im_time": self.im_time.isoformat(),
            "moex_dataversion_seqnum": self.data_version_seqnum,
            "moex_fetched_at": self.fetched_at.isoformat(),
            "fee_model": (
                "CONSERVATIVE_STANDARD_TAKER_FEE; MAKER_UNADDRESSED_FEE_ZERO; "
                "SCALPER_DISCOUNT_NOT_APPLIED"
            ),
        }


class MoexFuturesFeeScheduleProvider:
    """Fetch exact per-contract fee metadata for a bounded set of FORTS instruments."""

    def __init__(
        self,
        *,
        fetch_json: Callable[[str, float], Mapping[str, Any]] | None = None,
        timeout_sec: float = 5.0,
        max_age_sec: float = 129600.0,
    ) -> None:
        if isinstance(timeout_sec, bool) or float(timeout_sec) <= 0:
            raise ValueError("timeout_sec must be positive")
        if isinstance(max_age_sec, bool) or float(max_age_sec) <= 0:
            raise ValueError("max_age_sec must be positive")
        self._fetch_json = fetch_json or _fetch_json
        self.timeout_sec = float(timeout_sec)
        self.max_age_sec = float(max_age_sec)

    @staticmethod
    def _normalize_symbols(
        symbols: Sequence[str],
        security_id_aliases: Mapping[str, str] | None = None,
    ) -> dict[str, str]:
        aliases = {
            str(key or "").strip().upper(): str(value or "").strip()
            for key, value in (security_id_aliases or {}).items()
        }
        result: dict[str, str] = {}
        for raw in symbols:
            symbol = str(raw or "").strip().upper()
            if symbol.count("@") != 1:
                continue
            root, mic = symbol.split("@", 1)
            if mic != "RTSX" or not root or not re.fullmatch(r"[A-Z0-9]+", root):
                continue
            secid = aliases.get(root, root)
            if not re.fullmatch(r"[A-Za-z0-9._-]+", secid):
                continue
            result[symbol] = secid
        return result

    def refresh(
        self,
        symbols: Sequence[str],
        *,
        now: datetime | None = None,
        max_age_sec: float | None = None,
        security_id_aliases: Mapping[str, str] | None = None,
    ) -> dict[str, Any]:
        requested = self._normalize_symbols(symbols, security_id_aliases)
        if not requested:
            return {
                "status": "NO_SYMBOLS",
                "source": "MOEX_ISS_FORTS_SECURITIES",
                "schedules": {},
                "missing_symbols": [],
                "error": None,
            }
        observed_now = now or datetime.now(timezone.utc)
        if observed_now.tzinfo is None or observed_now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        effective_max_age = self.max_age_sec if max_age_sec is None else float(max_age_sec)
        if effective_max_age <= 0:
            raise ValueError("max_age_sec must be positive")
        secids = sorted(set(requested.values()))
        query = urlencode({
            "iss.meta": "off",
            "iss.only": "securities,dataversion",
            "securities": ",".join(secids),
            "securities.columns": ",".join(MOEX_FORTS_FEE_COLUMNS),
            "dataversion.columns": ",".join(MOEX_FORTS_DATAVERSION_COLUMNS),
        })
        url = f"{MOEX_FORTS_SECURITIES_URL}?{query}"
        fetched_at = observed_now.astimezone(timezone.utc)
        try:
            payload = self._fetch_json(url, self.timeout_sec)
            rows = _iss_rows(payload, "securities")
            version_rows = _iss_rows(payload, "dataversion")
            if len(version_rows) != 1:
                raise MoexFeeSourceError("MOEX_ISS_DATAVERSION_ROW_COUNT_INVALID")
            version_row = version_rows[0]
            trade_session_date = _parse_date(
                version_row.get("TRADE_SESSION_DATE"), "TRADE_SESSION_DATE"
            )
            data_version_seqnum = _parse_positive_int(
                version_row.get("SEQNUM"), "SEQNUM"
            )
            rows_by_secid: dict[str, dict[str, Any]] = {}
            for row in rows:
                secid = str(row.get("SECID") or "").strip()
                if not secid:
                    continue
                normalized_secid = secid.upper()
                if normalized_secid in rows_by_secid:
                    raise MoexFeeSourceError("MOEX_ISS_DUPLICATE_SECURITY_ROW")
                rows_by_secid[normalized_secid] = row
        except Exception as exc:
            return {
                "status": "UNAVAILABLE",
                "source": "MOEX_ISS_FORTS_SECURITIES",
                "source_url": url,
                "schedules": {},
                "missing_symbols": sorted(requested),
                "error": f"MOEX_FEE_REFRESH_FAILED:{type(exc).__name__}",
                "fetched_at": fetched_at.isoformat(),
            }

        schedules: dict[str, MoexFuturesFeeSchedule] = {}
        errors: dict[str, str] = {}
        now_moscow = fetched_at.astimezone(_MOSCOW_TZ)
        for symbol, secid in requested.items():
            row = rows_by_secid.get(secid.upper())
            if row is None:
                errors[symbol] = "MOEX_FEE_SECURITY_NOT_FOUND"
                continue
            actual_secid = str(row.get("SECID") or "").strip()
            try:
                im_time = _parse_moscow_datetime(row.get("IMTIME"), "IMTIME")
                age_sec = (
                    fetched_at - im_time.astimezone(timezone.utc)
                ).total_seconds()
                if age_sec < -300 or age_sec > effective_max_age:
                    raise MoexFeeSourceError("MOEX_FEE_METADATA_STALE")
                if trade_session_date > now_moscow.date():
                    raise MoexFeeSourceError("MOEX_FEE_TRADE_DATE_IN_FUTURE")
                buy_sell_fee = _parse_decimal(
                    row.get("BUYSELLFEE"), "BUYSELLFEE"
                )
                schedules[symbol] = MoexFuturesFeeSchedule(
                    symbol=symbol,
                    security_id=actual_secid,
                    buy_sell_fee=buy_sell_fee,
                    scalper_fee=_parse_decimal(
                        row.get("SCALPERFEE"), "SCALPERFEE", optional=True
                    ),
                    negotiated_fee=_parse_decimal(
                        row.get("NEGOTIATEDFEE"), "NEGOTIATEDFEE", optional=True
                    ),
                    exercise_fee=_parse_decimal(
                        row.get("EXERCISEFEE"), "EXERCISEFEE", optional=True
                    ),
                    trade_session_date=trade_session_date,
                    im_time=im_time,
                    data_version_seqnum=data_version_seqnum,
                    fetched_at=fetched_at,
                )
            except MoexFeeSourceError as exc:
                errors[symbol] = str(exc)

        missing = sorted(set(requested) - set(schedules))
        return {
            "status": "AVAILABLE" if not missing else "PARTIAL" if schedules else "UNAVAILABLE",
            "source": "MOEX_ISS_FORTS_SECURITIES",
            "source_url": url,
            "schedules": schedules,
            "missing_symbols": missing,
            "errors": errors,
            "error": None if not missing else "MOEX_FEE_SCHEDULES_INCOMPLETE",
            "fetched_at": fetched_at.isoformat(),
            "max_age_sec": effective_max_age,
        }
