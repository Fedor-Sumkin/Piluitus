"""Verified, contract-specific Finam futures session calendar.

No exchange hours are embedded in code. A profile is usable only when its
operator-supplied source is named and explicitly verified.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
import re
from typing import Any, Mapping
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError


# Finam Schedule can return the exact continuous-trading phase labels below.
# Auctions, clearing, closed intervals and unknown/future labels stay excluded.
# Keep TRADE for older payloads. Matching is exact; no substring heuristics.
FINAM_TRADING_SESSION_TYPES = frozenset({
    "TRADE", "CORE_TRADING", "EARLY_TRADING", "LATE_TRADING",
})


@dataclass(frozen=True, slots=True)
class FuturesSessionWindow:
    session_date: date
    start: datetime
    end: datetime


def _finam_schedule_datetime(value: object) -> datetime:
    """Parse a Finam REST Timestamp without guessing a timezone."""
    if isinstance(value, Mapping):
        seconds = value.get("seconds")
        nanos = value.get("nanos", 0)
        if (
            isinstance(seconds, bool) or isinstance(nanos, bool)
            or not isinstance(seconds, int) or not isinstance(nanos, int)
            or nanos < 0 or nanos >= 1_000_000_000
        ):
            raise ValueError("FINAM_SCHEDULE_TIMESTAMP_INVALID")
        if nanos % 1_000:
            raise ValueError("FINAM_SCHEDULE_SUBMICROSECOND_PRECISION_UNSUPPORTED")
        parsed = datetime.fromtimestamp(seconds, timezone.utc).replace(
            microsecond=nanos // 1000
        )
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            raise ValueError("FINAM_SCHEDULE_TIMESTAMP_MISSING")
        fraction = re.search(r"(?:T| )\d{2}:\d{2}:\d{2}\.(\d+)", raw)
        if fraction:
            digits = fraction.group(1)
            if len(digits) > 6 and any(char != "0" for char in digits[6:]):
                raise ValueError("FINAM_SCHEDULE_SUBMICROSECOND_PRECISION_UNSUPPORTED")
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            raise ValueError("FINAM_SCHEDULE_TIMESTAMP_INVALID") from None
    else:
        raise ValueError("FINAM_SCHEDULE_TIMESTAMP_INVALID")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("FINAM_SCHEDULE_TIMEZONE_MISSING")
    return parsed


def finam_schedule_diagnostics(payload: Mapping[str, Any]) -> dict[str, Any]:
    """Summarize provider session labels and interval shapes without trusting them.

    This is observability only. It never marks an interval as tradable.
    """
    sessions = payload.get("sessions") if isinstance(payload, Mapping) else None
    if not isinstance(sessions, list):
        return {
            "session_count": 0,
            "session_types": {},
            "interval_shapes": {},
        }

    session_types: dict[str, int] = {}
    interval_shapes: dict[str, int] = {}
    for item in sessions[:500]:
        if not isinstance(item, Mapping):
            session_type = "<NON_OBJECT>"
            interval_shape = "<NON_OBJECT>"
        else:
            raw_type = str(item.get("type") or "").strip().upper()
            session_type = "".join(
                char for char in raw_type if char.isprintable()
            )[:64] or "<MISSING>"
            interval = item.get("interval")
            if isinstance(interval, Mapping):
                fields = sorted(
                    key for key in ("start_time", "end_time")
                    if key in interval
                )
                interval_shape = "+".join(fields) if fields else "<EMPTY_OBJECT>"
            elif interval is None:
                interval_shape = "<MISSING>"
            else:
                interval_shape = f"<{type(interval).__name__.upper()}>"
        session_types[session_type] = session_types.get(session_type, 0) + 1
        interval_shapes[interval_shape] = interval_shapes.get(interval_shape, 0) + 1

    return {
        "session_count": len(sessions),
        "session_types": dict(sorted(session_types.items())),
        "interval_shapes": dict(sorted(interval_shapes.items())),
    }


def finam_schedule_to_calendar_profile(
    payload: Mapping[str, Any],
    *,
    timezone_name: str = "Europe/Moscow",
) -> dict[str, Any]:
    """Convert authenticated Finam intervals into an exact, dated calendar."""
    if not isinstance(payload, Mapping):
        raise ValueError("FINAM_SCHEDULE_PAYLOAD_INVALID")
    sessions = payload.get("sessions")
    if not isinstance(sessions, list) or not sessions:
        raise ValueError("FINAM_SCHEDULE_EMPTY")
    try:
        zone = ZoneInfo(timezone_name)
    except ZoneInfoNotFoundError:
        raise ValueError("FINAM_SCHEDULE_TIMEZONE_INVALID") from None

    dated_sessions: dict[str, list[dict[str, Any]]] = {}
    excluded_session_types: dict[str, int] = {}
    for item in sessions:
        if not isinstance(item, Mapping):
            raise ValueError("FINAM_SCHEDULE_SESSION_INVALID")
        session_type = str(item.get("type") or "").strip().upper()
        if not session_type:
            raise ValueError("FINAM_SCHEDULE_SESSION_TYPE_MISSING")
        # Do not use substring matching or a permissive default. Finam sends
        # the session class as a string; only this exact allowlist is accepted.
        # Opening auctions, clearing, closed and unknown phases stay excluded.
        if session_type not in FINAM_TRADING_SESSION_TYPES:
            excluded_session_types[session_type] = (
                excluded_session_types.get(session_type, 0) + 1
            )
            continue
        interval = item.get("interval")
        if not isinstance(interval, Mapping):
            raise ValueError("FINAM_SCHEDULE_INTERVAL_INVALID")
        start = _finam_schedule_datetime(interval.get("start_time")).astimezone(zone)
        end = _finam_schedule_datetime(interval.get("end_time")).astimezone(zone)
        if end <= start:
            raise ValueError("FINAM_SCHEDULE_INTERVAL_ORDER_INVALID")
        day_offset = (end.date() - start.date()).days
        if day_offset not in (0, 1):
            raise ValueError("FINAM_SCHEDULE_INTERVAL_TOO_LONG")
        window = {
            "start": start.time().isoformat(),
            "end": end.time().isoformat(),
            "end_day_offset": day_offset,
        }
        windows = dated_sessions.setdefault(start.date().isoformat(), [])
        # A continuous window can be duplicated under TRADE and a phase label.
        if window not in windows:
            windows.append(window)

    if not dated_sessions:
        raise ValueError("FINAM_SCHEDULE_TRADE_INTERVALS_MISSING")
    # Provider payload order is not guaranteed (TRADE may precede EARLY_TRADING).
    # Publish deterministic chronological windows for each exchange date.
    for windows in dated_sessions.values():
        windows.sort(key=lambda item: (
            item["start"], item["end"], item["end_day_offset"]
        ))
    return {
        "timezone": timezone_name,
        "source": "FINAM_ASSET_SCHEDULE",
        "verified": True,
        "session_type_policy": "FINAM_TRADING_SESSION_TYPES_V1",
        "weekly_sessions": {},
        "holidays": [],
        "special_sessions": dated_sessions,
        "excluded_session_types": dict(sorted(excluded_session_types.items())),
    }


def _parse_clock(value: object, field: str) -> time:
    if not isinstance(value, str):
        raise ValueError(f"{field} must be HH:MM[:SS[.ffffff]]")
    try:
        parsed = time.fromisoformat(value)
    except ValueError:
        raise ValueError(f"{field} must be HH:MM[:SS[.ffffff]]") from None
    if parsed.tzinfo is not None:
        raise ValueError(f"{field} must not include a timezone")
    return parsed


def _clock_microseconds(value: time) -> int:
    return (
        ((value.hour * 60 + value.minute) * 60 + value.second) * 1_000_000
        + value.microsecond
    )


def _parse_sessions(raw: object) -> tuple[tuple[time, time, int], ...]:
    if not isinstance(raw, list):
        raise ValueError("sessions must be a list")
    result = []
    for item in raw:
        if not isinstance(item, Mapping):
            raise ValueError("each session must be an object")
        start = _parse_clock(item.get("start"), "start")
        end = _parse_clock(item.get("end"), "end")
        offset = item.get("end_day_offset", 0)
        if isinstance(offset, bool) or offset not in (0, 1):
            raise ValueError("end_day_offset must be 0 or 1")
        start_time = _clock_microseconds(start)
        end_time = _clock_microseconds(end)
        if (
            (offset == 0 and end_time <= start_time)
            or (offset == 1 and end_time >= start_time)
        ):
            raise ValueError("session end and end_day_offset are inconsistent")
        result.append((start, end, int(offset)))
    return tuple(result)


class FuturesSessionCalendar:
    """Resolve sessions only from exact-symbol, explicitly verified profiles."""

    def __init__(self, profiles: Mapping[str, Any] | None = None) -> None:
        self._profiles: dict[str, dict[str, Any]] = {}
        self._errors: dict[str, str] = {}
        if profiles is None:
            profiles = {}
        if not isinstance(profiles, Mapping):
            raise ValueError("FUTURES_SESSIONS must be an object")
        seen_symbols: set[str] = set()
        for raw_symbol, raw_profile in profiles.items():
            symbol = str(raw_symbol or "").strip().upper()
            if not symbol:
                continue
            if symbol in seen_symbols:
                self._profiles.pop(symbol, None)
                self._errors[symbol] = "SESSION_CALENDAR_SYMBOL_DUPLICATE"
                continue
            seen_symbols.add(symbol)
            if not isinstance(raw_profile, Mapping):
                self._errors[symbol] = "SESSION_CALENDAR_PROFILE_INVALID"
                continue
            try:
                self._profiles[symbol] = self._validate_profile(raw_profile)
            except (TypeError, ValueError, ZoneInfoNotFoundError) as exc:
                self._errors[symbol] = str(exc)

    @staticmethod
    def _validate_profile(raw: Mapping[str, Any]) -> dict[str, Any]:
        timezone_name = str(raw.get("timezone") or "").strip()
        if not timezone_name:
            raise ValueError("SESSION_TIMEZONE_REQUIRED")
        zone = ZoneInfo(timezone_name)
        source = str(raw.get("source") or "").strip()
        if not source:
            raise ValueError("SESSION_SOURCE_REQUIRED")
        verified = raw.get("verified")
        if not isinstance(verified, bool):
            raise ValueError("SESSION_VERIFIED_MUST_BE_BOOLEAN")
        weekly = raw.get("weekly_sessions")
        if not isinstance(weekly, Mapping):
            raise ValueError("WEEKLY_SESSIONS_REQUIRED")
        parsed_weekly: dict[int, tuple[tuple[time, time, int], ...]] = {}
        for raw_day, raw_sessions in weekly.items():
            try:
                day = int(raw_day)
            except (TypeError, ValueError):
                raise ValueError("WEEKDAY_MUST_BE_0_TO_6") from None
            if str(day) != str(raw_day) or day < 0 or day > 6:
                raise ValueError("WEEKDAY_MUST_BE_0_TO_6")
            if day in parsed_weekly:
                raise ValueError("WEEKDAY_DUPLICATE")
            parsed_weekly[day] = _parse_sessions(raw_sessions)
        holidays_raw = raw.get("holidays", [])
        if not isinstance(holidays_raw, list):
            raise ValueError("HOLIDAYS_MUST_BE_A_LIST")
        holidays = set()
        for value in holidays_raw:
            try:
                holidays.add(date.fromisoformat(str(value)))
            except ValueError:
                raise ValueError("HOLIDAY_DATE_INVALID") from None
        special_raw = raw.get("special_sessions", {})
        if not isinstance(special_raw, Mapping):
            raise ValueError("SPECIAL_SESSIONS_MUST_BE_AN_OBJECT")
        special: dict[date, tuple[tuple[time, time, int], ...]] = {}
        for raw_date, raw_sessions in special_raw.items():
            try:
                special_date = date.fromisoformat(str(raw_date))
            except ValueError:
                raise ValueError("SPECIAL_SESSION_DATE_INVALID") from None
            if special_date in special:
                raise ValueError("SPECIAL_SESSION_DATE_DUPLICATE")
            special[special_date] = _parse_sessions(raw_sessions)
        return {
            "timezone_name": timezone_name,
            "zone": zone,
            "source": source,
            "verified": verified,
            "weekly": parsed_weekly,
            "holidays": holidays,
            "special": special,
        }

    def profile_status(self, symbol: str) -> dict[str, Any]:
        key = str(symbol or "").strip().upper()
        if key in self._errors:
            return {"ready": False, "reason": "SESSION_CALENDAR_INVALID", "detail": self._errors[key]}
        profile = self._profiles.get(key)
        if profile is None:
            return {"ready": False, "reason": "SESSION_CALENDAR_MISSING"}
        if not profile["verified"]:
            return {"ready": False, "reason": "SESSION_CALENDAR_UNVERIFIED"}
        if not profile["weekly"] and not profile["special"]:
            return {"ready": False, "reason": "SESSION_SCHEDULE_EMPTY"}
        return {"ready": True, "reason": None, "source": profile["source"], "timezone": profile["timezone_name"]}

    @staticmethod
    def _local_datetime(day: date, clock: time, zone: ZoneInfo) -> datetime:
        wall_time = datetime.combine(day, clock)
        valid_candidates: list[datetime] = []
        for fold in (0, 1):
            candidate = wall_time.replace(tzinfo=zone, fold=fold)
            round_trip = candidate.astimezone(timezone.utc).astimezone(zone)
            if round_trip.replace(tzinfo=None) == wall_time:
                valid_candidates.append(candidate)
        if not valid_candidates:
            raise ValueError("SESSION_TIME_NONEXISTENT_IN_TIMEZONE")
        offsets = {candidate.utcoffset() for candidate in valid_candidates}
        if len(offsets) > 1:
            raise ValueError("SESSION_TIME_AMBIGUOUS_IN_TIMEZONE")
        return valid_candidates[0]

    def _windows_for_date(self, profile: Mapping[str, Any], session_date: date) -> list[FuturesSessionWindow]:
        # A date-specific schedule is the most explicit calendar instruction:
        # it may open an otherwise holiday date or explicitly close a weekly day.
        if session_date in profile["special"]:
            sessions = profile["special"][session_date]
        elif session_date in profile["holidays"]:
            return []
        else:
            sessions = profile["weekly"].get(session_date.weekday(), ())
        zone = profile["zone"]
        windows = []
        for start_clock, end_clock, day_offset in sessions:
            start = self._local_datetime(session_date, start_clock, zone)
            end_date = session_date + timedelta(days=day_offset)
            end = self._local_datetime(end_date, end_clock, zone)
            if end <= start:
                raise ValueError("SESSION_WINDOW_INVALID")
            windows.append(FuturesSessionWindow(session_date, start, end))
        return windows

    def resolve(self, symbol: str, now: datetime) -> dict[str, Any]:
        """Return the active/next verified window; unknown data always means closed."""
        key = str(symbol or "").strip().upper()
        status = self.profile_status(key)
        if not status["ready"]:
            return {
                "symbol": key, "status": "UNKNOWN", "is_open": False,
                "reason": status["reason"], "session_start": None,
                "session_end": None, "next_open_at": None,
            }
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        profile = self._profiles[key]
        local_now = now.astimezone(profile["zone"])
        windows: list[FuturesSessionWindow] = []
        try:
            for offset in range(-1, 9):
                day = local_now.date() + timedelta(days=offset)
                windows.extend(self._windows_for_date(profile, day))
        except ValueError as exc:
            return {
                "symbol": key, "status": "UNKNOWN", "is_open": False,
                "reason": str(exc), "exchange_date": local_now.date().isoformat(),
                "session_start": None, "session_end": None, "next_open_at": None,
            }
        windows.sort(key=lambda item: item.start)
        if any(current.start < previous.end for previous, current in zip(windows, windows[1:])):
            return {
                "symbol": key, "status": "UNKNOWN", "is_open": False,
                "reason": "SESSION_WINDOWS_OVERLAP", "session_start": None,
                "session_end": None, "next_open_at": None,
            }
        active = [item for item in windows if item.start <= local_now < item.end]
        if len(active) > 1:
            return {
                "symbol": key, "status": "UNKNOWN", "is_open": False,
                "reason": "SESSION_WINDOWS_OVERLAP", "session_start": None,
                "session_end": None, "next_open_at": None,
            }
        if active:
            window = active[0]
            return {
                "symbol": key, "status": "OPEN", "is_open": True,
                "reason": "SESSION_OPEN", "session_date": window.session_date.isoformat(),
                "exchange_date": local_now.date().isoformat(),
                "session_start": window.start.isoformat(), "session_end": window.end.isoformat(),
                "next_open_at": None, "source": profile["source"],
            }
        upcoming = next((item for item in windows if item.start > local_now), None)
        return {
            "symbol": key, "status": "CLOSED", "is_open": False,
            "reason": "OUTSIDE_VERIFIED_SESSION", "session_date": None,
            "exchange_date": local_now.date().isoformat(),
            "session_start": None, "session_end": None,
            "next_open_at": upcoming.start.isoformat() if upcoming else None,
            "source": profile["source"],
        }
