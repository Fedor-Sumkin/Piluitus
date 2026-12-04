import asyncio
import logging
import math
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone, timedelta
from urllib.parse import quote as url_quote
from collections.abc import Callable, Iterable
from typing import Any
import json
import inspect
import os
import re
import time
import websockets
import httpx

logger = logging.getLogger("Piluitus.FinamGateway")
# Finam event timestamps occasionally step backwards by a few milliseconds
# across sequential WebSocket DATA frames. Material reversals remain rejected.
_ORDER_BOOK_EVENT_REORDER_TOLERANCE_SEC = 0.020
JOURNAL_FILE = "trading_journal.json"
_MOSCOW_TZ = timezone(timedelta(hours=3), name="MSK")


from exchange.finam_market_stream import (
    FinamMarketStreamMixin,
    _coalesce_queued_market_event,
    _event_timestamp_to_monotonic,
    _should_resync_position_order_book,
    _websocket_close_code,
    _websocket_disconnect_log_level,
    _websocket_keepalive_settings,
)
from exchange.finam_order_book import FinamOrderBookMixin

class FinamBrokerClient(FinamMarketStreamMixin, FinamOrderBookMixin):
    def __init__(self, token: str, is_demo: bool = True):
        self.token = token
        # Единый промышленный хост REST v2 шлюзов Финам
        self.host = "api.finam.ru"
        self.base_url = f"https://{self.host}"
        # Эндпоинт WebSocket‑сервера Финам согласно спецификации API v2
        self.ws_endpoint = f"wss://{self.host}/ws"
        self.jwt_token = ""
        self.headers: dict[str, str] = {}
        # Serializes JWT refreshes triggered by concurrent REST requests.
        self._auth_refresh_lock = asyncio.Lock()
        self._account_discovery_lock = asyncio.Lock()
        self._metadata_account_discovery_lock = asyncio.Lock()
        self.is_demo = bool(is_demo)
        # Execution account identity is used only by LIVE order/account endpoints.
        self.account_id: str = ""
        self.account_id_source: str = "unresolved"
        # PAPER uses a separate read-only account context because Finam GetAsset
        # requires account_id even though the simulator never routes orders to it.
        self.metadata_account_id: str = ""
        self.metadata_account_id_source: str = "unresolved"
        self.account_ids: list[str] = []
        self.session_details: dict[str, Any] = {}
        self.account_details: dict[str, dict[str, Any]] = {}
        self.client: Any = None
        self.is_ws_running = False
        # True only after the current Finam socket has confirmed HANDSHAKE_SUCCESS.
        # The dashboard reads this separately from the reconnect-loop running flag.
        self._market_stream_connected = False
        # Local level maps for ORDER_BOOK deltas.
        self._order_book_state: dict[str, dict[str, Any]] = {}
        # Last parser outcome distinguishes a valid delta with no BBO change
        # from a malformed/unrecognized payload.
        self._last_order_book_payload_valid = False
        self._last_order_book_out_of_order = False
        self._last_order_book_out_of_order_tickers: set[str] = set()
        self._last_order_book_unrecognized_tickers: set[str] = set()
        self._last_order_book_out_of_order_details: dict[str, dict[str, Any]] = {}
        # Optional synchronous callback supplied by main.py. It returns tickers
        # with live positions that must retain BBO even after leaving the screener.
        self.open_positions_provider: Callable[[], Iterable[str]] | None = None
        # Finam publishes per-instrument session intervals; cache them by Moscow date.
        self._asset_schedule_cache: dict[str, tuple[float, dict[str, Any] | None]] = {}
        # Public MOEX ISS instrument specifications are static during a session.
        # Cache verified TQBR metadata to avoid re-querying all 88 symbols every 15 minutes.
        self._moex_asset_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self._moex_asset_cache_ttl_sec = 6.0 * 60.0 * 60.0
        self._asset_schedule_locks: dict[str, asyncio.Lock] = {}
        # Per-symbol throttle for detailed crossed-BBO diagnostics.
        self._crossed_bbo_log_last_at: dict[str, float] = {}
        # Track a crossed-book episode from first detection until the next
        # coherent BBO is published. Individual crossed deltas are not episodes.
        self._crossed_bbo_since: dict[str, float] = {}
        # A forced resubscription invalidates the local delta chain. Ignore all
        # deltas for that symbol until Finam supplies a fresh full snapshot.
        self._order_book_snapshot_required: set[str] = set()
        self._last_order_book_snapshot_wait_tickers: set[str] = set()
        self._crossed_bbo_resubscribe_at: dict[str, float] = {}
        # Diagnostic REST fallback backoff, isolated per instrument.
        self._order_book_http_backoff: dict[str, tuple[float, int]] = {}

    # ------------------------------------------------------------------
    # 1️⃣  CONNECT 
    # ------------------------------------------------------------------
    async def connect(self):
        """Получить JWT через официальный REST endpoint Finam и проверить авторизацию."""
        if not self.token or self.token == "default_demo_token":
            raise RuntimeError("FINAM_TOKEN не задан. Укажите API-токен Finam в .env.")

        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.post(
                f"{self.base_url}/v1/sessions",
                json={"secret": self.token},
                headers={"Content-Type": "application/json"},
            )
            response.raise_for_status()
            payload = response.json()

        jwt = payload.get("token") or payload.get("access_token")
        if not jwt:
            raise RuntimeError(f"Finam не вернул JWT при авторизации: {payload!r}")

        self.jwt_token = str(jwt)
        self.headers = {
            "Authorization": f"Bearer {self.jwt_token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        logger.info("Авторизация Finam Trade API подтверждена.")

    async def get_session_details(self) -> dict[str, Any] | None:
        """Return account IDs explicitly granted to the current JWT session."""
        if not self.jwt_token:
            return None
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.post(
                    f"{self.base_url}/v1/sessions/details",
                    json={"token": self.jwt_token},
                    headers={"Content-Type": "application/json", "Accept": "application/json"},
                )
                response.raise_for_status()
                payload = response.json()
            if not isinstance(payload, dict):
                raise ValueError("Finam session details response is not a JSON object")
            return payload
        except httpx.HTTPStatusError as exc:
            logger.warning(
                "Finam session details failed: HTTP %s; response=%s",
                exc.response.status_code,
                self._safe_response_hint(exc.response),
            )
            return None
        except (httpx.RequestError, ValueError, TypeError) as exc:
            logger.warning("Finam session details request failed: %s", type(exc).__name__)
            return None

    async def discover_metadata_account_id(self) -> str | None:
        """Resolve a session-authorized account ID for read-only GetAsset metadata.

        Finam currently requires account_id on GetAsset. PAPER remains an internal
        pseudo-account: this ID is used only as a REST metadata query context and is
        never copied into self.account_id or used for order routing.
        """
        async with self._metadata_account_discovery_lock:
            if self.metadata_account_id:
                return self.metadata_account_id

            details = await self.get_session_details()
            session_data = details if isinstance(details, dict) else {}
            nested = session_data.get("session") or session_data.get("data")
            if isinstance(nested, dict):
                session_data = nested
            raw_ids = session_data.get("account_ids")
            account_ids = list(dict.fromkeys(
                str(value).strip()
                for value in (raw_ids if isinstance(raw_ids, list) else [])
                if isinstance(value, (str, int)) and str(value).strip()
            ))
            self.account_ids = account_ids

            explicit_id = str(os.getenv("FINAM_ACCOUNT_ID", "") or "").strip()
            legacy_id = str(os.getenv("FINAM_CLIENT_ID", "") or "").strip()
            selected = ""
            source = ""

            if account_ids:
                if explicit_id and explicit_id in account_ids:
                    selected, source = explicit_id, "session_details_FINAM_ACCOUNT_ID"
                elif legacy_id and legacy_id in account_ids:
                    selected, source = legacy_id, "session_details_FINAM_CLIENT_ID"
                else:
                    # Every ID here is explicitly authorized by this JWT session.
                    # GetAsset lot_size is exchange metadata, not an order request.
                    selected, source = account_ids[0], "session_details_first_authorized_account"
            else:
                # Older token configurations may omit account_ids. Verify only
                # explicitly configured candidates; never guess an account number.
                candidates = []
                if explicit_id:
                    candidates.append((explicit_id, "scoped_FINAM_ACCOUNT_ID"))
                if legacy_id and legacy_id != explicit_id:
                    candidates.append((legacy_id, "scoped_FINAM_CLIENT_ID"))
                for candidate_id, candidate_source in candidates:
                    payload = await self.get_account(candidate_id)
                    if not isinstance(payload, dict):
                        continue
                    account_data = payload.get("account")
                    if isinstance(account_data, dict):
                        payload = account_data
                    returned_id = str(
                        payload.get("account_id") or payload.get("id") or ""
                    ).strip()
                    if not returned_id or returned_id == candidate_id:
                        selected, source = candidate_id, candidate_source
                        break

            if not selected:
                logger.warning(
                    "[FINAM METADATA CONTEXT] read-only account context could not be resolved; "
                    "GetAsset refresh is skipped. PAPER pseudo-account and order routing are unchanged."
                )
                return None

            self.metadata_account_id = selected
            self.metadata_account_id_source = source
            logger.info(
                "[FINAM METADATA CONTEXT] read-only context resolved; source=%s; "
                "authorized_accounts=%d; selected=%s; purpose=GetAsset metadata only; "
                "PAPER order routing remains internal.",
                source,
                len(account_ids),
                self._mask_account_id(selected),
            )
            return self.metadata_account_id

    async def get_account(self, account_id: str) -> dict[str, Any] | None:
        """Fetch account metadata for an explicit or session-authorized account ID."""
        account = str(account_id or "").strip()
        if not self.jwt_token or not account:
            return None
        url = f"{self.base_url}/v1/accounts/{url_quote(account, safe='')}"
        request_jwt = self.jwt_token
        for attempt in range(2):
            try:
                async with httpx.AsyncClient(timeout=8.0) as client:
                    response = await client.get(
                        url,
                        headers={"Authorization": f"Bearer {self.jwt_token}", "Accept": "application/json"},
                    )
                    response.raise_for_status()
                    payload = response.json()
                return payload if isinstance(payload, dict) else None
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 401 and attempt == 0:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        continue
                logger.warning(
                    "Finam account details unavailable for %s: HTTP %s; response=%s",
                    self._mask_account_id(account),
                    exc.response.status_code,
                    self._safe_response_hint(exc.response),
                )
                return None
            except (httpx.RequestError, ValueError, TypeError) as exc:
                logger.warning(
                    "Finam account details request failed for %s: %s",
                    self._mask_account_id(account),
                    type(exc).__name__,
                )
                return None
        return None

    @staticmethod
    def _mask_account_id(account_id: str) -> str:
        value = str(account_id or "")
        return f"***{value[-4:]}" if len(value) > 4 else "***"

    @staticmethod
    def _account_type_text(account: dict[str, Any] | None) -> str:
        if not isinstance(account, dict):
            return ""
        return str(account.get("type") or account.get("account_type") or "").strip().upper()

    @classmethod
    def _is_demo_account(cls, account: dict[str, Any] | None) -> bool:
        if not isinstance(account, dict):
            return False
        if account.get("is_demo") is True:
            return True
        return any(marker in cls._account_type_text(account) for marker in ("DEMO", "SIMULATION", "PAPER"))

    @classmethod
    def _is_live_account(cls, account: dict[str, Any] | None) -> bool:
        if not isinstance(account, dict):
            return False
        if account.get("is_demo") is False:
            return True
        return any(marker in cls._account_type_text(account) for marker in ("REAL", "LIVE"))

    @classmethod
    def _choose_account_id(
        cls,
        account_ids: list[str],
        explicit_account_id: str,
        legacy_client_id: str,
        account_details: dict[str, dict[str, Any]],
        is_demo: bool,
    ) -> tuple[str, str]:
        """Choose only an account authorized by the current JWT session."""
        ids = list(dict.fromkeys(str(value).strip() for value in account_ids if str(value).strip()))

        def mode_matches(account_id: str) -> bool:
            details = account_details.get(account_id)
            if is_demo and cls._is_live_account(details):
                return False
            if not is_demo and cls._is_demo_account(details):
                return False
            return True

        # FINAM_ACCOUNT_ID is preferred, but a stale explicit setting must not
        # prevent use of FINAM_CLIENT_ID when the latter is independently present
        # in the authenticated session's account_ids list.
        if explicit_account_id and explicit_account_id in ids and mode_matches(explicit_account_id):
            return explicit_account_id, "FINAM_ACCOUNT_ID"

        if legacy_client_id and legacy_client_id in ids and mode_matches(legacy_client_id):
            source = "FINAM_CLIENT_ID_matched_account_ids"
            if explicit_account_id and explicit_account_id != legacy_client_id:
                source += "_after_explicit_reject"
            return legacy_client_id, source

        # An explicit account ID is never silently replaced by an arbitrary
        # single account from the session. It may only fall back to the configured
        # legacy value when that value is itself session-authorized.
        if explicit_account_id:
            return "", "FINAM_ACCOUNT_ID_not_authorized_or_mode_mismatch"
        if legacy_client_id and legacy_client_id in ids:
            return "", "FINAM_CLIENT_ID_mode_mismatch"

        if len(ids) == 1:
            only_id = ids[0]
            if not mode_matches(only_id):
                return "", "single_account_mode_mismatch"
            return only_id, "session_details_single_account"

        if is_demo:
            candidates = [value for value in ids if cls._is_demo_account(account_details.get(value))]
            source = "session_details_unique_demo_account"
        else:
            candidates = [value for value in ids if cls._is_live_account(account_details.get(value))]
            source = "session_details_unique_live_account"
        if len(candidates) == 1:
            return candidates[0], source
        return "", "ambiguous_account_selection"

    async def discover_accounts(self) -> str | None:
        """Resolve one account from the authenticated session or a scoped account GET.

        Finam may return an empty account_ids array for some established token
        configurations. In that case each explicitly configured candidate is
        checked independently through GET /v1/accounts/{id}; a failed preferred
        FINAM_ACCOUNT_ID must not suppress verification of FINAM_CLIENT_ID.
        """
        async with self._account_discovery_lock:
            if self.account_id:
                return self.account_id

            details = await self.get_session_details()
            details_available = isinstance(details, dict)
            if not details_available:
                logger.warning(
                    "[FINAM ACCOUNT DISCOVERY] session details недоступны; "
                    "будут проверены только явно заданные FINAM_ACCOUNT_ID/FINAM_CLIENT_ID "
                    "через scoped GET /v1/accounts/{id}."
                )
                details = {}

            raw_ids = details.get("account_ids")
            raw_type = type(raw_ids).__name__
            ids_source = raw_ids if isinstance(raw_ids, list) else []
            account_ids = list(dict.fromkeys(
                str(value).strip() for value in ids_source
                if isinstance(value, (str, int)) and str(value).strip()
            ))
            self.session_details = details
            logger.info(
                "[FINAM ACCOUNT DISCOVERY] response_keys=%s; account_ids_type=%s; "
                "account_ids_count=%d; readonly=%s; session_details_available=%s.",
                ",".join(sorted(str(key) for key in details.keys()))[:300] or "-",
                raw_type,
                len(account_ids),
                bool(details.get("readonly", False)),
                details_available,
            )

            explicit_id = str(os.getenv("FINAM_ACCOUNT_ID", "") or "").strip()
            legacy_id = str(os.getenv("FINAM_CLIENT_ID", "") or "").strip()
            account_details: dict[str, dict[str, Any]] = {}
            selected = ""
            source = ""

            if account_ids:
                self.account_ids = account_ids
                for candidate_id in account_ids:
                    account_payload = await self.get_account(candidate_id)
                    if not isinstance(account_payload, dict):
                        continue
                    nested = account_payload.get("account")
                    if isinstance(nested, dict):
                        account_payload = nested
                    account_details[candidate_id] = account_payload

                selected, source = self._choose_account_id(
                    account_ids, explicit_id, legacy_id, account_details, self.is_demo
                )
                if not selected:
                    if explicit_id:
                        reason = (
                            "FINAM_ACCOUNT_ID не авторизован/не соответствует режиму, "
                            "а FINAM_CLIENT_ID не подтверждён этим списком счетов"
                        )
                    elif len(account_ids) > 1:
                        reason = "несколько счетов без единственного однозначного типа DEMO/LIVE"
                    else:
                        reason = "тип единственного счёта не соответствует FINAM_DEMO"
                    logger.error(
                        "⛔ [FINAM ACCOUNT DISCOVERY] выбор счёта не выполнен: %s; доступно=%d; "
                        "новые входы остаются заблокированы.",
                        reason, len(account_ids),
                    )
                    self.account_details = account_details
                    return None
            else:
                # GET /accounts/{id} is scoped by the requested account path and
                # returns 404 when the JWT cannot access that account. Try both
                # configured names in priority order, without logging their values.
                candidates: list[tuple[str, str]] = []
                if explicit_id:
                    candidates.append((explicit_id, "FINAM_ACCOUNT_ID"))
                if legacy_id and legacy_id != explicit_id:
                    candidates.append((legacy_id, "FINAM_CLIENT_ID"))

                for candidate_id, candidate_source in candidates:
                    account_payload = await self.get_account(candidate_id)
                    if isinstance(account_payload, dict):
                        nested = account_payload.get("account")
                        if isinstance(nested, dict):
                            account_payload = nested
                    returned_id = ""
                    if isinstance(account_payload, dict):
                        returned_id = str(
                            account_payload.get("account_id") or account_payload.get("id") or ""
                        ).strip()
                    identity_ok = not returned_id or returned_id == candidate_id
                    mode_ok = isinstance(account_payload, dict) and not (
                        (self.is_demo and self._is_live_account(account_payload))
                        or (not self.is_demo and self._is_demo_account(account_payload))
                    )
                    payload_ok = isinstance(account_payload, dict) and bool(account_payload)
                    if payload_ok and identity_ok and mode_ok:
                        selected = candidate_id
                        # Keep source labels stable: callers should not need to
                        # parse implementation details of how the ID was verified.
                        source = candidate_source
                        account_ids = [candidate_id]
                        account_details[candidate_id] = account_payload
                        logger.info(
                            "[FINAM ACCOUNT DISCOVERY] account_ids пуст/отсутствует; "
                            "%s подтверждён GET /v1/accounts/{id}; response_id_present=%s; mode_ok=%s.",
                            candidate_source, bool(returned_id), mode_ok,
                        )
                        break

                    logger.warning(
                        "[FINAM ACCOUNT DISCOVERY] %s не подтверждён GET /v1/accounts/{id}: "
                        "payload_ok=%s; identity_match=%s; mode_ok=%s; проверяется следующий "
                        "явно заданный кандидат, если он есть.",
                        candidate_source, payload_ok, identity_ok, mode_ok,
                    )

                if not selected:
                    self.account_ids = []
                    self.account_details = account_details
                    if not candidates:
                        reason = "account_ids пуст/отсутствует, FINAM_ACCOUNT_ID и FINAM_CLIENT_ID не заданы"
                    else:
                        reason = "ни один явно заданный идентификатор не подтверждён GET /v1/accounts/{id}"
                    logger.error(
                        "⛔ [FINAM ACCOUNT DISCOVERY] %s; новые входы заблокированы.",
                        reason,
                    )
                    return None

            self.account_ids = account_ids
            self.account_details = account_details
            self.account_id = selected
            self.account_id_source = source
            selected_details = account_details.get(selected, {})
            logger.info(
                "✅ [FINAM ACCOUNT DISCOVERY] доступно=%d; выбран=%s; source=%s; type=%s; readonly=%s.",
                len(account_ids), self._mask_account_id(selected), source,
                self._account_type_text(selected_details) or "unknown",
                bool(details.get("readonly", False)),
            )
            return self.account_id

    async def _refresh_auth_if_unchanged(self, rejected_token: str) -> bool:
        """Refresh the REST JWT once when a request proves the current token is rejected.

        Concurrent 401 responses share one refresh: requests that observed the old
        token reuse the newly issued JWT instead of repeatedly authenticating.
        """
        async with self._auth_refresh_lock:
            if self.jwt_token and self.jwt_token != rejected_token:
                return True
            try:
                await self.connect()
            except Exception as exc:
                logger.warning(
                    "Не удалось обновить JWT Finam после HTTP 401 (%s).",
                    type(exc).__name__,
                )
                return False
            return bool(self.jwt_token)

    async def _request_asset_schedule(
        self, url: str, jwt_token: str
    ) -> dict[str, Any]:
        """Fetch one schedule using the supplied JWT."""
        async with httpx.AsyncClient(timeout=5.0) as client:
            response = await client.get(
                url,
                headers={
                    "Authorization": f"Bearer {jwt_token}",
                    "Accept": "application/json",
                },
            )
            response.raise_for_status()
            payload = response.json()
        if not isinstance(payload, dict):
            raise ValueError("Finam schedule response is not a JSON object")
        return payload

    async def get_historical_m1_bars(
        self, ticker: str, lookback_minutes: int = 120
    ) -> list[dict[str, Any]]:
        """Fetch historical M1 OHLC bars; callers must discard the still-open bar."""
        if not self.jwt_token:
            return []
        normalized = str(ticker or "").strip().upper().split("@", 1)[0]
        if not normalized:
            return []
        symbol = f"{normalized}@MISX"
        minutes = min(360, max(30, int(lookback_minutes)))
        end_time = datetime.now(timezone.utc)
        start_time = end_time - timedelta(minutes=minutes)
        params = {
            "timeframe": "TIME_FRAME_M1",
            "interval.start_time": start_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
            "interval.end_time": end_time.isoformat(timespec="seconds").replace("+00:00", "Z"),
        }
        url = f"{self.base_url}/v1/instruments/{url_quote(symbol, safe='@')}/bars"
        request_jwt = self.jwt_token
        for attempt in range(2):
            try:
                async with httpx.AsyncClient(timeout=httpx.Timeout(8.0, connect=3.0)) as client:
                    response = await client.get(
                        url,
                        headers={"Authorization": f"Bearer {self.jwt_token}", "Accept": "application/json"},
                        params=params,
                    )
                    response.raise_for_status()
                    payload = response.json()
                bars = payload.get("bars", []) if isinstance(payload, dict) else []
                if not isinstance(bars, list):
                    return []
                return [bar for bar in bars if isinstance(bar, dict)]
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 401 and attempt == 0:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        request_jwt = self.jwt_token
                        continue
                logger.warning(
                    "Finam M1 history %s unavailable: HTTP %s; live-built ATR remains active.",
                    normalized, exc.response.status_code,
                )
                return []
            except (httpx.RequestError, ValueError, TypeError) as exc:
                logger.warning(
                    "Finam M1 history %s request failed (%s); live-built ATR remains active.",
                    normalized, type(exc).__name__,
                )
                return []
        return []

    async def get_assets(self) -> list[dict[str, Any]]:
        """Fetch Finam's tradable asset directory once for tick-size metadata."""
        if not self.jwt_token:
            return []
        url = f"{self.base_url}/v1/assets"
        request_jwt = self.jwt_token
        for attempt in range(2):
            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    response = await client.get(url, headers={
                        "Authorization": f"Bearer {self.jwt_token}", "Accept": "application/json",
                    })
                    response.raise_for_status()
                    payload = response.json()
                if isinstance(payload, dict):
                    assets = payload.get("assets", [])
                    return [item for item in assets if isinstance(item, dict)] if isinstance(assets, list) else []
                return []
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 401 and attempt == 0:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        continue
                logger.warning("Finam asset directory unavailable: HTTP %s; static metadata fallback remains active.", exc.response.status_code)
                return []
            except (httpx.RequestError, ValueError, TypeError) as exc:
                logger.warning("Finam asset directory unavailable (%s); static metadata fallback remains active.", type(exc).__name__)
                return []
        return []

    async def get_moex_asset(self, ticker: str) -> dict[str, Any] | None:
        """Fetch public MOEX TQBR security metadata without a Finam brokerage account.

        The ISS security table is the exchange source of truth for LOTSIZE.
        MINSTEP is converted to the scaled integer representation used by the
        existing ASSET_METADATA parser (MINSTEP * 10**DECIMALS).
        """
        normalized = str(ticker or "").strip().upper().split("@", 1)[0]
        if not normalized or not re.fullmatch(r"[A-Z0-9._-]{1,32}", normalized):
            return None

        cached = self._moex_asset_cache.get(normalized)
        now = time.monotonic()
        if cached and now - cached[0] <= self._moex_asset_cache_ttl_sec:
            return dict(cached[1])

        url = (
            "https://iss.moex.com/iss/engines/stock/markets/shares/"
            f"boards/TQBR/securities/{url_quote(normalized, safe='')}.json"
        )
        params = {
            "iss.meta": "off",
            "iss.only": "securities",
            "securities.columns": "SECID,BOARDID,LOTSIZE,MINSTEP,DECIMALS,SHORTNAME,SECNAME",
        }
        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(8.0, connect=3.0),
                headers={"Accept": "application/json", "User-Agent": "PILUITUS-market-metadata/1.0"},
            ) as client:
                response = await client.get(url, params=params)
                response.raise_for_status()
                payload = response.json()
        except httpx.HTTPStatusError as exc:
            logger.warning(
                "MOEX ISS metadata %s unavailable: HTTP %s; TQBR exchange lot remains unconfirmed.",
                normalized, exc.response.status_code,
            )
            return None
        except (httpx.RequestError, ValueError, TypeError) as exc:
            logger.warning(
                "MOEX ISS metadata %s request failed: %s; TQBR exchange lot remains unconfirmed.",
                normalized, type(exc).__name__,
            )
            return None

        block = payload.get("securities") if isinstance(payload, dict) else None
        if not isinstance(block, dict):
            logger.warning("MOEX ISS metadata %s returned no securities block.", normalized)
            return None
        columns = block.get("columns")
        rows = block.get("data")
        if not isinstance(columns, list) or not isinstance(rows, list):
            logger.warning("MOEX ISS metadata %s returned an invalid securities table.", normalized)
            return None

        for row in rows:
            if isinstance(row, dict):
                record = row
            elif isinstance(row, (list, tuple)) and len(row) == len(columns):
                record = dict(zip(columns, row))
            else:
                continue

            secid = str(record.get("SECID") or "").strip().upper()
            board = str(record.get("BOARDID") or "").strip().upper()
            if secid != normalized or board != "TQBR":
                continue

            try:
                raw_lot = record.get("LOTSIZE")
                lot_float = float(raw_lot)
                lot_size = int(lot_float)
                if not math.isfinite(lot_float) or lot_size <= 0 or lot_float != lot_size:
                    raise ValueError("invalid LOTSIZE")
            except (TypeError, ValueError, OverflowError):
                logger.warning("MOEX ISS metadata %s has invalid LOTSIZE; exchange lot remains unconfirmed.", normalized)
                return None

            decimals = -1
            try:
                raw_decimals = record.get("DECIMALS")
                decimals = int(raw_decimals)
                if decimals < 0 or decimals > 10:
                    decimals = -1
            except (TypeError, ValueError, OverflowError):
                decimals = -1

            min_step_units = 0
            if decimals >= 0:
                try:
                    from decimal import Decimal
                    raw_step = Decimal(str(record.get("MINSTEP")))
                    scaled_step = raw_step * (Decimal(10) ** decimals)
                    if raw_step > 0 and scaled_step == scaled_step.to_integral_value():
                        min_step_units = int(scaled_step)
                except (TypeError, ValueError, ArithmeticError):
                    min_step_units = 0

            result = {
                "symbol": f"{normalized}@MISX",
                "ticker": normalized,
                "mic": "MISX",
                "board": "TQBR",
                "decimals": decimals,
                "min_step": min_step_units,
                "lot_size": {"value": str(lot_size)},
                "quote_currency": "RUB",
                "name": str(record.get("SECNAME") or record.get("SHORTNAME") or ""),
                "metadata_source": "MOEX_ISS_TQBR",
            }
            self._moex_asset_cache[normalized] = (time.monotonic(), dict(result))
            return result

        logger.warning(
            "MOEX ISS metadata %s has no matching TQBR security row; exchange lot remains unconfirmed.",
            normalized,
        )
        return None

    async def get_asset(self, ticker: str, account_id: str | None = None) -> dict[str, Any] | None:
        """Fetch detailed instrument metadata (decimals, min_step, exchange lot_size)."""
        if not self.jwt_token:
            logger.warning(
                "Finam GetAsset %s skipped: JWT is empty; public exchange lot metadata unavailable.",
                str(ticker or "").strip().upper()[:32] or "<empty>",
            )
            return None
        normalized = str(ticker or "").strip().upper().split("@", 1)[0]
        if not normalized:
            return None
        symbol = f"{normalized}@MISX"
        # Finam validates account_id on GetAsset. PAPER supplies a separately
        # discovered read-only metadata context; it never populates the LIVE
        # execution account field and is never used for order placement.
        account = str(account_id or self.metadata_account_id or "").strip()
        params = {"account_id": account} if account and account != "UNKNOWN_ACCOUNT" else None
        url = f"{self.base_url}/v1/assets/{url_quote(symbol, safe='@')}"
        request_jwt = self.jwt_token
        for attempt in range(2):
            response: httpx.Response | None = None
            try:
                async with httpx.AsyncClient(timeout=httpx.Timeout(8.0, connect=3.0)) as client:
                    response = await client.get(
                        url,
                        headers={
                            "Authorization": f"Bearer {self.jwt_token}",
                            "Accept": "application/json",
                        },
                        params=params,
                    )
                    response.raise_for_status()
                    try:
                        payload = response.json()
                    except (ValueError, TypeError) as exc:
                        logger.warning(
                            "Finam GetAsset %s returned invalid JSON: %s; HTTP %s; content_type=%s; body=%s",
                            normalized, type(exc).__name__, response.status_code,
                            response.headers.get("content-type", "<missing>"),
                            self._safe_response_hint(response),
                        )
                        return None
                if isinstance(payload, dict):
                    return payload
                logger.warning(
                    "Finam GetAsset %s returned unexpected payload type=%s; HTTP %s; content_type=%s; body=%s",
                    normalized, type(payload).__name__, response.status_code,
                    response.headers.get("content-type", "<missing>"),
                    self._safe_response_hint(response),
                )
                return None
            except httpx.HTTPStatusError as exc:
                status = int(exc.response.status_code)
                if status == 401 and attempt == 0:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        request_jwt = self.jwt_token
                        continue
                logger.warning(
                    "Finam GetAsset %s failed: HTTP %s; request_symbol=%s; account_context=%s; response=%s",
                    normalized, status, symbol, bool(params),
                    self._safe_response_hint(exc.response),
                )
                return None
            except httpx.RequestError as exc:
                detail = re.sub(r"\s+", " ", str(exc)).strip()[:180] or "<no detail>"
                logger.warning(
                    "Finam GetAsset %s request failed: error_type=%s; detail=%s; request_symbol=%s",
                    normalized, type(exc).__name__, detail, symbol,
                )
                return None
            except (ValueError, TypeError) as exc:
                logger.warning(
                    "Finam GetAsset %s response processing failed: error_type=%s; detail=%s",
                    normalized, type(exc).__name__, str(exc)[:180],
                )
                return None
        return None

    async def get_asset_params(self, ticker: str, account_id: str | None = None) -> dict[str, Any] | None:
        """Fetch account-aware Finam trading parameters (notably trade_lot_size)."""
        if not self.jwt_token:
            return None
        normalized = str(ticker or "").strip().upper().split("@", 1)[0]
        if not normalized:
            return None
        symbol = f"{normalized}@MISX"
        account = str(account_id or self.account_id or "").strip()
        if not account or account == "UNKNOWN_ACCOUNT":
            logger.error(
                "Finam GetAssetParams %s skipped: no account was resolved from the authenticated session; "
                "new entries remain blocked.",
                normalized,
            )
            return None
        params = {"account_id": account}
        url = f"{self.base_url}/v1/assets/{url_quote(symbol, safe='@')}/params"
        request_jwt = self.jwt_token
        for attempt in range(2):
            try:
                async with httpx.AsyncClient(timeout=3.0) as client:
                    response = await client.get(url, headers={
                        "Authorization": f"Bearer {self.jwt_token}",
                        "Accept": "application/json",
                    }, params=params)
                    response.raise_for_status()
                    payload = response.json()
                return payload if isinstance(payload, dict) else None
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 401 and attempt == 0:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        continue
                logger.warning(
                    "Finam GetAssetParams %s failed: HTTP %s; response=%s",
                    normalized, exc.response.status_code,
                    self._safe_response_hint(exc.response),
                )
                return None
            except (httpx.RequestError, ValueError, TypeError) as exc:
                logger.warning(
                    "Finam GetAssetParams %s request failed: %s",
                    normalized, type(exc).__name__,
                )
                return None
        return None

    async def get_asset_schedule(self, ticker: str) -> dict[str, Any] | None:
        """Return the authenticated Finam schedule for one MOEX instrument.

        The API returns explicit session intervals (including exceptional sessions).
        Cache only for the current Moscow calendar date; a failed lookup is cached
        briefly to avoid retrying the endpoint for every candidate tick.
        """
        if not self.jwt_token:
            return None

        normalized_ticker = str(ticker or "").strip().upper().split("@", 1)[0]
        if not normalized_ticker:
            return None
        symbol = f"{normalized_ticker}@MISX"
        moscow_day = datetime.now(_MOSCOW_TZ).date().isoformat()
        cache_key = f"{symbol}|{moscow_day}"
        try:
            cache_ttl = float(os.getenv("FINAM_ASSET_SCHEDULE_CACHE_SEC", "300"))
        except (TypeError, ValueError, OverflowError):
            cache_ttl = 300.0
        if not math.isfinite(cache_ttl):
            cache_ttl = 300.0
        cache_ttl = min(1800.0, max(30.0, cache_ttl))

        now = time.monotonic()
        cached = self._asset_schedule_cache.get(cache_key)
        # Negative caching is longer than a few seconds so a provider outage
        # cannot fan out retries across the full 88-symbol universe.
        failure_cache_ttl = 60.0
        if cached is not None and now - cached[0] < (cache_ttl if cached[1] is not None else failure_cache_ttl):
            return cached[1]

        lock = self._asset_schedule_locks.setdefault(cache_key, asyncio.Lock())
        async with lock:
            now = time.monotonic()
            cached = self._asset_schedule_cache.get(cache_key)
            if cached is not None and now - cached[0] < (cache_ttl if cached[1] is not None else failure_cache_ttl):
                return cached[1]
            url = f"{self.base_url}/v1/assets/{url_quote(symbol, safe='@')}/schedule"
            request_jwt = self.jwt_token
            try:
                try:
                    payload = await self._request_asset_schedule(url, request_jwt)
                except httpx.HTTPStatusError as auth_exc:
                    if auth_exc.response.status_code != 401:
                        raise
                    # Finam access JWTs expire while a long-lived WebSocket may
                    # continue streaming. Renew the JWT and retry this REST call once.
                    logger.warning(
                        "Finam отклонил REST JWT для расписания %s (HTTP 401); "
                        "обновляем сессию и повторяем запрос один раз.",
                        normalized_ticker,
                    )
                    if not await self._refresh_auth_if_unchanged(request_jwt):
                        raise
                    payload = await self._request_asset_schedule(url, self.jwt_token)

                if not isinstance(payload, dict) or not isinstance(payload.get("sessions"), list):
                    self._asset_schedule_cache[cache_key] = (time.monotonic(), None)
                    logger.warning(
                        "Finam вернул неизвестный формат расписания для %s; новые входы будут заблокированы.",
                        normalized_ticker,
                    )
                    return None
                self._asset_schedule_cache[cache_key] = (time.monotonic(), payload)
                if len(self._asset_schedule_cache) > 256:
                    self._asset_schedule_cache = {
                        key: value for key, value in self._asset_schedule_cache.items()
                        if key.endswith(f"|{moscow_day}")
                    }
                    # Drop only previous-day locks. All current-day locks remain
                    # stable so concurrent requests cannot bypass per-symbol locking.
                    self._asset_schedule_locks = {
                        key: lock for key, lock in self._asset_schedule_locks.items()
                        if key.endswith(f"|{moscow_day}")
                    }
                logger.info(
                    "📅 Finam schedule загружено: %s, интервалов=%d, кэш=%.0fs.",
                    normalized_ticker, len(payload["sessions"]), cache_ttl,
                )
                return payload
            except httpx.HTTPStatusError as exc:
                # Log the provider status and a redacted response hint so 401/403,
                # 404, 429 and 5xx failures can be distinguished without exposing JWTs.
                response = exc.response
                try:
                    response_payload = response.json()
                    if isinstance(response_payload, (dict, list)):
                        response_hint = json.dumps(
                            self._redact_for_log(response_payload),
                            ensure_ascii=False,
                            separators=(",", ":"),
                        )
                    else:
                        response_hint = str(response_payload)
                except (ValueError, TypeError, json.JSONDecodeError):
                    response_hint = response.text or ""
                response_hint = re.sub(
                    r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+", r"\1<redacted>", response_hint
                )
                response_hint = re.sub(
                    r"(?i)(\"?(?:access[_-]?token|refresh[_-]?token|token|authorization|password|secret|api[_-]?key)\"?\s*[:=]\s*\"?)[^\"\s&,}]+",
                    r"\1<redacted>", response_hint,
                )
                response_hint = re.sub(r"\s+", " ", response_hint).strip()[:400]
                request_id = (
                    response.headers.get("x-request-id")
                    or response.headers.get("x-correlation-id")
                    or response.headers.get("request-id")
                    or "unavailable"
                )
                self._asset_schedule_cache[cache_key] = (time.monotonic(), None)
                logger.warning(
                    "Не удалось получить расписание Finam для %s: HTTP %s %s; "
                    "request_id=%s; content_type=%s; response=%s; новые входы заблокированы.",
                    normalized_ticker,
                    response.status_code,
                    response.reason_phrase,
                    request_id,
                    response.headers.get("content-type", "unknown"),
                    response_hint or "<empty>",
                )
                return None
            except httpx.RequestError as exc:
                self._asset_schedule_cache[cache_key] = (time.monotonic(), None)
                logger.warning(
                    "Сетевая ошибка при получении расписания Finam для %s (%s); новые входы заблокированы.",
                    normalized_ticker, type(exc).__name__,
                )
                return None
            except Exception as exc:
                self._asset_schedule_cache[cache_key] = (time.monotonic(), None)
                logger.warning(
                    "Неожиданная ошибка при получении расписания Finam для %s (%s); новые входы заблокированы.",
                    normalized_ticker, type(exc).__name__,
                )
                return None

    # ------------------------------------------------------------------
    # 2️⃣  START_MARKET_DATA_STREAM (Адаптирован под асинхронный NumPy-скринер)
    # ------------------------------------------------------------------
    async def place_order(self, ticker: str, lots: int, side: str, price: float, client_id: str):
        """Fail closed until order payload is validated against the account's current REST schema."""
        if self.is_demo is False:
            logger.critical("LIVE-ордер заблокирован: старые методы/поля заявки в проекте не соответствуют текущему REST API Finam. Нужна отдельная проверка схемы заявки и account_id.")
            return None
        logger.warning("Заявка не отправлена: безопасный адаптер не имитирует подтверждение брокера.")
        return None

    # ------------------------------------------------------------------
    # 5️⃣  GET_PORTFOLIO
    # ------------------------------------------------------------------
    async def get_portfolio(self, client_id: str):
        """Получение информации по портфелю аккаунта через оригинальный SDK"""
        try:
            portfolio_service = getattr(self.client, 'portfolio', None) or getattr(self.client, 'accounts', None)
            if portfolio_service and hasattr(portfolio_service, 'get_portfolio'):
                res_call = portfolio_service.get_portfolio(client_code=client_id)
                response = await res_call if asyncio.iscoroutine(res_call) else res_call
                if response:
                    return response
        except Exception as e:
            logger.debug(f"Резервный переход на HTTP-запрос портфеля из-за: {e}")
            
        try:
            url = f"{self.base_url}/v1/accounts/{client_id}"
            params = {}
            async with httpx.AsyncClient(timeout=10.0, http2=True) as client:
                response = await client.get(url, headers=self.headers, params=params)
                if response.status_code == 200:
                    return response.json()
        except Exception as http_err:
            logger.error(f"Ошибка получения нативного портфеля: {http_err}")
        return None

        # ------------------------------------------------------------------
    # 7️⃣  GET_SECURITIES (Скачивание спецификаций лотности Мосбиржи через gRPC/MOEX)
    # ------------------------------------------------------------------
    async def get_securities(self) -> dict | None:
        """
        Запрашивает список доступных инструментов Мосбиржи для извлечения лотности.
        Линия 1: Оригинальный gRPC-сервис InstrumentsService (активируется в пн на боевом).
        Линия 2: Прямой резервный запрос к ISS MOEX на случай выходных или сбоя gRPC.
        """
        # 1. Первая линия обороны: нативный gRPC-клиент SDK (для реального счета)
        try:
            if self.client:
                ins_service = getattr(self.client, 'instruments', None)
                if ins_service and hasattr(ins_service, 'get_securities'):
                    logger.info("🎯 [FINAM gRPC] Запрос списка инструментов доски TQBR через InstrumentsService...")
                    res_call = ins_service.get_securities(board="TQBR")
                    response = await res_call if asyncio.iscoroutine(res_call) else res_call
                    if response and getattr(response, "securities", None):
                        logger.info("✅ [FINAM gRPC] Спецификация инструментов получена от gRPC-шлюза.")
                        return response
        except Exception as grpc_err:
            logger.debug(f"gRPC-шлюз недоступен или отключен брокером: {grpc_err}")

        # 2. Вторая линия обороны: Бронебойный резервный запрос напрямую к инфо-системе Мосбиржи (ISS MOEX)
        # Отдает точные лоты по режиму TQBR 24/7 без авторизации, редиректов и 404 ошибок.
        try:
            moex_url = "https://moex.com"
            params = {"iss.meta": "off", "iss.only": "securities", "securities.columns": "SECID,LOTSIZE"}
            
            logger.info(f"📡 gRPC пуст (выходной режим). Пробиваем резервный шлюз ISS MOEX: {moex_url}...")
            
            async with httpx.AsyncClient(timeout=10.0, http2=True, follow_redirects=True) as http_client:
                response = await http_client.get(moex_url, params=params)
                
                if response.status_code == 200:
                    logger.info("✅ [ISS MOEX] Спецификация лотности акций успешно скачана из ядра Московской биржи.")
                    return response.json()
                else:
                    logger.error(f"❌ Шлюз ISS MOEX отклонил запрос. Статус: {response.status_code}")
                
        except Exception as http_err:
            logger.error(f"Критический сбой всех каналов загрузки инструментов (Finam/MOEX): {http_err}")
            
        return None


    # ------------------------------------------------------------------
    # 6️⃣  MARKET_CLOSE_ALL_POSITIONS (Адаптирован под параллельный вызов)
    # ------------------------------------------------------------------
    async def market_close_all_positions(self, client_id: str):
        """🚨 Полная нативная ликвидация портфеля встречными маркет-ордерами."""
        logger.warning(f"🚨 ИНИЦИИРОВАНА НА ТИВНАЯ ЭКСТРЕННАЯ ЛИКВИДАЦИЯ ПОРТФЕЛЯ {client_id}!")
        portfolio_data = await self.get_portfolio(client_id=client_id)
        if not portfolio_data:
            return

        positions = getattr(portfolio_data, 'positions', []) if not isinstance(portfolio_data, dict) else portfolio_data.get("positions", [])
        
        # Сбор пачки параллельных задач
        tasks = []
        for pos in positions:
            ticker = getattr(pos, 'security_code', '') if not isinstance(pos, dict) else pos.get("securityCode", "")
            balance = int(float(getattr(pos, 'balance', 0) if not isinstance(pos, dict) else pos.get("balance", 0)))
            if balance == 0 or not ticker:
                continue

            side = "SELL" if balance > 0 else "BUY"
            lots_to_close = abs(balance)
            
            tasks.append(self.place_order(ticker=ticker, lots=lots_to_close, side=side, price=0.0, client_id=client_id))
            
        if tasks:
            # 🚨 ИСПРАВЛЕНИЕ: Безопасный перехват результатов. Исключения в отдельных ордерах не роняют общий паник-режим
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for idx, res in enumerate(results):
                if isinstance(res, Exception):
                    logger.error(f"❌ Ошибка при отправке {idx}-го ликвидационного ордера: {res}")
            logger.warning(f"🏁 Все ордера нативной экстренной ликвидации ({len(tasks)} шт) обработаны шлюзом Финама.")
