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
from config import get_setting

logger = logging.getLogger("Piluitus.FinamGateway")
# Finam event timestamps occasionally step backwards by a few milliseconds
# across sequential WebSocket DATA frames. Material reversals remain rejected.
_ORDER_BOOK_EVENT_REORDER_TOLERANCE_SEC = 0.020
_MOSCOW_TZ = timezone(timedelta(hours=3), name="MSK")


from exchange.finam_stream_utils import (
    _coalesce_queued_market_event, _event_timestamp_to_monotonic,
    _should_resync_position_order_book, _websocket_close_code,
    _websocket_disconnect_log_level, _websocket_keepalive_settings,
)
from exchange.finam_order_book import FinamOrderBookMixin
from exchange.finam_asset_metadata import FinamAssetMetadataMixin

class FinamBrokerClient(FinamAssetMetadataMixin, FinamOrderBookMixin):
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
        # Prevent JWT rotation while a multi-resource account snapshot is in flight.
        self._session_lock = asyncio.Lock()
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
        # Cached account contexts are valid only for the JWT that discovered them.
        self._account_id_jwt: str = ""
        self._metadata_account_id_jwt: str = ""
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
        self._order_book_stream_invalidation_count = 0
        self._order_book_stream_invalidation_last: dict[str, Any] | None = None
        self._order_book_stream_resync_requested: set[str] = set()
        self._order_book_stream_resync_count = 0
        self._order_book_stream_resync_last: dict[str, Any] | None = None
        self._last_order_book_snapshot_wait_tickers: set[str] = set()
        self._crossed_bbo_resubscribe_at: dict[str, float] = {}
        # Diagnostic REST fallback backoff, isolated per instrument.
        self._order_book_http_backoff: dict[str, tuple[float, int]] = {}

    def _invalidate_account_identity_cache(self) -> None:
        """Drop all account identities and discovery details tied to an older JWT."""
        self.account_id = ""
        self.account_id_source = "unresolved"
        self.metadata_account_id = ""
        self.metadata_account_id_source = "unresolved"
        self.account_ids = []
        self.session_details = {}
        self.account_details = {}
        self._account_id_jwt = ""
        self._metadata_account_id_jwt = ""

    # ------------------------------------------------------------------
    # 1️⃣  CONNECT 
    # ------------------------------------------------------------------
    async def connect(self):
        """Refresh JWT atomically with respect to account snapshot reads."""
        async with self._session_lock:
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

            new_jwt = str(jwt)
            if new_jwt != self.jwt_token:
                self._invalidate_account_identity_cache()
            self.jwt_token = new_jwt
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
            discovery_jwt = self.jwt_token
            if not discovery_jwt:
                return None
            if (
                self.metadata_account_id
                and self._metadata_account_id_jwt == discovery_jwt
            ):
                return self.metadata_account_id
            if self.metadata_account_id:
                self.metadata_account_id = ""
                self.metadata_account_id_source = "unresolved"
                self._metadata_account_id_jwt = ""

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

            explicit_id = str(get_setting("FINAM_ACCOUNT_ID", "") or "").strip()
            legacy_id = str(get_setting("FINAM_CLIENT_ID", "") or "").strip()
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

            if self.jwt_token != discovery_jwt:
                self._invalidate_account_identity_cache()
                logger.warning(
                    "[FINAM METADATA CONTEXT] JWT changed during account discovery; "
                    "discarding the result from the previous session."
                )
                return None

            if not selected:
                logger.warning(
                    "[FINAM METADATA CONTEXT] read-only account context could not be resolved; "
                    "GetAsset refresh is skipped. PAPER pseudo-account and order routing are unchanged."
                )
                return None

            self.metadata_account_id = selected
            self.metadata_account_id_source = source
            self._metadata_account_id_jwt = discovery_jwt
            logger.info(
                "[FINAM METADATA CONTEXT] read-only context resolved; source=%s; "
                "authorized_accounts=%d; selected=%s; purpose=GetAsset metadata only; "
                "PAPER order routing remains internal.",
                source,
                len(account_ids),
                self._mask_account_id(selected),
            )
            return self.metadata_account_id

    async def get_account(
        self,
        account_id: str,
        *,
        session_token: str | None = None,
        allow_refresh: bool = True,
    ) -> dict[str, Any] | None:
        """Fetch account metadata; snapshot reads may pin the request to one JWT."""
        account = str(account_id or "").strip()
        request_jwt = str(session_token or self.jwt_token).strip()
        if not request_jwt or not account:
            return None
        session_pinned = session_token is not None
        if session_pinned and request_jwt != self.jwt_token:
            return None
        url = f"{self.base_url}/v1/accounts/{url_quote(account, safe='')}"
        attempts = 2 if allow_refresh and not session_pinned else 1
        for attempt in range(attempts):
            if session_pinned and self.jwt_token != request_jwt:
                return None
            try:
                async with httpx.AsyncClient(timeout=8.0) as client:
                    response = await client.get(
                        url,
                        headers={"Authorization": f"Bearer {request_jwt}", "Accept": "application/json"},
                    )
                    response.raise_for_status()
                    payload = response.json()
                return payload if isinstance(payload, dict) else None
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 401 and attempt == 0 and allow_refresh and not session_pinned:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        request_jwt = self.jwt_token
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
    def _account_response_identity(
        payload: dict[str, Any] | None,
        expected_account_id: str,
    ) -> tuple[bool, bool]:
        """Validate any account identifiers returned by a scoped account GET."""
        if not isinstance(payload, dict):
            return False, False
        records = [payload]
        nested = payload.get("account")
        if isinstance(nested, dict):
            records.append(nested)
        present = False
        expected = str(expected_account_id or "").strip()
        for record in records:
            for key in ("account_id", "id"):
                if key not in record or record[key] is None:
                    continue
                present = True
                raw = record[key]
                if isinstance(raw, bool) or not isinstance(raw, (str, int)):
                    return False, present
                returned = str(raw).strip()
                if not returned or returned != expected:
                    return False, present
        return bool(expected), present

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
        *,
        allow_single_account_selection: bool = True,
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

        if len(ids) == 1 and allow_single_account_selection:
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
            discovery_jwt = self.jwt_token
            if not discovery_jwt:
                return None
            if self.account_id and self._account_id_jwt == discovery_jwt:
                return self.account_id
            if self.account_id:
                self.account_id = ""
                self.account_id_source = "unresolved"
                self.account_ids = []
                self.session_details = {}
                self.account_details = {}
                self._account_id_jwt = ""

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

            explicit_id = str(get_setting("FINAM_ACCOUNT_ID", "") or "").strip()
            legacy_id = str(get_setting("FINAM_CLIENT_ID", "") or "").strip()
            account_details: dict[str, dict[str, Any]] = {}
            selected = ""
            source = ""

            if account_ids:
                self.account_ids = account_ids
                mismatched_identity_ids: set[str] = set()
                for candidate_id in account_ids:
                    account_payload = await self.get_account(candidate_id)
                    if not isinstance(account_payload, dict):
                        continue
                    identity_ok, _ = self._account_response_identity(
                        account_payload, candidate_id
                    )
                    if not identity_ok:
                        mismatched_identity_ids.add(candidate_id)
                        logger.error(
                            "[FINAM ACCOUNT DISCOVERY] account identity mismatch "
                            "for scoped GET; candidate excluded from selection."
                        )
                        continue
                    nested = account_payload.get("account")
                    if isinstance(nested, dict):
                        account_payload = nested
                    account_details[candidate_id] = account_payload

                verified_account_ids = [
                    value for value in account_ids if value not in mismatched_identity_ids
                ]
                selected, source = self._choose_account_id(
                    verified_account_ids, explicit_id, legacy_id, account_details, self.is_demo,
                    allow_single_account_selection=len(account_ids) == 1,
                )
                if not selected:
                    if mismatched_identity_ids:
                        reason = "ответ GET счёта содержит несовпадающий account_id"
                    elif explicit_id:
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
                    if self.jwt_token != discovery_jwt:
                        self._invalidate_account_identity_cache()
                        logger.warning(
                            "[FINAM ACCOUNT DISCOVERY] JWT changed during discovery; "
                            "discarding the result from the previous session."
                        )
                        return None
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
                    identity_ok, identity_present = self._account_response_identity(
                        account_payload, candidate_id
                    )
                    returned_id = identity_present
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
                            candidate_source, returned_id, mode_ok,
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
                    if self.jwt_token != discovery_jwt:
                        self._invalidate_account_identity_cache()
                    return None

            if self.jwt_token != discovery_jwt:
                self._invalidate_account_identity_cache()
                logger.warning(
                    "[FINAM ACCOUNT DISCOVERY] JWT changed during discovery; "
                    "discarding the result from the previous session."
                )
                return None

            self.account_ids = account_ids
            self.account_details = account_details
            self.account_id = selected
            self.account_id_source = source
            self._account_id_jwt = discovery_jwt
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

    async def get_orders(
        self,
        account_id: str,
        *,
        session_token: str | None = None,
        allow_refresh: bool = True,
    ) -> dict[str, Any] | None:
        """Read active orders; snapshot reads may pin the request to one JWT."""
        account = str(account_id or "").strip()
        request_jwt = str(session_token or self.jwt_token).strip()
        if not request_jwt or not account:
            return None
        session_pinned = session_token is not None
        if session_pinned and request_jwt != self.jwt_token:
            return None
        url = f"{self.base_url}/v1/accounts/{url_quote(account, safe='')}/orders"
        attempts = 2 if allow_refresh and not session_pinned else 1
        for attempt in range(attempts):
            if session_pinned and self.jwt_token != request_jwt:
                return None
            try:
                async with httpx.AsyncClient(timeout=8.0) as client:
                    response = await client.get(
                        url,
                        headers={
                            "Authorization": f"Bearer {request_jwt}",
                            "Accept": "application/json",
                        },
                    )
                    response.raise_for_status()
                    payload = response.json()
                if not isinstance(payload, dict) or not isinstance(payload.get("orders"), list):
                    logger.warning(
                        "Finam active orders response has an unexpected schema for %s.",
                        self._mask_account_id(account),
                    )
                    return None
                return payload
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 401 and attempt == 0 and allow_refresh and not session_pinned:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        request_jwt = self.jwt_token
                        continue
                logger.warning(
                    "Finam active orders unavailable for %s: HTTP %s; response=%s",
                    self._mask_account_id(account),
                    exc.response.status_code,
                    self._safe_response_hint(exc.response),
                )
                return None
            except (httpx.RequestError, ValueError, TypeError) as exc:
                logger.warning(
                    "Finam active orders request failed for %s: %s",
                    self._mask_account_id(account),
                    type(exc).__name__,
                )
                return None
        return None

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
