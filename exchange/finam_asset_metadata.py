"""Finam REST instrument metadata, historical bars and trading schedules."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import quote as url_quote
from typing import Any

import httpx
from config import get_setting

logger = logging.getLogger("Piluitus.FinamGateway")
_MOSCOW_TZ = timezone(timedelta(hours=3), name="MSK")

# Default scope is Finam-listed futures. The active allowlist is configured in
# FUTURES_PAPER.allowed_mics; the Futures runtime consumes Finam metadata and feeds only.
_DEFAULT_FUTURES_MIC_CODES = frozenset({"RTSX"})
_RETRYABLE_PROVIDER_HTTP_STATUSES = frozenset({500, 502, 503, 504})
_TRANSIENT_RETRY_DELAY_SEC = 0.5
_METADATA_REQUEST_INTERVAL_SEC = 0.35


def _prioritize_futures_candidates(
    candidates: list[tuple[str, dict[str, Any]]],
    priority_symbols: Any,
) -> tuple[list[tuple[str, dict[str, Any]]], list[str], list[str]]:
    """Move explicitly selected exact symbols to the front without reordering peers."""
    if isinstance(priority_symbols, str):
        raw_symbols = [priority_symbols]
    elif isinstance(priority_symbols, (list, tuple, set, frozenset)):
        raw_symbols = list(priority_symbols)
    else:
        raw_symbols = []

    priority = {
        str(value or "").strip().upper()
        for value in raw_symbols
        if str(value or "").strip().count("@") == 1
        and not any(character.isspace() for character in str(value or ""))
    }
    present = {symbol.strip().upper() for symbol, _ in candidates}
    ordered = [
        item for _, item in sorted(
            enumerate(candidates),
            key=lambda row: (
                0 if row[1][0].strip().upper() in priority else 1,
                row[0],
            ),
        )
    ]
    matched = sorted(priority & present)
    missing = sorted(priority - present)
    return ordered, matched, missing


def _retry_after_seconds(response: httpx.Response, fallback: float = 1.0) -> float:
    """Honor Finam Retry-After while bounding the wait to a safe interval."""
    try:
        delay = float(response.headers.get("Retry-After", fallback))
    except (TypeError, ValueError, OverflowError):
        delay = fallback
    if not math.isfinite(delay):
        delay = fallback
    return min(30.0, max(0.25, delay))


async def _finam_get_with_retry(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: dict[str, str],
    params: dict[str, str] | None = None,
) -> httpx.Response:
    """Retry one transient Finam GET failure; never retry auth/client errors."""
    for attempt in range(2):
        try:
            kwargs: dict[str, Any] = {"headers": headers}
            if params is not None:
                kwargs["params"] = params
            response = await client.get(url, **kwargs)
            response.raise_for_status()
            return response
        except httpx.HTTPStatusError as exc:
            if attempt == 0 and exc.response.status_code in _RETRYABLE_PROVIDER_HTTP_STATUSES:
                logger.warning(
                    "Finam REST temporary HTTP %s for %s; retrying once.",
                    exc.response.status_code, url.split("?", 1)[0].rsplit("/", 1)[-1],
                )
                await asyncio.sleep(_TRANSIENT_RETRY_DELAY_SEC)
                continue
            raise
        except httpx.RequestError as exc:
            if attempt == 0:
                detail = " ".join(str(exc).split())[:180] or "<no detail>"
                logger.warning(
                    "Finam REST temporary %s for %s; detail=%s; retrying once.",
                    type(exc).__name__, url.split("?", 1)[0].rsplit("/", 1)[-1], detail,
                )
                await asyncio.sleep(_TRANSIENT_RETRY_DELAY_SEC)
                continue
            raise
    raise RuntimeError("FINAM_REST_RETRY_EXHAUSTED")


class FinamAssetMetadataMixin:
    async def _wait_for_metadata_request_slot(self) -> None:
        """Serialize metadata calls and enforce a conservative per-client rate."""
        lock = getattr(self, "_finam_metadata_rate_lock", None)
        if lock is None:
            lock = asyncio.Lock()
            self._finam_metadata_rate_lock = lock
        async with lock:
            loop = asyncio.get_running_loop()
            next_at = float(getattr(self, "_finam_metadata_next_request_at", 0.0) or 0.0)
            delay = max(0.0, next_at - loop.time())
            if delay:
                await asyncio.sleep(delay)
            self._finam_metadata_next_request_at = loop.time() + _METADATA_REQUEST_INTERVAL_SEC

    async def _request_asset_schedule(
        self, url: str, jwt_token: str
    ) -> dict[str, Any]:
        """Fetch one schedule using the supplied JWT."""
        async with httpx.AsyncClient(timeout=5.0) as client:
            await self._wait_for_metadata_request_slot()
            response = await _finam_get_with_retry(
                client, url,
                headers={
                    "Authorization": f"Bearer {jwt_token}",
                    "Accept": "application/json",
                },
            )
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
                    await self._wait_for_metadata_request_slot()
                    response = await client.get(
                        url,
                        headers={"Authorization": f"Bearer {request_jwt}", "Accept": "application/json"},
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
                    await self._wait_for_metadata_request_slot()
                    response = await client.get(url, headers={
                        "Authorization": f"Bearer {request_jwt}", "Accept": "application/json",
                    })
                    response.raise_for_status()
                    payload = response.json()
                if isinstance(payload, dict):
                    assets = payload.get("assets", [])
                    return [item for item in assets if isinstance(item, dict)] if isinstance(assets, list) else []
                return []
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 429 and attempt == 0:
                    delay = _retry_after_seconds(exc.response)
                    logger.warning(
                        "Finam asset directory rate limited: HTTP 429; retry_after=%.2fs.",
                        delay,
                    )
                    await asyncio.sleep(delay)
                    continue
                if exc.response.status_code == 401 and attempt == 0:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        request_jwt = self.jwt_token
                        continue
                logger.warning(
                    "Finam account asset directory unavailable: HTTP %s; "
                    "futures discovery will try the paginated active asset directory.",
                    exc.response.status_code,
                )
                return []
            except (httpx.RequestError, ValueError, TypeError) as exc:
                logger.warning("Finam asset directory unavailable (%s); static metadata fallback remains active.", type(exc).__name__)
                return []
        return []


    async def get_all_assets(
        self, *, only_active: bool = True, max_pages: int = 50
    ) -> list[dict[str, Any]]:
        """Fetch Finam's paginated full asset directory.

        The directory can include active instruments that are not returned by
        /v1/assets for the current trading permissions. This is discovery only:
        account-specific GetAssetParams remains the tradability authority.
        """
        if not self.jwt_token:
            self._finam_all_assets_diagnostics = {
                "pages_scanned": 0, "asset_count": 0,
                "page_limit": 0, "pagination_truncated": False,
                "complete": False, "stop_reason": "AUTHENTICATION_MISSING",
                "next_cursor_pending": False,
            }
            return []
        try:
            page_limit = int(max_pages)
        except (TypeError, ValueError, OverflowError):
            page_limit = 25
        page_limit = min(50, max(1, page_limit))
        url = f"{self.base_url}/v1/assets/all"
        request_jwt = self.jwt_token
        cursor = ""
        seen_cursors: set[str] = set()
        seen_symbols: set[str] = set()
        assets: list[dict[str, Any]] = []
        scan_started_monotonic = time.monotonic()
        scan_started_at = datetime.now(timezone.utc).isoformat()
        scan_diagnostics: dict[str, Any] = {
            "status": "RUNNING",
            "started_at": scan_started_at,
            "updated_at": scan_started_at,
            "finished_at": None,
            "elapsed_seconds": 0.0,
            "current_page": 0,
            "pages_scanned": 0,
            "asset_count": 0,
            "last_page_asset_count": 0,
            "page_limit": page_limit,
            "pagination_truncated": False,
            "complete": False,
            "stop_reason": "NOT_STARTED",
            "next_cursor_pending": False,
            "error_kind": None,
        }
        self._finam_all_assets_diagnostics = scan_diagnostics
        active_discovery = getattr(self, "_futures_contract_discovery_diagnostics", None)
        if isinstance(active_discovery, dict):
            # Publish the live diagnostics object so the status API can report each page.
            active_discovery["catalog_pagination"] = scan_diagnostics
        logger.info(
            "Finam AllAssets scan started: only_active=%s page_limit=%d.",
            bool(only_active), page_limit,
        )

        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=3.0)) as client:
                for page_number in range(page_limit):
                    scan_diagnostics.update(
                        current_page=page_number + 1,
                        updated_at=datetime.now(timezone.utc).isoformat(),
                        elapsed_seconds=round(time.monotonic() - scan_started_monotonic, 3),
                    )
                    # A pagination cursor belongs to the scan that produced it. Never
                    # continue a catalog with a rotated JWT, even if the new session
                    # can access the same endpoint.
                    if self.jwt_token != request_jwt:
                        scan_diagnostics.update(
                            stop_reason="SESSION_CHANGED",
                            error_kind="JWT_ROTATED_DURING_PAGINATION",
                            next_cursor_pending=bool(cursor),
                        )
                        break
                    params: dict[str, str] = {}
                    if only_active:
                        params["only_active"] = "true"
                    if cursor:
                        params["cursor"] = cursor
                    try:
                        request_attempt = 0
                        while True:
                            await self._wait_for_metadata_request_slot()
                            response = await client.get(
                                url,
                                headers={
                                    "Authorization": f"Bearer {request_jwt}",
                                    "Accept": "application/json",
                                },
                                params=params,
                            )
                            try:
                                response.raise_for_status()
                            except httpx.HTTPStatusError as exc:
                                if exc.response.status_code == 429 and request_attempt == 0:
                                    delay = _retry_after_seconds(exc.response)
                                    logger.warning(
                                        "Finam AllAssets page %d rate limited: HTTP 429; retry_after=%.2fs.",
                                        page_number + 1, delay,
                                    )
                                    request_attempt += 1
                                    await asyncio.sleep(delay)
                                    continue
                                raise
                            break
                        payload = response.json()
                        if self.jwt_token != request_jwt:
                            scan_diagnostics.update(
                                stop_reason="SESSION_CHANGED",
                                error_kind="JWT_ROTATED_DURING_PAGINATION",
                                next_cursor_pending=bool(cursor),
                            )
                            break
                        if not isinstance(payload, dict):
                            scan_diagnostics.update(
                                stop_reason="INVALID_RESPONSE",
                                error_kind="NON_OBJECT_PAYLOAD",
                            )
                            logger.warning("Finam AllAssets returned a non-object response.")
                            break
                        rows = payload.get("assets", [])
                        scan_diagnostics["pages_scanned"] += 1
                        if not isinstance(rows, list):
                            scan_diagnostics.update(
                                stop_reason="INVALID_RESPONSE",
                                error_kind="INVALID_ASSETS_COLLECTION",
                            )
                            logger.warning("Finam AllAssets returned an invalid assets collection.")
                            break
                        for item in rows:
                            if not isinstance(item, dict):
                                continue
                            ticker = str(item.get("ticker") or "").strip().upper()
                            mic = str(item.get("mic") or "").strip().upper()
                            symbol = str(item.get("symbol") or "").strip().upper()
                            if not symbol and ticker and mic:
                                symbol = f"{ticker}@{mic}"
                            identity = symbol or str(item.get("id") or "").strip()
                            if identity and identity not in seen_symbols:
                                seen_symbols.add(identity)
                                assets.append(dict(item))
                        scan_diagnostics.update(
                            status="RUNNING",
                            asset_count=len(assets),
                            last_page_asset_count=len(rows),
                            updated_at=datetime.now(timezone.utc).isoformat(),
                            elapsed_seconds=round(time.monotonic() - scan_started_monotonic, 3),
                        )
                        if (
                            scan_diagnostics["pages_scanned"] == 1
                            or scan_diagnostics["pages_scanned"] % 10 == 0
                        ):
                            logger.info(
                                "Finam AllAssets scan progress: pages=%d/%d assets=%d.",
                                scan_diagnostics["pages_scanned"], page_limit, len(assets),
                            )
                        next_cursor = str(payload.get("next_cursor") or "").strip()
                        if not next_cursor or next_cursor == "0":
                            scan_diagnostics.update(
                                complete=True, stop_reason="END_OF_CATALOG",
                                next_cursor_pending=False,
                            )
                            break
                        scan_diagnostics["next_cursor_pending"] = True
                        if next_cursor == cursor or next_cursor in seen_cursors:
                            scan_diagnostics.update(
                                stop_reason="REPEATED_CURSOR",
                                error_kind="PAGINATION_CURSOR_LOOP",
                            )
                            logger.warning(
                                "Finam AllAssets pagination stopped: repeated cursor detected."
                            )
                            break
                        seen_cursors.add(next_cursor)
                        cursor = next_cursor
                    except httpx.HTTPStatusError as exc:
                        if self.jwt_token != request_jwt:
                            scan_diagnostics.update(
                                stop_reason="SESSION_CHANGED",
                                error_kind="JWT_ROTATED_DURING_PAGINATION",
                                next_cursor_pending=bool(cursor),
                            )
                            break
                        if exc.response.status_code == 401 and page_number == 0:
                            if await self._refresh_auth_if_unchanged(request_jwt):
                                request_jwt = self.jwt_token
                                continue
                        scan_diagnostics.update(
                            stop_reason="HTTP_ERROR",
                            error_kind=f"HTTP_{exc.response.status_code}",
                        )
                        logger.warning(
                            "Finam AllAssets unavailable: HTTP %s; available asset catalog remains the fallback.",
                            exc.response.status_code,
                        )
                        break
                    except (httpx.RequestError, ValueError, TypeError) as exc:
                        scan_diagnostics.update(
                            stop_reason="REQUEST_ERROR",
                            error_kind=type(exc).__name__,
                        )
                        logger.warning(
                            "Finam AllAssets request failed (%s); available asset catalog remains the fallback.",
                            type(exc).__name__,
                        )
                        break
                else:
                    scan_diagnostics.update(
                        pagination_truncated=True,
                        stop_reason="PAGE_LIMIT_REACHED",
                        next_cursor_pending=True,
                    )
                    scan_diagnostics["asset_count"] = len(assets)
                    logger.info(
                        "Finam AllAssets scan stopped at configured page limit=%d; "
                        "assets=%d; additional pages may remain.",
                        page_limit,
                        len(assets),
                    )
        
        except (httpx.RequestError, ValueError, TypeError) as exc:
            scan_diagnostics.update(
                stop_reason="REQUEST_ERROR",
                error_kind=type(exc).__name__,
            )
            logger.warning(
                "Finam AllAssets client lifecycle failed (%s).",
                type(exc).__name__,
            )
        if not scan_diagnostics["complete"] and scan_diagnostics["stop_reason"] == "NOT_STARTED":
            scan_diagnostics["stop_reason"] = "SCAN_INCOMPLETE"
        scan_diagnostics.update(
            status="COMPLETE" if scan_diagnostics["complete"] else "INCOMPLETE",
            pagination_truncated=not scan_diagnostics["complete"],
            asset_count=len(assets),
            current_page=0,
            finished_at=datetime.now(timezone.utc).isoformat(),
            updated_at=datetime.now(timezone.utc).isoformat(),
            elapsed_seconds=round(time.monotonic() - scan_started_monotonic, 3),
        )

        logger.info(
            "Finam AllAssets scan finished: status=%s assets=%d pages=%d/%d "
            "truncated=%s stop_reason=%s next_cursor_pending=%s.",
            "COMPLETE" if scan_diagnostics["complete"] else "INCOMPLETE",
            len(assets),
            scan_diagnostics["pages_scanned"],
            page_limit,
            scan_diagnostics["pagination_truncated"],
            scan_diagnostics["stop_reason"],
            scan_diagnostics["next_cursor_pending"],
        )
        return assets

    async def get_asset(self, ticker: str, account_id: str | None = None) -> dict[str, Any] | None:
        """Fetch detailed instrument metadata (decimals, min_step, exchange lot_size)."""
        if not self.jwt_token:
            logger.warning(
                "Finam GetAsset %s skipped: JWT is empty; public exchange lot metadata unavailable.",
                str(ticker or "").strip().upper()[:32] or "<empty>",
            )
            return None
        raw_symbol = str(ticker or "").strip().upper()
        if not raw_symbol:
            return None
        symbol = raw_symbol if "@" in raw_symbol else f"{raw_symbol}@MISX"
        normalized = symbol.split("@", 1)[0]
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
                    await self._wait_for_metadata_request_slot()
                    response = await client.get(
                        url,
                        headers={
                            "Authorization": f"Bearer {request_jwt}",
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
                if status == 429 and attempt == 0:
                    delay = _retry_after_seconds(exc.response)
                    logger.warning(
                        "Finam GetAsset %s rate limited: HTTP 429; retry_after=%.2fs.",
                        normalized, delay,
                    )
                    await asyncio.sleep(delay)
                    continue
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
        raw_symbol = str(ticker or "").strip().upper()
        if not raw_symbol:
            return None
        symbol = raw_symbol if "@" in raw_symbol else f"{raw_symbol}@MISX"
        normalized = symbol.split("@", 1)[0]
        account = str(account_id or self.metadata_account_id or self.account_id or "").strip()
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
                async with httpx.AsyncClient(timeout=httpx.Timeout(8.0, connect=3.0)) as client:
                    await self._wait_for_metadata_request_slot()
                    response = await client.get(url, headers={
                        "Authorization": f"Bearer {request_jwt}",
                        "Accept": "application/json",
                    }, params=params)
                    response.raise_for_status()
                    payload = response.json()
                return payload if isinstance(payload, dict) else None
            except httpx.HTTPStatusError as exc:
                if exc.response.status_code == 429 and attempt == 0:
                    delay = _retry_after_seconds(exc.response)
                    logger.warning(
                        "Finam GetAssetParams %s rate limited: HTTP 429; retry_after=%.2fs.",
                        normalized, delay,
                    )
                    await asyncio.sleep(delay)
                    continue
                if exc.response.status_code == 401 and attempt == 0:
                    if await self._refresh_auth_if_unchanged(request_jwt):
                        request_jwt = self.jwt_token
                        continue
                response_hint = self._safe_response_hint(exc.response)
                if "quote delayed" in response_hint.lower():
                    logger.info(
                        "Finam GetAssetParams %s unavailable: provider reports delayed quote; "
                        "contract remains excluded until parameters are available.",
                        normalized,
                    )
                else:
                    logger.warning(
                        "Finam GetAssetParams %s failed: HTTP %s; response=%s",
                        normalized, exc.response.status_code, response_hint,
                    )
                return None
            except httpx.TimeoutException as exc:
                logger.info(
                    "Finam GetAssetParams %s timed out (%s); contract remains excluded.",
                    normalized, type(exc).__name__,
                )
                return None
            except (httpx.RequestError, ValueError, TypeError) as exc:
                logger.warning(
                    "Finam GetAssetParams %s request failed: %s",
                    normalized, type(exc).__name__,
                )
                return None
        return None

    async def get_futures_contract_specs(self) -> list[Any]:
        """Discover Finam futures and enrich them with account-specific params.

        First use the account-available asset directory. If it contains no
        futures, consult the full active directory (/v1/assets/all). Discovery
        never implies tradability; Finam GetAsset and GetAssetParams must provide
        the required trading, price, margin and expiry metadata before PAPER readiness.
        """
        from collections import Counter
        from futures.finam_adapter import parse_finam_futures_contract

        diagnostics: dict[str, Any] = {
            "status": "STARTED",
            "authenticated": bool(self.jwt_token),
            "metadata_account_resolved": False,
            "catalog_source": None,
            "catalog_asset_count": 0,
            "future_candidate_count": 0,
            "normalized_count": 0,
            "type_counts": {},
            "candidate_symbols": [],
            "target_mics": [],
            "priority_metadata": {"status": "NOT_CONFIGURED", "priority_symbols": [], "matched_symbols": [], "missing_symbols": [], "completed_symbols": [], "results": {}},
            "excluded_future_count": 0,
            "excluded_future_mics": {},
            "catalog_pagination": {},
            "skipped": [],
            "reasons": [],
        }
        self._futures_contract_discovery_diagnostics = diagnostics
        try:
            from config import get_futures_paper_config
            paper_config = get_futures_paper_config()
            raw_mics = paper_config.get("allowed_mics", sorted(_DEFAULT_FUTURES_MIC_CODES))
            if not isinstance(raw_mics, (list, tuple)):
                raise ValueError("FUTURES_PAPER.allowed_mics must be a list")
            target_mics = frozenset(
                str(value).strip().upper()
                for value in raw_mics
                if str(value).strip()
            )
            if not target_mics:
                raise ValueError("FUTURES_PAPER.allowed_mics cannot be empty")
        except (TypeError, ValueError, RuntimeError) as exc:
            diagnostics.update(
                status="INVALID_CONFIGURATION",
                reasons=["FUTURES_ALLOWED_MICS_INVALID"],
                configuration_error=str(exc),
            )
            logger.error("[FUTURES METADATA] allowed_mics configuration is invalid.")
            return []
        diagnostics["target_mics"] = sorted(target_mics)

        if not self.jwt_token:
            diagnostics.update(status="BLOCKED", reasons=["FINAM_SESSION_NOT_AUTHENTICATED"])
            logger.warning("Finam futures discovery skipped: JWT is unavailable.")
            return []

        account_id = str(
            getattr(self, "metadata_account_id", "")
            or getattr(self, "account_id", "")
            or ""
        ).strip()
        if not account_id or account_id == "UNKNOWN_ACCOUNT":
            discover = getattr(self, "discover_metadata_account_id", None)
            if callable(discover):
                account_id = str(await discover() or "").strip()
        if not account_id or account_id == "UNKNOWN_ACCOUNT":
            diagnostics.update(
                status="BLOCKED",
                reasons=["FINAM_METADATA_ACCOUNT_CONTEXT_NOT_RESOLVED"],
            )
            logger.error(
                "Finam futures discovery blocked: no session-authorized metadata account."
            )
            return []
        diagnostics["metadata_account_resolved"] = True

        logger.info(
            "[FUTURES DISCOVERY] loading the account-available Finam asset directory."
        )
        tradable_catalog = await self.get_assets()
        def _future_rows(
            rows: list[dict[str, Any]],
        ) -> tuple[list[tuple[str, dict[str, Any]]], dict[str, int], int]:
            selected: list[tuple[str, dict[str, Any]]] = []
            seen_symbols: set[str] = set()
            excluded_by_mic: dict[str, int] = {}
            total_future_rows = 0
            for item in rows:
                kind = str(item.get("type") or "").strip().upper()
                if "FUTURE" not in kind:
                    continue
                total_future_rows += 1
                ticker = str(item.get("ticker") or "").strip().upper()
                mic = str(item.get("mic") or "").strip().upper()
                raw_symbol = str(item.get("symbol") or "").strip().upper()
                symbol_mic = raw_symbol.rsplit("@", 1)[1] if "@" in raw_symbol else ""
                resolved_mic = mic or symbol_mic
                full_symbol = raw_symbol if "@" in raw_symbol else (
                    f"{ticker}@{resolved_mic}" if ticker and resolved_mic else ""
                )
                if resolved_mic not in target_mics:
                    label = resolved_mic or "<MISSING>"
                    excluded_by_mic[label] = excluded_by_mic.get(label, 0) + 1
                    continue
                if full_symbol and full_symbol not in seen_symbols:
                    seen_symbols.add(full_symbol)
                    selected.append((full_symbol, item))
            return selected, excluded_by_mic, total_future_rows

        catalog = [dict(item) for item in tradable_catalog if isinstance(item, dict)]
        futures, excluded_mics, total_future_rows = _future_rows(catalog)
        catalog_source = "ASSETS"
        if not futures:
            logger.warning(
                "[FUTURES DISCOVERY] account asset directory contained no eligible futures; "
                "falling back to paginated active Finam catalog."
            )
            all_catalog = await self.get_all_assets(only_active=True, max_pages=50)
            diagnostics["catalog_pagination"] = dict(
                getattr(self, "_finam_all_assets_diagnostics", {})
            )
            if all_catalog:
                # The full directory is the discovery source; retain the
                # account-available entries where both endpoints describe one symbol.
                merged: dict[str, dict[str, Any]] = {}
                for item in all_catalog:
                    ticker = str(item.get("ticker") or "").strip().upper()
                    mic = str(item.get("mic") or "").strip().upper()
                    symbol = str(item.get("symbol") or "").strip().upper()
                    key = symbol or (f"{ticker}@{mic}" if ticker and mic else str(item.get("id") or ""))
                    if key:
                        merged[key] = dict(item)
                for item in catalog:
                    ticker = str(item.get("ticker") or "").strip().upper()
                    mic = str(item.get("mic") or "").strip().upper()
                    symbol = str(item.get("symbol") or "").strip().upper()
                    key = symbol or (f"{ticker}@{mic}" if ticker and mic else str(item.get("id") or ""))
                    if key:
                        merged[key] = {**merged.get(key, {}), **item}
                catalog = list(merged.values())
                futures, excluded_mics, total_future_rows = _future_rows(catalog)
                catalog_source = "ASSETS_ALL_ACTIVE_FALLBACK"
            else:
                catalog_source = "ASSETS_EMPTY_OR_NO_FUTURES"

        diagnostics["catalog_source"] = catalog_source
        diagnostics["catalog_asset_count"] = len(catalog)
        diagnostics["type_counts"] = dict(Counter(
            str(item.get("type") or "<missing>").strip().upper()
            for item in catalog
        ))
        diagnostics["future_catalog_count"] = total_future_rows
        diagnostics["future_candidate_count"] = len(futures)
        diagnostics["excluded_future_count"] = sum(excluded_mics.values())
        diagnostics["excluded_future_mics"] = dict(sorted(excluded_mics.items()))

        priority_raw = getattr(self, "_futures_priority_symbols", ())
        futures, priority_matches, priority_missing = _prioritize_futures_candidates(
            futures, priority_raw
        )
        configured_priority = (
            [str(value).strip().upper() for value in priority_raw]
            if isinstance(priority_raw, (list, tuple, set, frozenset))
            else [str(priority_raw).strip().upper()] if isinstance(priority_raw, str) else []
        )
        priority_set = set(priority_matches)
        diagnostics["priority_metadata"] = {
            "status": (
                "PENDING" if priority_matches
                else "MISSING_FROM_CATALOG" if configured_priority
                else "NOT_CONFIGURED"
            ),
            "priority_symbols": sorted({
                value for value in configured_priority
                if value.count("@") == 1 and not any(ch.isspace() for ch in value)
            }),
            "matched_symbols": priority_matches,
            "missing_symbols": priority_missing,
            "priority_candidate_count": len(priority_matches),
            "completed_count": 0,
            "completed_symbols": [],
            "normalized_symbols": [],
            "results": {},
            "completed_at": None,
        }
        if priority_matches:
            logger.info(
                "[FUTURES DISCOVERY] priority metadata candidates=%d symbols=%s; "
                "these contracts are queued ahead of the remaining catalog.",
                len(priority_matches), ",".join(priority_matches),
            )
        diagnostics["candidate_symbols"] = [
            {
                "symbol": symbol,
                "name": str(item.get("name") or "")[:120],
                "type": str(item.get("type") or ""),
                "mic": str(item.get("mic") or ""),
            }
            for symbol, item in futures[:100]
        ]
        if not futures:
            pagination = diagnostics.get("catalog_pagination", {})
            incomplete = bool(
                pagination.get("pagination_truncated")
                or pagination.get("complete") is False
            )
            diagnostics.update(
                status="PARTIAL_CATALOG" if incomplete else "EMPTY_CATALOG",
                catalog_complete=not incomplete,
                reasons=(
                    ["FINAM_ASSET_CATALOG_INCOMPLETE"]
                    if incomplete else ["NO_FUTURES_IN_FINAM_ACTIVE_ASSET_CATALOG"]
                ),
            )
            logger.warning(
                "Finam futures discovery found no futures: catalog=%d source=%s types=%s.",
                len(catalog), catalog_source, diagnostics["type_counts"],
            )
            return []

        semaphore = asyncio.Semaphore(4)
        async def enrich(symbol: str, catalog_item: dict[str, Any]):
            async with semaphore:
                asset, params = await asyncio.gather(
                    self.get_asset(symbol, account_id=account_id),
                    self.get_asset_params(symbol, account_id=account_id),
                )
            if not isinstance(asset, dict):
                return None, "GET_ASSET_UNAVAILABLE"
            if not isinstance(params, dict):
                return None, "GET_ASSET_PARAMS_UNAVAILABLE"
            merged = dict(catalog_item)
            merged.update(asset)
            spec = parse_finam_futures_contract(merged, params)
            if spec is None:
                return None, "FINAM_METADATA_NORMALIZATION_FAILED"

            return spec, None



        total_candidates = len(futures)
        processed_candidates = 0
        enrichment_started_monotonic = time.monotonic()
        enrichment_started_at = datetime.now(timezone.utc).isoformat()
        active_symbols: set[str] = set()
        priority_completed_symbols: set[str] = set()
        priority_results: dict[str, str] = {}
        recent_completions: list[dict[str, str]] = []
        enrichment_exceptions = 0
        progress_lock = asyncio.Lock()
        diagnostics["status"] = "ENRICHING_METADATA"
        diagnostics["metadata_enrichment"] = {
            "status": "RUNNING" if total_candidates else "COMPLETE",
            "started_at": enrichment_started_at,
            "updated_at": enrichment_started_at,
            "finished_at": None,
            "elapsed_seconds": 0.0,
            "rate_per_sec": 0.0,
            "eta_seconds": 0.0 if total_candidates == 0 else None,
            "concurrency": 4,
            "total_candidates": total_candidates,
            "processed_candidates": 0,
            "remaining_candidates": total_candidates,
            "in_flight": 0,
            "in_flight_symbols": [],
            "last_started_symbol": None,
            "last_completed_symbol": None,
            "last_completed_result": None,
            "recent_completions": [],
            "exception_count": 0,
            "progress_pct": 0,
        }
        logger.info(
            "[FUTURES DISCOVERY] metadata enrichment started candidates=%d concurrency=4.",
            total_candidates,
        )

        async def enrich_with_progress(symbol: str, item: dict[str, Any]):
            nonlocal processed_candidates, enrichment_exceptions
            completion_result = "ERROR"
            async with progress_lock:
                active_symbols.add(symbol)
                state = diagnostics["metadata_enrichment"]
                state.update(
                    in_flight=len(active_symbols),
                    in_flight_symbols=sorted(active_symbols)[:8],
                    last_started_symbol=symbol,
                    updated_at=datetime.now(timezone.utc).isoformat(),
                )
            try:
                outcome = await enrich(symbol, item)
                completion_result = "NORMALIZED" if outcome[0] is not None else "SKIPPED"
                return outcome
            except Exception:
                enrichment_exceptions += 1
                raise
            finally:
                async with progress_lock:
                    active_symbols.discard(symbol)
                    processed_candidates += 1
                    elapsed = max(0.001, time.monotonic() - enrichment_started_monotonic)
                    progress_pct = int(processed_candidates * 100 / max(1, total_candidates))
                    if symbol in priority_set:
                        priority_completed_symbols.add(symbol)
                        priority_results[symbol] = completion_result
                        priority_state = diagnostics["priority_metadata"]
                        priority_state.update(
                            status=(
                                "COMPLETE"
                                if len(priority_completed_symbols) == len(priority_matches)
                                else "ENRICHING"
                            ),
                            completed_count=len(priority_completed_symbols),
                            completed_symbols=sorted(priority_completed_symbols),
                            normalized_symbols=sorted(
                                key for key, value in priority_results.items()
                                if value == "NORMALIZED"
                            ),
                            results=dict(priority_results),
                            completed_at=(
                                datetime.now(timezone.utc).isoformat()
                                if len(priority_completed_symbols) == len(priority_matches)
                                else None
                            ),
                        )
                    recent_completions.append({
                        "symbol": symbol, "result": completion_result,
                    })
                    del recent_completions[:-8]
                    state = diagnostics["metadata_enrichment"]
                    state.update(
                        processed_candidates=processed_candidates,
                        remaining_candidates=total_candidates - processed_candidates,
                        progress_pct=progress_pct,
                        in_flight=len(active_symbols),
                        in_flight_symbols=sorted(active_symbols)[:8],
                        last_completed_symbol=symbol,
                        last_completed_result=completion_result,
                        recent_completions=list(recent_completions),
                        exception_count=enrichment_exceptions,
                        elapsed_seconds=round(elapsed, 3),
                        rate_per_sec=round(processed_candidates / elapsed, 2),
                        eta_seconds=round(
                            max(0, total_candidates - processed_candidates)
                            / max(0.001, processed_candidates / elapsed), 1
                        ) if processed_candidates else None,
                        updated_at=datetime.now(timezone.utc).isoformat(),
                    )
                    if (
                        processed_candidates == 1
                        or processed_candidates % 25 == 0
                        or processed_candidates == total_candidates
                    ):
                        logger.info(
                            "[FUTURES DISCOVERY] metadata enrichment progress=%d/%d (%d%%), "
                            "in_flight=%d, rate=%.2f contracts/sec, priority=%d/%d.",
                            processed_candidates, total_candidates, progress_pct,
                            len(active_symbols), state["rate_per_sec"],
                            len(priority_completed_symbols), len(priority_matches),
                        )

        priority_candidates = [
            (symbol, item) for symbol, item in futures
            if symbol.strip().upper() in priority_set
        ]
        remaining_candidates = [
            (symbol, item) for symbol, item in futures
            if symbol.strip().upper() not in priority_set
        ]

        async def enrich_group(
            candidates: list[tuple[str, dict[str, Any]]],
        ) -> list[Any]:
            if not candidates:
                return []
            return await asyncio.gather(
                *(enrich_with_progress(symbol, item) for symbol, item in candidates),
                return_exceptions=True,
            )

        # Complete only the exact priority contracts first. The callback can
        # register these specs and start their live feed while the remaining
        # catalog continues to be enriched below. Catalog completeness remains
        # false until every candidate has been processed.
        enriched_by_symbol: dict[str, Any] = {}
        priority_enriched = await enrich_group(priority_candidates)
        for (symbol, _), result in zip(priority_candidates, priority_enriched):
            enriched_by_symbol[symbol] = result

        priority_callback = getattr(self, "_futures_priority_specs_callback", None)
        if priority_candidates and callable(priority_callback):
            priority_specs = []
            for result in priority_enriched:
                if isinstance(result, Exception):
                    continue
                spec, _reason = result
                if spec is not None:
                    priority_specs.append(spec)
            diagnostics["priority_market_data"] = {
                "status": "CALLBACK_PENDING",
                "symbols": [spec.symbol for spec in priority_specs],
                "catalog_enrichment_pending": True,
            }
            try:
                callback_result = priority_callback(priority_specs, diagnostics)
                if asyncio.iscoroutine(callback_result):
                    await callback_result
                diagnostics["priority_market_data"].setdefault(
                    "status", "CALLBACK_COMPLETED"
                )
            except Exception as exc:
                diagnostics["priority_market_data"].update({
                    "status": "CALLBACK_FAILED",
                    "error_kind": type(exc).__name__,
                })
                logger.warning(
                    "[FUTURES DISCOVERY] priority metadata callback failed (%s); "
                    "continuing full catalog enrichment.",
                    type(exc).__name__,
                )

        remaining_enriched = await enrich_group(remaining_candidates)
        for (symbol, _), result in zip(remaining_candidates, remaining_enriched):
            enriched_by_symbol[symbol] = result
        results = [enriched_by_symbol[symbol] for symbol, _ in futures]

        enrichment_elapsed = round(
            max(0.0, time.monotonic() - enrichment_started_monotonic), 3
        )
        diagnostics["metadata_enrichment"].update(
            status="COMPLETE",
            finished_at=datetime.now(timezone.utc).isoformat(),
            updated_at=datetime.now(timezone.utc).isoformat(),
            elapsed_seconds=enrichment_elapsed,
            in_flight=0,
            in_flight_symbols=[],
            remaining_candidates=max(0, total_candidates - processed_candidates),
        )
        diagnostics["full_catalog_enrichment_pending"] = False
        priority_market_data = diagnostics.get("priority_market_data")
        if isinstance(priority_market_data, dict):
            priority_market_data["catalog_enrichment_pending"] = False
            priority_market_data["catalog_enrichment_finished_at"] = (
                datetime.now(timezone.utc).isoformat()
            )
        if priority_matches:
            priority_state = diagnostics["priority_metadata"]
            priority_state.update(
                status=(
                    "COMPLETE"
                    if len(priority_completed_symbols) == len(priority_matches)
                    else "INCOMPLETE"
                ),
                completed_count=len(priority_completed_symbols),
                completed_symbols=sorted(priority_completed_symbols),
                normalized_symbols=sorted(
                    key for key, value in priority_results.items()
                    if value == "NORMALIZED"
                ),
                results=dict(priority_results),
                completed_at=(
                    datetime.now(timezone.utc).isoformat()
                    if len(priority_completed_symbols) == len(priority_matches)
                    else None
                ),
            )
        specs: list[Any] = []
        skipped: dict[str, int] = {}
        for (symbol, _), result in zip(futures, results):
            if isinstance(result, Exception):
                reason = "ENRICHMENT_EXCEPTION:" + type(result).__name__
                skipped[reason] = skipped.get(reason, 0) + 1
                if len(diagnostics["skipped"]) < 30:
                    diagnostics["skipped"].append({"symbol": symbol, "reason": reason})
                logger.warning(
                    "Finam futures metadata lookup failed for %s (%s).",
                    symbol, type(result).__name__,
                )
            else:
                spec, reason = result
                if spec is not None:
                    specs.append(spec)
                if reason:
                    skipped[reason] = skipped.get(reason, 0) + 1
                    if len(diagnostics["skipped"]) < 30:
                        diagnostics["skipped"].append({"symbol": symbol, "reason": reason})

        metadata_source_counts = Counter(
            spec.metadata_source or "unknown" for spec in specs
        )
        metadata_conflict_counts = Counter(
            conflict for spec in specs for conflict in spec.metadata_conflicts
        )
        conflicted_specs = [
            {"symbol": spec.symbol, "reasons": list(spec.metadata_conflicts)}
            for spec in specs if spec.metadata_conflicts
        ]
        pagination_diagnostics = diagnostics.get("catalog_pagination", {})
        pagination_truncated = bool(
            pagination_diagnostics.get("pagination_truncated")
            or pagination_diagnostics.get("complete") is False
        )
        pagination_stop_reason = str(
            pagination_diagnostics.get("stop_reason") or ""
        )
        diagnostics.update(
            status=(
                "PARTIAL_CATALOG" if pagination_truncated
                else "NO_CONTRACTS_NORMALIZED" if not specs
                else "PARTIAL_METADATA" if skipped
                else "COMPLETE"
            ),
            normalized_count=len(specs),
            skipped_counts=skipped,
            metadata_source_counts=dict(sorted(metadata_source_counts.items())),
            metadata_conflict_counts=dict(sorted(metadata_conflict_counts.items())),
            metadata_conflicted_count=len(conflicted_specs),
            metadata_conflicts=conflicted_specs[:100],
            verified_spec_counts={
                "price_tick": sum(spec.price_tick is not None for spec in specs),
                "tick_value": sum(spec.tick_value is not None for spec in specs),
                "complete_pnl_spec": sum(spec.has_complete_pnl_spec for spec in specs),
                "contract_size": sum(spec.contract_size is not None for spec in specs),
                "long_initial_margin": sum(spec.initial_margin_long is not None for spec in specs),
                "short_initial_margin": sum(spec.initial_margin_short is not None for spec in specs),
                "complete_margin": sum(spec.has_margin_spec for spec in specs),
                "quantity_step": sum(spec.quantity_step > 0 for spec in specs),
                "tradable": sum(spec.is_tradable for spec in specs),
                "price_tick_from_finam": sum(
                    spec.metadata_source.startswith("FINAM_") for spec in specs
                ),
                "paper_metadata_ready": sum(
                    spec.is_tradable
                    and spec.has_complete_pnl_spec
                    and spec.has_margin_spec
                    and not spec.metadata_conflicts
                    and (
                        spec.is_perpetual
                        or spec.expiration_date is not None
                    )
                    for spec in specs
                ),
                "last_trade_date": sum(spec.last_trade_date is not None for spec in specs),
                "expiration_date": sum(spec.expiration_date is not None for spec in specs),
                "perpetual": sum(spec.is_perpetual for spec in specs),
            },
            catalog_complete=not pagination_truncated,
            reasons=(
                [
                    "FINAM_ASSET_CATALOG_INCOMPLETE",
                    *(
                        [f"FINAM_ASSET_CATALOG_STOPPED:{pagination_stop_reason}"]
                        if pagination_stop_reason else []
                    ),
                    *(
                        ["FINAM_ASSET_CATALOG_PAGINATION_TRUNCATED"]
                        if pagination_diagnostics.get("stop_reason") in (None, "PAGE_LIMIT_REACHED")
                        else []
                    ),
                ] if pagination_truncated
                else [] if specs
                else ["FUTURES_FOUND_BUT_METADATA_COULD_NOT_BE_NORMALIZED"]
            ),
        )
        diagnostics["catalog_pagination"] = dict(
            getattr(self, "_finam_all_assets_diagnostics", diagnostics.get("catalog_pagination", {}))
        )
        logger.info(
            "Finam futures discovery complete: catalog=%d source=%s futures=%d "
            "target_mic=%s excluded=%d normalized=%d skipped=%s "
            "metadata_conflicts=%d paper_metadata_ready=%d.",
            len(catalog), catalog_source, len(futures),
            ",".join(sorted(target_mics)),
            diagnostics["excluded_future_count"], len(specs), skipped,
            len(conflicted_specs),
            diagnostics["verified_spec_counts"]["paper_metadata_ready"],
        )
        return specs

    async def get_asset_schedule(self, ticker: str) -> dict[str, Any] | None:
        """Return an authenticated Finam schedule for an exact instrument symbol.

        The API returns explicit session intervals (including exceptional sessions).
        Cache only for the current Moscow calendar date; a failed lookup is cached
        briefly to avoid retrying the endpoint for every candidate tick.
        """
        if not self.jwt_token:
            return None

        raw_symbol = str(ticker or "").strip().upper()
        if not raw_symbol:
            return None
        if raw_symbol.count("@") == 1:
            normalized_ticker, mic = (
                part.strip().upper() for part in raw_symbol.split("@", 1)
            )
            if (
                not normalized_ticker
                or not mic
                or any(ch.isspace() for ch in raw_symbol)
            ):
                return None
            symbol = f"{normalized_ticker}@{mic}"
        elif "@" not in raw_symbol and not any(ch.isspace() for ch in raw_symbol):
            normalized_ticker = raw_symbol
            symbol = f"{normalized_ticker}@MISX"
        else:
            return None
        moscow_day = datetime.now(_MOSCOW_TZ).date().isoformat()
        cache_key = f"{symbol}|{moscow_day}"
        try:
            cache_ttl = float(get_setting("FINAM_ASSET_SCHEDULE_CACHE_SEC", "300"))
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
                    metrics = self._asset_schedule_auth_metrics
                    metrics["http_401_count"] += 1
                    # A different in-flight REST request may already have rotated
                    # the JWT. Reuse that token instead of counting/logging another
                    # refresh as though this request renewed the session itself.
                    token_already_rotated = self.jwt_token != request_jwt
                    if not await self._refresh_auth_if_unchanged(request_jwt):
                        metrics["refresh_failure_count"] += 1
                        logger.warning(
                            "Не удалось обновить REST JWT Finam для расписания %s "
                            "после HTTP 401; новые входы остаются заблокированы.",
                            symbol,
                        )
                        raise
                    if token_already_rotated:
                        metrics["refresh_reused_count"] += 1
                        logger.info(
                            "Finam schedule %s получил HTTP 401, но JWT уже обновлён "
                            "параллельным запросом; повторяем с текущим токеном.",
                            symbol,
                        )
                    else:
                        metrics["refresh_success_count"] += 1
                        logger.warning(
                            "Finam отклонил REST JWT для расписания %s (HTTP 401); "
                            "сессия обновлена, повторяем запрос один раз.",
                            symbol,
                        )
                    try:
                        payload = await self._request_asset_schedule(url, self.jwt_token)
                    except httpx.HTTPStatusError as retry_exc:
                        if retry_exc.response.status_code == 401:
                            metrics["http_401_count"] += 1
                            metrics["retry_401_count"] += 1
                        raise

                if not isinstance(payload, dict) or not isinstance(payload.get("sessions"), list):
                    self._asset_schedule_cache[cache_key] = (time.monotonic(), None)
                    logger.warning(
                        "Finam вернул неизвестный формат расписания для %s; новые входы будут заблокированы.",
                        symbol,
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
                    symbol, len(payload["sessions"]), cache_ttl,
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
                    symbol,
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
                    symbol, type(exc).__name__,
                )
                return None
            except Exception as exc:
                self._asset_schedule_cache[cache_key] = (time.monotonic(), None)
                logger.warning(
                    "Неожиданная ошибка при получении расписания Finam для %s (%s); новые входы заблокированы.",
                    symbol, type(exc).__name__,
                )
                return None

    # ------------------------------------------------------------------
    # 2️⃣  START_MARKET_DATA_STREAM (Адаптирован под асинхронный NumPy-скринер)
    # ------------------------------------------------------------------
