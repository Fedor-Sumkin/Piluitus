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

# Default scope is MOEX derivatives. The active allowlist is configured in
# FUTURES_PAPER.allowed_mics; Finam's official guide uses SBERF@RTSX as an example.
_DEFAULT_FUTURES_MIC_CODES = frozenset({"RTSX"})


class FinamAssetMetadataMixin:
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
        scan_diagnostics: dict[str, Any] = {
            "pages_scanned": 0,
            "asset_count": 0,
            "page_limit": page_limit,
            "pagination_truncated": False,
            "complete": False,
            "stop_reason": "NOT_STARTED",
            "next_cursor_pending": False,
            "error_kind": None,
        }
        self._finam_all_assets_diagnostics = scan_diagnostics

        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=3.0)) as client:
                for page_number in range(page_limit):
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
                        response = await client.get(
                            url,
                            headers={
                                "Authorization": f"Bearer {request_jwt}",
                                "Accept": "application/json",
                            },
                            params=params,
                        )
                        response.raise_for_status()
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
                        scan_diagnostics["asset_count"] = len(assets)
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
        scan_diagnostics["pagination_truncated"] = not scan_diagnostics["complete"]
        scan_diagnostics["asset_count"] = len(assets)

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
        never implies tradability; GetAssetParams and verified MOEX metadata
        remain required before any contract can pass PAPER readiness.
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
        moex_lookup_metrics = {
            "iss_attempted": 0,
            "iss_resolved": 0,
            "iss_symbol_unresolved": 0,
            "perpetual_iss_skipped": 0,
            "reviewed_reference_matched": 0,
            "tick_value_external_reference_missing": 0,
            "tick_value_external_reference_symbols": [],
        }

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

            # MOEX ISS is the exchange-side source for tick and last-trading-day facts.
            from dataclasses import replace
            from datetime import date
            from futures.moex_iss import (
                canonical_moex_futures_secid, fetch_moex_futures_security,
            )
            from futures.moex_reference import get_moex_contract_reference

            secid = symbol.split("@", 1)[0]
            reference = get_moex_contract_reference(secid)
            if reference is not None:
                moex_lookup_metrics["reviewed_reference_matched"] += 1
            # MOEX ISS uses the short Contract Trading Symbol, for example
            # Finam SIH7 maps to MOEX SiH7; name="Si-3.27" is only a display name.
            moex_secid = canonical_moex_futures_secid(secid)
            moex = None
            if reference and reference.get("is_perpetual"):
                moex_lookup_metrics["perpetual_iss_skipped"] += 1
            elif not moex_secid:
                moex_lookup_metrics["iss_symbol_unresolved"] += 1
            else:
                moex_lookup_metrics["iss_attempted"] += 1
                async with semaphore:
                    moex = await fetch_moex_futures_security(moex_secid)
                if moex is not None:
                    moex_lookup_metrics["iss_resolved"] += 1
            if moex is None and reference is None:
                moex_lookup_metrics["tick_value_external_reference_missing"] += 1
                if len(moex_lookup_metrics["tick_value_external_reference_symbols"]) < 20:
                    moex_lookup_metrics["tick_value_external_reference_symbols"].append(symbol)
                logger.debug(
                    "No reviewed MOEX tick-value reference for %s; the contract remains subject to "
                    "the normal PAPER readiness checks.",
                    symbol,
                )
                return spec, None

            try:
                exchange_tick = (
                    moex["price_tick"] if moex is not None
                    else reference["price_tick"] if reference is not None
                    else spec.price_tick
                )
                # Compare every available source independently. A matching ISS
                # row must not hide a conflict between Finam and the reviewed
                # family reference.
                variable_tick = bool(spec.price_tick_bands)
                # A fixed MOEX/reference tick cannot validate Finam's
                # price-dependent bands. Keep the bands and fail closed on
                # monetary tick value until both band economics are verified.
                tick_conflict = (
                    False if variable_tick else exchange_tick != spec.price_tick
                )
                iss_tick_value = moex.get("tick_value") if moex is not None else None
                from futures.finam_adapter import tick_value_sources_conflict

                finam_tick_value = spec.tick_value if spec.has_verified_price_cost else None
                reference_tick_value = (
                    reference.get("tick_value") if reference is not None else None
                )
                tick_value_conflict = tick_value_sources_conflict(
                    finam_tick_value,
                    iss_tick_value,
                    reference_tick_value,
                    variable_tick=variable_tick,
                )
                if tick_value_conflict:
                    logger.error(
                        "Futures tick-value source conflict %s: Finam=%s ISS=%s reference=%s.",
                        symbol, finam_tick_value, iss_tick_value, reference_tick_value,
                    )
                if reference is not None and not variable_tick and exchange_tick != reference["price_tick"]:
                    tick_conflict = True
                    logger.error(
                        "MOEX ISS/reference tick conflict %s: ISS=%s reference=%s.",
                        symbol, exchange_tick, reference["price_tick"],
                    )
                size_conflict = bool(
                    reference is not None
                    and spec.contract_size is not None
                    and spec.contract_size != reference["contract_size"]
                )
                metadata_conflicts = tuple(
                    reason for condition, reason in (
                        (tick_conflict, "PRICE_TICK_SOURCE_CONFLICT"),
                        (tick_value_conflict, "TICK_VALUE_SOURCE_CONFLICT"),
                        (size_conflict, "CONTRACT_SIZE_SOURCE_CONFLICT"),
                    ) if condition
                )
                if tick_conflict or size_conflict or tick_value_conflict:
                    logger.error(
                        "Futures specification conflict %s: tick_conflict=%s "
                        "size_conflict=%s tick_value_conflict=%s.",
                        symbol, tick_conflict, size_conflict, tick_value_conflict,
                    )

                moex_last_trade = (
                    date.fromisoformat(str(moex["last_trade_date"])[:10])
                    if moex is not None and moex.get("last_trade_date")
                    else spec.last_trade_date
                )
                moex_expiration = (
                    date.fromisoformat(str(moex["expiration_date"])[:10])
                    if moex is not None and moex.get("expiration_date")
                    else spec.expiration_date
                )
                if reference is not None:
                    spec = replace(
                        spec,
                        price_tick=(
                            spec.price_tick if variable_tick else reference["price_tick"]
                        ),
                        tick_value=(
                            None if variable_tick else (
                                iss_tick_value if iss_tick_value is not None
                                else reference["tick_value"]
                            )
                        ),
                        tick_value_source=(
                            "unconfirmed" if variable_tick else (
                                "MOEX_ISS_FORTS_RFUD_STEPPRICE"
                                if iss_tick_value is not None else reference["source"]
                            )
                        ),
                        contract_size=spec.contract_size or reference["contract_size"],
                        is_perpetual=bool(reference["is_perpetual"]),
                        expiration_date=moex_expiration,
                        last_trade_date=moex_last_trade,
                        is_tradable=(
                            spec.is_tradable and not variable_tick and not tick_conflict
                            and not size_conflict and not tick_value_conflict
                        ),
                        metadata_conflicts=metadata_conflicts,
                        metadata_source=(
                            spec.metadata_source + "+" + reference["source"]
                            + ("+MOEX_ISS_FORTS_RFUD" if moex is not None else "")
                        ),
                    )
                elif moex is not None:
                    spec = replace(
                        spec,
                        price_tick=(
                            spec.price_tick if variable_tick else moex["price_tick"]
                        ),
                        tick_value=None if variable_tick else spec.tick_value,
                        tick_value_source="unconfirmed" if variable_tick else spec.tick_value_source,
                        expiration_date=moex_expiration,
                        last_trade_date=moex_last_trade,
                        is_tradable=(
                            spec.is_tradable and not variable_tick
                            and not tick_conflict and not tick_value_conflict
                        ),
                        metadata_conflicts=metadata_conflicts,
                        metadata_source=spec.metadata_source + "+MOEX_ISS_FORTS_RFUD",
                    )
            except (KeyError, TypeError, ValueError):
                logger.warning(
                    "MOEX futures specification invalid for %s; entry validation will fail closed.",
                    symbol,
                )
            if moex is not None:
                try:
                    spec = replace(
                        spec,
                        exchange_buy_sell_fee=moex.get("buy_sell_fee"),
                        exchange_scalper_fee=moex.get("scalper_fee"),
                        exchange_negotiated_fee=moex.get("negotiated_fee"),
                        exchange_exercise_fee=moex.get("exercise_fee"),
                        exchange_fee_source="MOEX_ISS_FORTS_RFUD",
                    )
                except (TypeError, ValueError):
                    logger.warning(
                        "MOEX exchange-fee metadata invalid for %s; PAPER fee readiness remains blocked.",
                        symbol,
                    )
            return spec, None

        total_candidates = len(futures)
        processed_candidates = 0
        progress_lock = asyncio.Lock()
        diagnostics["metadata_enrichment"] = {
            "total_candidates": total_candidates,
            "processed_candidates": 0,
            "remaining_candidates": total_candidates,
            "progress_pct": 0,
        }
        logger.info(
            "[FUTURES DISCOVERY] metadata enrichment started candidates=%d concurrency=4.",
            total_candidates,
        )

        async def enrich_with_progress(symbol: str, item: dict[str, Any]):
            nonlocal processed_candidates
            try:
                return await enrich(symbol, item)
            finally:
                async with progress_lock:
                    processed_candidates += 1
                    progress_pct = int(processed_candidates * 100 / max(1, total_candidates))
                    diagnostics["metadata_enrichment"].update(
                        processed_candidates=processed_candidates,
                        remaining_candidates=total_candidates - processed_candidates,
                        progress_pct=progress_pct,
                    )
                    if (
                        processed_candidates == 1
                        or processed_candidates % 25 == 0
                        or processed_candidates == total_candidates
                    ):
                        logger.info(
                            "[FUTURES DISCOVERY] metadata enrichment progress=%d/%d (%d%%).",
                            processed_candidates, total_candidates, progress_pct,
                        )

        results = await asyncio.gather(
            *(enrich_with_progress(symbol, item) for symbol, item in futures),
            return_exceptions=True,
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
                "price_tick_cross_checked": sum(
                    not spec.price_tick_bands and "MOEX_" in spec.metadata_source.upper()
                    for spec in specs
                ),
                "paper_metadata_ready": sum(
                    spec.is_tradable
                    and spec.has_complete_pnl_spec
                    and spec.has_margin_spec
                    and not spec.metadata_conflicts
                    and (
                        spec.is_perpetual
                        or (spec.expiration_date is not None and spec.last_trade_date is not None)
                    )
                    for spec in specs
                ),
                "last_trade_date": sum(spec.last_trade_date is not None for spec in specs),
                "expiration_date": sum(spec.expiration_date is not None for spec in specs),
                "perpetual": sum(spec.is_perpetual for spec in specs),
            },
            moex_iss_lookup=dict(moex_lookup_metrics),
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
            "external_tick_value_reference_missing=%d metadata_conflicts=%d paper_metadata_ready=%d.",
            len(catalog), catalog_source, len(futures),
            ",".join(sorted(target_mics)),
            diagnostics["excluded_future_count"], len(specs), skipped,
            moex_lookup_metrics["tick_value_external_reference_missing"],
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
