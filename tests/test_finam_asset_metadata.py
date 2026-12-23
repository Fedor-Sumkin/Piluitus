from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from finam_client import FinamBrokerClient
from exchange.finam_asset_metadata import _prioritize_futures_candidates


class FinamAssetMetadataTests(unittest.TestCase):
    def test_priority_futures_candidates_are_queued_before_the_remaining_catalog(self):
        candidates = [
            ("ABH7@RTSX", {"ticker": "ABH7"}),
            ("SIH7@RTSX", {"ticker": "SIH7"}),
            ("CRH7@RTSX", {"ticker": "CRH7"}),
            ("EDH7@RTSX", {"ticker": "EDH7"}),
        ]

        ordered, matched, missing = _prioritize_futures_candidates(
            candidates,
            ("SIH7@RTSX", "CRH7@RTSX", "MISSING@RTSX"),
        )

        self.assertEqual(
            [symbol for symbol, _ in ordered],
            ["SIH7@RTSX", "CRH7@RTSX", "ABH7@RTSX", "EDH7@RTSX"],
        )
        self.assertEqual(matched, ["CRH7@RTSX", "SIH7@RTSX"])
        self.assertEqual(missing, ["MISSING@RTSX"])

    def test_metadata_account_discovery_uses_session_id_without_setting_execution_account(self):
        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"

        async def _session_details():
            return {"account_ids": ["READONLY-ACCOUNT-1234", "SECOND-ACCOUNT-5678"]}

        client.get_session_details = _session_details
        with patch.dict("os.environ", {"FINAM_ACCOUNT_ID": "", "FINAM_CLIENT_ID": ""}):
            selected = asyncio.run(client.discover_metadata_account_id())

        self.assertEqual(selected, "READONLY-ACCOUNT-1234")
        self.assertEqual(client.metadata_account_id, "READONLY-ACCOUNT-1234")
        self.assertEqual(client.account_id, "")
        self.assertEqual(client.metadata_account_id_source, "session_details_first_authorized_account")

    def test_get_asset_uses_read_only_metadata_context_but_not_execution_account(self):
        captured = {}

        class _Response:
            status_code = 200
            headers = {"content-type": "application/json"}

            def raise_for_status(self):
                return None

            @staticmethod
            def json():
                return {"symbol": "VTBR@MISX", "lot_size": {"value": "10"}}

        class _AsyncClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, url, *, headers, params=None):
                captured["params"] = params
                return _Response()

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        client.metadata_account_id = "READONLY-ACCOUNT-1234"
        with patch("exchange.finam_client.httpx.AsyncClient", _AsyncClient):
            payload = asyncio.run(client.get_asset("VTBR"))

        self.assertEqual(payload["lot_size"]["value"], "10")
        self.assertEqual(captured["params"], {"account_id": "READONLY-ACCOUNT-1234"})
        self.assertEqual(client.account_id, "")

    def test_get_asset_logs_http_status_and_sanitized_provider_body(self):
        import httpx

        url = "https://api.finam.ru/v1/assets/VTBR@MISX"
        response = httpx.Response(
            404,
            json={"error": "asset not found", "access_token": "must-not-leak"},
            request=httpx.Request("GET", url),
        )

        class _AsyncClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, *args, **kwargs):
                return response

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        with patch("exchange.finam_client.httpx.AsyncClient", _AsyncClient):
            with self.assertLogs("Piluitus.FinamGateway", level="WARNING") as captured:
                result = asyncio.run(client.get_asset("VTBR"))

        self.assertIsNone(result)
        output = captured.output[0] if captured.output else ""
        self.assertIn("HTTP 404", output)
        self.assertIn("asset not found", output)
        self.assertNotIn("must-not-leak", output)
        self.assertIn("<redacted>", output)

    def test_get_asset_logs_request_timeout_instead_of_silently_returning_none(self):
        import httpx

        class _AsyncClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, url, **kwargs):
                raise httpx.ConnectTimeout("connection timed out" + chr(10) + "secondary detail")

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        with patch("exchange.finam_client.httpx.AsyncClient", _AsyncClient):
            with self.assertLogs("Piluitus.FinamGateway", level="WARNING") as captured:
                result = asyncio.run(client.get_asset("VTBR"))

        self.assertIsNone(result)
        output = captured.output[0] if captured.output else ""
        self.assertIn("ConnectTimeout", output)
        self.assertIn("connection timed out secondary detail", output)
        self.assertNotIn(chr(10), output)

    def test_public_get_asset_does_not_inherit_client_account_id(self):
        captured = {}

        class _Response:
            def raise_for_status(self):
                return None

            @staticmethod
            def json():
                return {"symbol": "VTBR@MISX", "lot_size": {"value": "10"}}

        class _AsyncClient:
            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, url, *, headers, params=None):
                captured["url"] = url
                captured["params"] = params
                return _Response()

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        client.account_id = "STALE-PAPER-ACCOUNT"

        with patch("exchange.finam_client.httpx.AsyncClient", return_value=_AsyncClient()):
            payload = asyncio.run(client.get_asset("VTBR"))

        self.assertEqual(payload["lot_size"]["value"], "10")
        self.assertIsNone(captured["params"])



    def test_get_asset_schedule_preserves_exact_futures_mic(self):
        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        captured = {}

        async def _request(url, jwt_token):
            captured["url"] = url
            captured["jwt"] = jwt_token
            return {
                "symbol": "RIH7@RTSX",
                "sessions": [{
                    "type": "TRADE",
                    "interval": {
                        "start_time": "2026-12-15T10:00:00+03:00",
                        "end_time": "2026-12-15T18:50:00+03:00",
                    },
                }],
            }

        client._request_asset_schedule = _request
        payload = asyncio.run(client.get_asset_schedule("RIH7@RTSX"))

        self.assertEqual(
            captured["url"],
            "https://api.finam.ru/v1/assets/RIH7@RTSX/schedule",
        )
        self.assertEqual(captured["jwt"], "test-jwt")
        self.assertEqual(payload["symbol"], "RIH7@RTSX")

    def test_get_asset_schedule_normalizes_exact_symbol_and_preserves_legacy_mic(self):
        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        requested = []

        async def _request(url, jwt_token):
            requested.append(url)
            symbol = url.split("/v1/assets/", 1)[1].split("/schedule", 1)[0]
            return {"symbol": symbol, "sessions": []}

        client._request_asset_schedule = _request
        futures = asyncio.run(client.get_asset_schedule(" rih7@rtsx "))
        stock = asyncio.run(client.get_asset_schedule("sber"))

        self.assertEqual(futures["symbol"], "RIH7@RTSX")
        self.assertEqual(stock["symbol"], "SBER@MISX")
        self.assertEqual(
            requested,
            [
                "https://api.finam.ru/v1/assets/RIH7@RTSX/schedule",
                "https://api.finam.ru/v1/assets/SBER@MISX/schedule",
            ],
        )

    def test_get_asset_schedule_rejects_malformed_qualified_symbols(self):
        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        requested = []

        async def _request(url, jwt_token):
            requested.append(url)
            return {"symbol": "X@RTSX", "sessions": []}

        client._request_asset_schedule = _request
        for symbol in ("@RTSX", "RIH7@", "RI H7@RTSX", "RIH7@RT SX", "RIH7@RTSX@MISX"):
            self.assertIsNone(asyncio.run(client.get_asset_schedule(symbol)))

        self.assertEqual(requested, [])


    def test_get_all_assets_reuses_one_http_client_for_all_pages(self):
        import httpx

        calls = []
        instances = []

        class _AsyncClient:
            def __init__(self, *args, **kwargs):
                instances.append(self)

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, url, *, headers, params):
                calls.append(dict(params))
                page = len(calls)
                payload = (
                    {"assets": [{"ticker": "RIH7", "mic": "RTSX"}], "next_cursor": "page-2"}
                    if page == 1
                    else {"assets": [{"ticker": "SIH7", "mic": "RTSX"}], "next_cursor": ""}
                )
                return httpx.Response(
                    200,
                    json=payload,
                    request=httpx.Request("GET", url),
                )

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        with patch("exchange.finam_asset_metadata.httpx.AsyncClient", _AsyncClient):
            assets = asyncio.run(client.get_all_assets(max_pages=5))

        self.assertEqual(len(instances), 1)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], {"only_active": "true"})
        self.assertEqual(calls[1], {"only_active": "true", "cursor": "page-2"})
        self.assertEqual(len(assets), 2)
        self.assertTrue(client._finam_all_assets_diagnostics["complete"])
        self.assertFalse(client._finam_all_assets_diagnostics["pagination_truncated"])
        self.assertEqual(client._finam_all_assets_diagnostics["pages_scanned"], 2)

    def test_get_all_assets_retries_rate_limited_page_without_advancing_cursor(self):
        import httpx

        calls = []
        sleeps = []

        class _AsyncClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, url, *, headers, params):
                calls.append(dict(params))
                if len(calls) == 1:
                    return httpx.Response(
                        429, headers={"Retry-After": "0.5"},
                        request=httpx.Request("GET", url),
                    )
                return httpx.Response(
                    200,
                    json={"assets": [{"ticker": "RIH7", "mic": "RTSX"}], "next_cursor": ""},
                    request=httpx.Request("GET", url),
                )

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"

        async def fake_sleep(delay):
            sleeps.append(delay)

        with patch("exchange.finam_asset_metadata.httpx.AsyncClient", _AsyncClient), \
             patch("exchange.finam_asset_metadata.asyncio.sleep", fake_sleep):
            assets = asyncio.run(client.get_all_assets(max_pages=2))

        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], {"only_active": "true"})
        self.assertEqual(calls[1], {"only_active": "true"})
        self.assertEqual(sleeps[0], 0.5)
        self.assertEqual(len(sleeps), 2)
        # The slot is reserved before the HTTP request; request/response
        # handling consumes a small part of the 350 ms interval before retry.
        self.assertAlmostEqual(sleeps[1], 0.35, delta=0.03)
        self.assertEqual(len(assets), 1)
        self.assertTrue(client._finam_all_assets_diagnostics["complete"])
        self.assertEqual(client._finam_all_assets_diagnostics["pages_scanned"], 1)

    def test_get_all_assets_reports_page_limit_as_incomplete(self):
        import httpx

        class _AsyncClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, url, *, headers, params):
                return httpx.Response(
                    200,
                    json={"assets": [{"ticker": "RIH7", "mic": "RTSX"}], "next_cursor": "next"},
                    request=httpx.Request("GET", url),
                )

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        with patch("exchange.finam_asset_metadata.httpx.AsyncClient", _AsyncClient):
            assets = asyncio.run(client.get_all_assets(max_pages=1))

        self.assertEqual(len(assets), 1)
        self.assertFalse(client._finam_all_assets_diagnostics["complete"])
        self.assertTrue(client._finam_all_assets_diagnostics["pagination_truncated"])
        self.assertEqual(client._finam_all_assets_diagnostics["stop_reason"], "PAGE_LIMIT_REACHED")
        self.assertTrue(client._finam_all_assets_diagnostics["next_cursor_pending"])


    def test_get_all_assets_handles_http_client_startup_failure_fail_closed(self):
        import httpx

        class _AsyncClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                raise httpx.ConnectError("connection pool unavailable")

            async def __aexit__(self, exc_type, exc, tb):
                return False

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        with patch("exchange.finam_asset_metadata.httpx.AsyncClient", _AsyncClient):
            assets = asyncio.run(client.get_all_assets(max_pages=2))

        self.assertEqual(assets, [])
        self.assertFalse(client._finam_all_assets_diagnostics["complete"])
        self.assertEqual(client._finam_all_assets_diagnostics["stop_reason"], "REQUEST_ERROR")
        self.assertEqual(client._finam_all_assets_diagnostics["error_kind"], "ConnectError")


    def test_schedule_request_retries_transient_timeout_once(self):
        import httpx

        url = "https://api.finam.ru/v1/assets/RIH7@RTSX/schedule"
        calls = []

        class _AsyncClient:
            def __init__(self, *args, **kwargs):
                pass

            async def __aenter__(self):
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def get(self, request_url, **kwargs):
                calls.append((request_url, kwargs))
                if len(calls) == 1:
                    raise httpx.ConnectTimeout("temporary connect timeout")
                return httpx.Response(
                    200,
                    json={"symbol": "RIH7@RTSX", "sessions": []},
                    request=httpx.Request("GET", request_url),
                )

        client = FinamBrokerClient(token="test-token")
        original_sleep = asyncio.sleep
        with patch("exchange.finam_asset_metadata.httpx.AsyncClient", _AsyncClient), \
             patch("exchange.finam_asset_metadata.asyncio.sleep", new=lambda _: original_sleep(0)):
            payload = asyncio.run(client._request_asset_schedule(url, "test-jwt"))

        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][1]["headers"]["Authorization"], "Bearer test-jwt")
        self.assertEqual(payload["symbol"], "RIH7@RTSX")




    def test_get_asset_schedule_refreshes_expired_jwt_once(self):
        import httpx

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "old-jwt"
        calls = []

        async def _request(url, jwt_token):
            calls.append(jwt_token)
            if len(calls) == 1:
                request = httpx.Request("GET", url)
                response = httpx.Response(401, request=request)
                raise httpx.HTTPStatusError(
                    "unauthorized", request=request, response=response
                )
            return {"symbol": "RIH7@RTSX", "sessions": []}

        async def _refresh(rejected_token):
            self.assertEqual(rejected_token, "old-jwt")
            client.jwt_token = "new-jwt"
            return True

        client._request_asset_schedule = _request
        client._refresh_auth_if_unchanged = _refresh

        payload = asyncio.run(client.get_asset_schedule("RIH7@RTSX"))

        self.assertEqual(calls, ["old-jwt", "new-jwt"])
        self.assertEqual(payload["symbol"], "RIH7@RTSX")
        self.assertEqual(client._asset_schedule_auth_metrics, {
            "http_401_count": 1,
            "refresh_success_count": 1,
            "refresh_reused_count": 0,
            "refresh_failure_count": 0,
            "retry_401_count": 0,
        })

    def test_get_asset_schedule_reuses_jwt_refreshed_by_another_request(self):
        import httpx

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "old-jwt"
        calls = []

        async def _request(url, jwt_token):
            calls.append(jwt_token)
            if len(calls) == 1:
                # Model a concurrent REST call refreshing the same session.
                client.jwt_token = "parallel-new-jwt"
                request = httpx.Request("GET", url)
                response = httpx.Response(401, request=request)
                raise httpx.HTTPStatusError(
                    "unauthorized", request=request, response=response
                )
            return {"symbol": "RIH7@RTSX", "sessions": []}

        async def _refresh(rejected_token):
            self.assertEqual(rejected_token, "old-jwt")
            self.assertEqual(client.jwt_token, "parallel-new-jwt")
            return True

        client._request_asset_schedule = _request
        client._refresh_auth_if_unchanged = _refresh

        payload = asyncio.run(client.get_asset_schedule("RIH7@RTSX"))

        self.assertEqual(calls, ["old-jwt", "parallel-new-jwt"])
        self.assertEqual(payload["symbol"], "RIH7@RTSX")
        self.assertEqual(client._asset_schedule_auth_metrics, {
            "http_401_count": 1,
            "refresh_success_count": 0,
            "refresh_reused_count": 1,
            "refresh_failure_count": 0,
            "retry_401_count": 0,
        })

    def test_get_asset_schedule_fails_closed_after_one_refresh_retry_401(self):
        import httpx

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "old-jwt"
        calls = []

        async def _request(url, jwt_token):
            calls.append(jwt_token)
            request = httpx.Request("GET", url)
            response = httpx.Response(401, request=request)
            raise httpx.HTTPStatusError(
                "unauthorized", request=request, response=response
            )

        async def _refresh(rejected_token):
            self.assertEqual(rejected_token, "old-jwt")
            client.jwt_token = "new-jwt"
            return True

        client._request_asset_schedule = _request
        client._refresh_auth_if_unchanged = _refresh

        with self.assertLogs("Piluitus.FinamGateway", level="WARNING"):
            payload = asyncio.run(client.get_asset_schedule("RIH7@RTSX"))

        self.assertIsNone(payload)
        self.assertEqual(calls, ["old-jwt", "new-jwt"])
        self.assertEqual(client._asset_schedule_auth_metrics, {
            "http_401_count": 2,
            "refresh_success_count": 1,
            "refresh_reused_count": 0,
            "refresh_failure_count": 0,
            "retry_401_count": 1,
        })

    def test_get_asset_schedule_records_failed_jwt_refresh_without_retry_loop(self):
        import httpx

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "old-jwt"
        calls = []

        async def _request(url, jwt_token):
            calls.append(jwt_token)
            request = httpx.Request("GET", url)
            response = httpx.Response(401, request=request)
            raise httpx.HTTPStatusError(
                "unauthorized", request=request, response=response
            )

        async def _refresh(rejected_token):
            self.assertEqual(rejected_token, "old-jwt")
            return False

        client._request_asset_schedule = _request
        client._refresh_auth_if_unchanged = _refresh

        with self.assertLogs("Piluitus.FinamGateway", level="WARNING"):
            payload = asyncio.run(client.get_asset_schedule("RIH7@RTSX"))

        self.assertIsNone(payload)
        self.assertEqual(calls, ["old-jwt"])
        self.assertEqual(client._asset_schedule_auth_metrics, {
            "http_401_count": 1,
            "refresh_success_count": 0,
            "refresh_reused_count": 0,
            "refresh_failure_count": 1,
            "retry_401_count": 0,
        })

    def test_auth_refresh_does_not_retry_with_unchanged_rejected_jwt(self):
        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "rejected-jwt"

        async def _connect_without_rotation():
            return None

        client.connect = _connect_without_rotation
        refreshed = asyncio.run(client._refresh_auth_if_unchanged("rejected-jwt"))

        self.assertFalse(refreshed)
        self.assertEqual(client.jwt_token, "rejected-jwt")

    def test_auth_refresh_accepts_new_jwt(self):
        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "old-jwt"

        async def _connect_with_rotation():
            client.jwt_token = "new-jwt"

        client.connect = _connect_with_rotation
        refreshed = asyncio.run(client._refresh_auth_if_unchanged("old-jwt"))

        self.assertTrue(refreshed)
        self.assertEqual(client.jwt_token, "new-jwt")


if __name__ == "__main__":
    unittest.main()
