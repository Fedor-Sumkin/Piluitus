from __future__ import annotations

import asyncio
import unittest
from unittest.mock import patch

from finam_client import FinamBrokerClient


class FinamAssetMetadataTests(unittest.TestCase):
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
                raise httpx.ConnectTimeout("connection timed out")

        client = FinamBrokerClient(token="test-token")
        client.jwt_token = "test-jwt"
        with patch("exchange.finam_client.httpx.AsyncClient", _AsyncClient):
            with self.assertLogs("Piluitus.FinamGateway", level="WARNING") as captured:
                result = asyncio.run(client.get_asset("VTBR"))

        self.assertIsNone(result)
        output = captured.output[0] if captured.output else ""
        self.assertIn("ConnectTimeout", output)
        self.assertIn("connection timed out", output)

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


if __name__ == "__main__":
    unittest.main()
