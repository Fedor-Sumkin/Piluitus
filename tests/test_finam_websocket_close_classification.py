"""Regression tests for Finam WebSocket state and close classification."""
from types import SimpleNamespace
import logging
import unittest
import config

from exchange.finam_client import (
    FinamBrokerClient,
    _websocket_close_code,
    _websocket_disconnect_log_level,
    _websocket_keepalive_settings,
)


class FinamWebSocketCloseClassificationTests(unittest.TestCase):
    def test_normal_close_code_is_logged_as_info(self) -> None:
        exc = SimpleNamespace(code=1000)
        self.assertEqual(_websocket_close_code(exc), 1000)
        self.assertEqual(_websocket_disconnect_log_level(exc), logging.INFO)

    def test_going_away_close_code_is_logged_as_info(self) -> None:
        exc = SimpleNamespace(rcvd=SimpleNamespace(code=1001))
        self.assertEqual(_websocket_close_code(exc), 1001)
        self.assertEqual(_websocket_disconnect_log_level(exc), logging.INFO)

    def test_keepalive_timeout_remains_an_error(self) -> None:
        exc = SimpleNamespace(rcvd=SimpleNamespace(code=1011))
        self.assertEqual(_websocket_close_code(exc), 1011)
        self.assertEqual(_websocket_disconnect_log_level(exc), logging.ERROR)

    def test_unknown_close_reason_remains_an_error(self) -> None:
        exc = RuntimeError("unexpected disconnect")
        self.assertIsNone(_websocket_close_code(exc))
        self.assertEqual(_websocket_disconnect_log_level(exc), logging.ERROR)

    def test_keepalive_defaults_allow_network_jitter(self) -> None:
        from unittest.mock import patch

        with patch.dict(config._SETTINGS_VALUES, {
            "FINAM_WS_PING_INTERVAL_SEC": "20",
            "FINAM_WS_PING_TIMEOUT_SEC": "30",
        }, clear=False):
            self.assertEqual(_websocket_keepalive_settings(), (20.0, 30.0))

    def test_keepalive_settings_are_bounded_and_invalid_values_fall_back(self) -> None:
        from unittest.mock import patch

        with patch.dict(config._SETTINGS_VALUES, {
            "FINAM_WS_PING_INTERVAL_SEC": "1",
            "FINAM_WS_PING_TIMEOUT_SEC": "999",
        }, clear=False):
            self.assertEqual(_websocket_keepalive_settings(), (5.0, 180.0))

        with patch.dict(config._SETTINGS_VALUES, {
            "FINAM_WS_PING_INTERVAL_SEC": "invalid",
            "FINAM_WS_PING_TIMEOUT_SEC": "nan",
        }, clear=False):
            self.assertEqual(_websocket_keepalive_settings(), (20.0, 30.0))

    def test_dashboard_connection_flag_defaults_to_false_on_broker(self) -> None:
        client = FinamBrokerClient(token="test-token")

        self.assertFalse(client._market_stream_connected)
        client._market_stream_connected = True
        self.assertTrue(client._market_stream_connected)
        client._market_stream_connected = False
        self.assertFalse(client._market_stream_connected)


if __name__ == "__main__":
    unittest.main()
