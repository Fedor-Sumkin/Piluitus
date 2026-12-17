from __future__ import annotations

import json
import unittest
from unittest.mock import patch
import config as app_config

from exchange.finam_market_stream import _configured_futures_research_symbols


class FuturesResearchSubscriptionTests(unittest.TestCase):
    def test_empty_config_adds_no_subscriptions(self):
        with patch.dict(app_config._SETTINGS_VALUES, {"FUTURES_ORDER_FLOW_UNITS": {}}, clear=False):
            self.assertEqual(_configured_futures_research_symbols(), set())

    def test_bare_symbol_is_not_assigned_an_assumed_mic(self):
        config = {
            "Si-3.27": {
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 1,
                "trade_size_multiplier": 1,
            }
        }
        with patch.dict(app_config._SETTINGS_VALUES, {"FUTURES_ORDER_FLOW_UNITS": config}, clear=False):
            self.assertEqual(_configured_futures_research_symbols(), set())

    def test_exact_finam_symbol_is_subscribed(self):
        config = {
            "Si-3.27": {
                "finam_symbol": "Si-3.27@FORTS",
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 1,
                "trade_size_multiplier": 1,
            }
        }
        with patch.dict(app_config._SETTINGS_VALUES, {"FUTURES_ORDER_FLOW_UNITS": config}, clear=False):
            self.assertEqual(
                _configured_futures_research_symbols(), {"SI-3.27@FORTS"}
            )

    def test_mismatched_finam_symbol_ticker_is_rejected(self):
        config = {
            "Si-3.27": {
                "finam_symbol": "OTHER@FORTS",
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 1,
                "trade_size_multiplier": 1,
            }
        }
        with patch.dict(app_config._SETTINGS_VALUES, {"FUTURES_ORDER_FLOW_UNITS": config}, clear=False):
            self.assertEqual(_configured_futures_research_symbols(), set())

    def test_mic_in_config_key_is_supported(self):
        config = {
            "IMOEXF@FORTS": {
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 1,
                "trade_size_multiplier": 1,
            }
        }
        with patch.dict(app_config._SETTINGS_VALUES, {"FUTURES_ORDER_FLOW_UNITS": config}, clear=False):
            self.assertEqual(
                _configured_futures_research_symbols(), {"IMOEXF@FORTS"}
            )


if __name__ == "__main__":
    unittest.main()
