"""Architecture smoke tests for the Finam client components."""
from exchange.finam_client import FinamBrokerClient
from exchange.finam_market_stream import FinamMarketStreamMixin
from exchange.finam_order_book import FinamOrderBookMixin
from exchange.finam_asset_metadata import FinamAssetMetadataMixin


def test_finam_client_uses_separate_stream_and_order_book_components() -> None:
    assert not issubclass(FinamBrokerClient, FinamMarketStreamMixin)
    assert issubclass(FinamBrokerClient, FinamOrderBookMixin)
    assert issubclass(FinamBrokerClient, FinamAssetMetadataMixin)
    assert callable(FinamBrokerClient.get_asset_params)
    assert callable(FinamBrokerClient.get_historical_m1_bars)
    assert callable(FinamBrokerClient.get_asset_schedule)
    assert not hasattr(FinamBrokerClient, "start_market_data_stream")
    assert not hasattr(FinamBrokerClient, "place_order")
    assert not hasattr(FinamBrokerClient, "market_close_all_positions")
    assert not hasattr(FinamBrokerClient, "get_portfolio")
    assert not hasattr(FinamBrokerClient, "get_securities")
    assert callable(FinamBrokerClient._extract_order_book_updates)

# Temporary no-behavior-change diff to run the full non-legacy regression before PAPER testing.
