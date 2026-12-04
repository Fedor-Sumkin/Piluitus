"""Architecture smoke tests for the Finam client components."""
from exchange.finam_client import FinamBrokerClient
from exchange.finam_market_stream import FinamMarketStreamMixin
from exchange.finam_order_book import FinamOrderBookMixin


def test_finam_client_uses_separate_stream_and_order_book_components() -> None:
    assert issubclass(FinamBrokerClient, FinamMarketStreamMixin)
    assert issubclass(FinamBrokerClient, FinamOrderBookMixin)
    assert callable(FinamBrokerClient.start_market_data_stream)
    assert callable(FinamBrokerClient._extract_order_book_updates)
