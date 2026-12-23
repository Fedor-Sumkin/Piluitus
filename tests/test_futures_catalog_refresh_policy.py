from app.runtime import _should_defer_futures_catalog_refresh


def test_catalog_refresh_is_deferred_during_websocket_reconnect():
    assert _should_defer_futures_catalog_refresh("RECONNECTING")
    assert _should_defer_futures_catalog_refresh("reconnecting")


def test_catalog_refresh_is_not_deferred_when_feed_is_not_reconnecting():
    for state in ("RUNNING", "STARTING", "STOPPED", "FAILED", "NOT_STARTED", None, ""):
        assert not _should_defer_futures_catalog_refresh(state)
