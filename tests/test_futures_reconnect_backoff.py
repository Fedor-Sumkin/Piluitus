from app.market_data import _next_reconnect_backoff_sec


def test_short_lived_connection_increases_backoff_exponentially():
    assert _next_reconnect_backoff_sec(1.0, 2.0) == 2.0
    assert _next_reconnect_backoff_sec(2.0, 12.0) == 4.0


def test_stable_connection_resets_backoff():
    assert _next_reconnect_backoff_sec(30.0, 30.0) == 1.0
    assert _next_reconnect_backoff_sec(16.0, 45.0) == 1.0


def test_reconnect_backoff_is_capped():
    assert _next_reconnect_backoff_sec(30.0, 1.0) == 30.0
    assert _next_reconnect_backoff_sec(20.0, None) == 30.0


def test_handshake_failure_without_established_session_increases_backoff():
    assert _next_reconnect_backoff_sec(1.0, None) == 2.0


def test_connection_duration_excludes_retry_wait():
    from app.market_data import _connection_duration_sec

    # The caller captures 12.0 at disconnect; a later 30-second retry wait
    # must not be included in the established socket lifetime.
    assert _connection_duration_sec(10.0, 12.0) == 2.0


def test_connection_duration_handles_missing_or_invalid_start():
    from app.market_data import _connection_duration_sec

    assert _connection_duration_sec(None, 12.0) is None
    assert _connection_duration_sec(float("nan"), 12.0) is None

