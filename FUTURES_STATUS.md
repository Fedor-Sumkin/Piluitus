# Futures development status

Updated: 2026-12-17  
Active branch: `futures`  
Purpose: dedicated Finam/MOEX futures scalping agent with local PAPER execution; LIVE order routing remains disabled.

## Verified baseline

- Commit `771e38d964bb91dc29a62b5f5befd4fcd787f8b6`: aligned unit-evidence error codes and tests with the guarded manual PAPER configuration.
- GitHub Actions run `50041400355` (#2153): **success**.
- Baseline before test-taxonomy changes: **1,136 passed, 1 warning, 91 subtests passed in 58.81 seconds**.
- GitHub Actions run `50043433077` (#2154): first smoke design **success**, 755 passed, 381 deselected, 34 subtests passed in 42.13 seconds; this selection was superseded because it was too broad.
- GitHub Actions run `50043937135` (#2155), commit `bb58a44b2372fe6f60e9c43c255f516325ebbdff`: narrowed smoke **success**, **356 passed, 780 deselected, 1 warning in 20.80 seconds**. This is approximately 65% faster than the previous full pytest baseline by test-step duration.
- GitHub Actions run `50045213402` (#2156), commit `068027e1dcbd0af817373d3cda0d9d23ed9a54cd`: **full non-legacy regression success**, **1,109 passed, 27 legacy tests deselected, 1 warning, 91 subtests passed in 68.09 seconds**. The smoke job in the same run also succeeded.
- Full-regression duration report: longest test calls were SQLite journal migration (1.61 s), journal rotation (1.51 s) and market-feed reconnect/subscription replay (1.13 s); no test call exceeded 2 seconds.
- The full regression was explicitly triggered once by temporarily enabling it for a push; the temporary condition is now being removed so normal pushes return to smoke-only CI.
- Repository inventory on `futures`: **65 Python test modules**.
- 41 modules use the `test_futures_*` prefix. Finam-specific tests overlap with that set.
- No test module is explicitly named for stock scalping. Historical equity tickers occur in generic compatibility fixtures; those alone do not make a test a stock-strategy test.

## Test suite policy

The test suite is split by purpose, not by an arbitrary target count.

| Marker | Meaning |
|---|---|
| `futures` | Futures domain, contract and strategy behavior |
| `finam` | Finam transport, metadata, parser and connectivity |
| `paper` | Local PAPER lifecycle, execution, ledger and risk |
| `integration` | Cross-component runtime lifecycle |
| `infrastructure` | Shared configuration, logging and application infrastructure |
| `smoke` | High-signal checks run after each push |
| `telegram` | Deferred Telegram integration compatibility |
| `legacy` | Dormant stock-era, Redis or Telegram compatibility |

### Current legacy quarantine

The following tests are kept in the repository but excluded from the default Futures CI baseline because they cover the dormant Redis/Telegram compatibility layer rather than the current SQLite Futures PAPER path:

- `tests/test_db_paper_position_restore.py`
- `tests/test_paper_session_archive.py`
- `tests/test_paper_session_reset_safety.py`
- `tests/test_storage_aof.py`
- `tests/test_telegram_paper_controls.py`
- `tests/test_telegram_runtime_retry.py`
- `tests/test_trade_journal_integrity.py`

One equity-only compatibility test in `tests/test_finam_order_book_parser_diagnostics.py` is also marked `legacy`. The remaining Finam parser tests are retained because they cover exact MIC handling, snapshot recovery and feed safety used by the Futures contour.

Legacy tests are not deleted. Run them explicitly with:

```bash
python -m pytest -q -m legacy
```

## CI execution policy

- Push to `futures`: focused smoke tests, dependency consistency and Python compilation.
- Pull request to `master` or `futures`: complete non-legacy regression suite.
- Manual workflow dispatch: complete non-legacy regression suite.
- Nightly schedule: complete non-legacy regression suite against the `futures` branch.
- Newer runs cancel older in-progress runs for the same workflow/ref to avoid a backlog of obsolete CI jobs.
- Documentation-only changes do not start CI.

Commands:

```bash
# Fast high-signal suite
python -m pytest -q -m "smoke and not legacy" --durations=15

# Full Futures/Finam regression suite
python -m pytest -q -m "not legacy" --durations=25

# Optional dormant compatibility suite
python -m pytest -q -m legacy
```

The smoke selector uses whole small critical modules plus selected high-risk cases from large runtime, market-data and ledger modules. Its source is `tests/conftest.py`; registered markers live in `pytest.ini`. Full regression remains the acceptance gate before merging and before PAPER soak testing.

## Safety invariants

- PAPER is a local simulator and never routes orders to Finam.
- PAPER does not auto-start; the operator must explicitly start it.
- Unknown contract economics, tick/lot units, fees, margins, session data or stale market data must fail closed.
- The Futures runtime must not import or start the deferred Telegram/Redis integration.
- A green CI run does not replace a real Finam connectivity check or a continuous PAPER soak.

## Next priorities

1. Run the complete non-legacy regression suite on a PR or manual workflow dispatch; record its duration report. The last full run before the taxonomy changes was green.
2. Review the duration report; move genuinely slow external/integration scenarios to a dedicated slow lane only where deterministic smoke coverage remains.
3. Revisit the quarantined compatibility suite only when Telegram/Redis integration is resumed or its legacy code is removed.
4. Continue Futures market-data reliability, portfolio reconciliation and PAPER acceptance work.
