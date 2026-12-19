# Futures development status

Updated: 2026-12-17  
Active branch: `futures`  
Purpose: dedicated Finam-only futures scalping agent with local PAPER execution; MOEX/ISS is not a Futures runtime dependency and LIVE order routing remains disabled.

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

- PAPER is a local simulator; broker order submission and routing to Finam remain disabled.
- PAPER starts automatically after market, contract, calendar, Order Flow, risk, ledger and strategy warm-up checks pass. The checked-in configuration enables this behavior; `auto_start_paper=false` disables it.
- The dashboard stop action pauses automatic restart for the rest of the current application run; restarting the process re-enters readiness checks.
- Unknown contract economics, tick/lot units, fees, margins, session data or stale market data must fail closed.
- The Futures runtime must not import or start the deferred Telegram/Redis integration.
- A green CI run does not replace a real Finam connectivity check or a continuous PAPER soak.

## Centralized Futures configuration

- `config/settings.json` is the tracked source of truth for non-secret Futures parameters. The ignored `config/settings.local.json` is available for machine-specific overrides such as an account selector; it is not committed. Ordinary environment variables do not override these JSON settings.
- The operator console binds to `127.0.0.1:5813` by default rather than all network interfaces. Local browser access is `http://127.0.0.1:5813`; cross-origin state-changing HTTP requests are rejected by the app middleware.
- The Futures app needs only `FINAM_TOKEN` in `.env`. Environment variables are reserved for secrets/tokens/passwords; non-secret tuning belongs in JSON. Finam uses the API token to issue a temporary JWT; a Finam personal-account password and Redis password are not required by the Futures runtime.
- `FUTURES_FINAM_DEMO=false` selects the production Finam account/data context. It does **not** enable live order routing: PAPER remains a local simulator and both broker-routing safety flags remain false.
- `FINAM_ACCOUNT_ID` is optional and empty by default. The runtime first discovers the authorized account IDs from token session details and selects only an unambiguous account matching the configured production/demo mode. Only when multiple eligible accounts cannot be resolved should an account ID be placed in the ignored `config/settings.local.json`, not in `.env`.
- The duplicate legacy `FINAM_DEMO` setting was removed. Compatibility consumers now derive their value from `FUTURES_FINAM_DEMO`, avoiding conflicting demo/production modes.
- `FUTURES_SESSIONS` is intentionally empty: exact per-contract trading calendars are fetched from Finam's asset-schedule endpoint during startup and refreshed automatically. Static calendars would become stale.
- `FUTURES_ORDER_FLOW_UNITS` is intentionally empty. Raw Finam order-book/trade sizes remain provider-native and unverified; provisional assumptions may be used for Research diagnostics only. They are never promoted to contract units for PAPER without `CONTROLLED_RECONCILIATION` evidence.
- The market-data queue enqueue timeout is now explicit at `queue_put_timeout_sec=1.0`. The unused `FINAM_METADATA_REQUEST_INTERVAL_SEC` setting was removed; the active catalog and session refresh periods are the explicit values under `FUTURES_MARKET_DATA`.

## Futures market-data reliability — package 1

Implementation commits:
- `55cab0b52e9a9b58b3a2e6e1477e91949f2f86b5` — exchange timestamp validation, PAPER freshness clamp and downstream parser-chain invalidation.
- `df1cbbd12afa844824905e79df54999f8fc4d440` — timestamp default test correction and recovery-state diagnostics.
- `40b0f5c6bbba20e5a9a3824c9770a971a467863e` — active Futures WebSocket resubscription recovery; legacy stream mixin restored unchanged.

Implemented invariants:
- Exchange timestamp validation is enabled by default; it can only be disabled by an explicit configuration override.
- Maximum exchange event age is clamped to the stricter PAPER receive-freshness window: 1.5 s for order-book events and 3.0 s for trade prints.
- When runtime rejects an ORDER_BOOK event for missing, invalid, future or stale exchange timestamp, or for non-recoverable normalized-data validation, the parser's reconstructed delta chain for the exact `SYMBOL@MIC` is invalidated.
- Deltas remain blocked until a fresh full provider snapshot arrives. Rejected chains are automatically resubscribed by the active `FuturesMarketDataManager`; the retry is rate-limited and preserves the exact MIC.
- The runtime journal and status expose invalidation and resubscription counts, last reasons and symbols still waiting for a full snapshot. A sent subscription is not treated as a broker acknowledgement.
- Intentional transient states (`CROSSED_BBO`, `EMPTY_SNAPSHOT`, `MISSING_BBO_SIDE`) retain their existing recovery behavior.
- Parser and runtime tests cover timestamp limits, invalidation, exact-symbol resubscription, delta blocking and recovery.

Verification:
- GitHub Actions run `50052738998` (#2161): **success** for both jobs.
- Full non-legacy regression: **1,113 passed, 27 legacy tests deselected, 1 warning, 91 subtests passed in 57.75 seconds**.
- Smoke suite: **361 passed, 779 deselected, 1 warning in 15.07 seconds**.
- Dependency consistency and Futures runtime compilation passed.
- GitHub Actions run `50074162533` (#2174), commit `9b074bf2d82577ac8ab0e2a6974b42a3d8ddc2b0`: **success** after restoring the standard workflow; smoke **389 passed, 767 deselected, 1 warning in 13.93 seconds**, and full regression correctly skipped.
- The active workflow runs both the Futures smoke lane and full non-legacy regression on pushes to `futures`; pull requests, manual dispatch and nightly runs also execute full regression.

Conditional completion: implementation and CI are green. Real connected-Finam feed health, broker-side delivery/acknowledgements and recovery after a rejected book still require operator verification on 18 December 2026 when local PC access is available.

## PAPER ↔ Finam account reconciliation — package 2

Implementation commits:
- `f9546757a02cb31ccfe23fbddbec85d256aee009` — Futures MIC scoping, strict `SYMBOL@MIC` validation, exclusion diagnostics and regression coverage.

Implemented invariants:
- The Finam account response includes open positions plus theoretical exposure from active unfilled orders; the adapter subtracts the remaining quantity of each recognized active Futures order before comparing positions.
- Only MICs in the configured Futures allowlist participate in reconciliation. Positions/orders from other explicit MICs (for example `MISX`) are excluded and separately counted; unknown order statuses in an excluded market cannot poison the Futures snapshot.
- A position/order without a full `SYMBOL@MIC` is never assigned a venue by inference; it makes the broker snapshot incomplete and blocks a trusted comparison.
- Runtime reports the active Futures MIC allowlist, excluded position/order counts and excluded MICs.
- Account discovery is single-account only. GetAccount/GetOrders are read under one JWT session, declared account identities must match, and stale/rotated sessions fail closed.
- The reconciliation path remains read-only: the local PAPER ledger is not repaired, broker orders are not submitted/cancelled, and only metadata/reason-code reconciliation history is persisted.

Verification:
- GitHub Actions run `50058300375` (#2163): **success** for both jobs.
- Full non-legacy regression: **1,118 passed, 27 legacy tests deselected, 1 warning, 91 subtests passed in 66.16 seconds**.
- Smoke suite: **364 passed, 781 deselected, 1 warning in 19.22 seconds**.
- Dependency consistency and Futures runtime compilation passed.
- The temporary push trigger for full regression has been removed. Normal pushes again run smoke only; full regression remains on PR, manual dispatch and nightly.

Conditional completion: code and CI are complete. A read-only check against the actual selected Finam account remains pending for 18 December 2026. Confirm that the broker returns exact MIC-qualified symbols and that the observed account composition matches the configured Futures scope.


## Contract metadata, trading sessions and execution economics — package 3

Implementation:
- Contract discovery is Finam-only and requires exact `SYMBOL@RTSX` identities. Finam `GetAsset` / `GetAssetParams` are the sole metadata source for the fields they actually expose: price step, price cost, contract size, expiry, tradability and account-specific initial margin. Missing or ambiguous fields remain unknown; no MOEX ISS/reference enrichment is permitted.
- Contract readiness blocks missing or conflicting price tick / tick value, variable tick bands without a verified price-cost conversion, quantity step, long/short initial margin, tradability, expiry or last-trade date. Entry economics applies the configured near-expiry exclusion window (five calendar days by default).
- No exchange-fee schedule is currently inferred or populated from an external exchange source. The Finam `Стратег` broker tariff alone does not prove that exchange fees are zero or included. PAPER remains blocked until the complete applicable fee model is explicitly confirmed and configured per contract.
- The user-provided Finam `Стратег` broker commission is `0.0001` (0.01%) of turnover in RUB. It is a broker-fee component, separate from any exchange fees. PAPER blocks when the verified price-cost conversion or complete applicable fee model is missing.
- Trading calendars are downloaded from authenticated Finam `GET /v1/assets/{symbol}/schedule` for each exact instrument. No generic MOEX hours are hardcoded. Only sessions explicitly marked `TRADE` can open the PAPER entry gate; `AUCTION`, `CLEARING` and unknown session types are excluded and counted in diagnostics. A missing session type or a response without a `TRADE` interval blocks that contract. The source timestamps must be timezone-aware and are normalized to `Europe/Moscow`.
- Entry pipeline and exit manager both resolve the exact contract calendar; unknown and closed windows do not produce simulated fills. Schedule refresh is periodic and stale Finam schedules are removed on refresh failure.

Exchange-calendar context:
- Trading sessions, including any weekend/special sessions, are accepted only from the exact contract's authenticated Finam schedule. No market-wide timetable or weekday/weekend assumption is copied into runtime constants.

Verification:
- Added regression coverage for mixed TRADE / non-TRADE schedules, absent session types, no-trade schedules and runtime exclusion diagnostics.
- GitHub Actions run `50064979360` (#2165), commit `8965de403489d1061e9f293de8f9b26029ecb991`: **success** for both jobs.
- Full non-legacy regression: **1,122 passed, 27 legacy tests deselected, 1 warning, 91 subtests passed in 75.70 seconds**.
- Smoke suite: **368 passed, 781 deselected, 1 warning in 15.66 seconds**.
- Dependency consistency and Futures runtime compilation passed.
- The temporary push trigger for full regression has been removed. Normal pushes again run smoke only; full regression remains on PR, manual dispatch and nightly.
- Actual live Finam schedule payloads, selected contract metadata, market-data unit semantics and the complete fee model still require operator verification. No live order route is enabled.

Conditional completion: implementation is complete once CI is green; live contract/session/fee acceptance remains pending the connected Finam check on 18 December 2026.


## Final PAPER readiness audit — package 4

Audit findings and fixes:
- The readiness builder computed whether an exit profile was accepted provisionally, but the reason-code gate checked only `exit_verified`. With `allow_provisional_profiles=true`, valid provisional exit assumptions were still blocked. The blocker now checks `exit_accepted`, matching the execution-profile policy: provisional profiles are accepted only with explicit opt-in and are visibly marked `PROVISIONAL_CALIBRATION` with a calibration-only warning.
- The earlier operator-only PAPER policy is superseded. The current runtime fallback and checked-in `config/settings.json` both enable `auto_start_paper`; it can be disabled explicitly in configuration. Automatic start remains blocked until every readiness gate and the strategy warm-up pass.
- `tests/test_futures_auto_paper.py` covers the strategy-history gate, automatic start after warm-up, policy blocking, operator pause, and the explicit disable switch. The complete module is included in the mandatory smoke suite.

Readiness audit:
- Config and risk settings validate at load time; enabled PAPER requires equity, per-trade and daily loss limits, margin cap, loss-streak and open-position limits.
- Each candidate must have exact MIC-bound contract readiness, fresh book and trades, explicit order-flow units, verified/exact exchange fee and broker price-cost conversion, a valid contract-specific Finam trade calendar, execution and exit assumptions, and an eligible selected market-data subscription.
- Unknown/stale market data, incomplete metadata, absent trade calendars, unverified economics, unaccepted assumptions, duplicate symbols and inconsistent PAPER ledger block readiness.
- PAPER requires a fresh connected feed and bounded market queue at start; every entry and exit resolves the contract session calendar. Worker recovery audits the ledger before replay.
- Process startup initially leaves the PAPER worker disarmed while the background task connects to Finam, starts the market feed and evaluates readiness. Once all required contract, calendar, Order Flow, risk, ledger and strategy warm-up checks pass, the task starts the local simulator automatically. `execution_routed` and `order_submission_enabled` remain false.
- The operator can stop PAPER from the dashboard; this is a deliberate pause that prevents automatic restart until the application process is restarted. The automatic-start setting can also be disabled in configuration.

CI:
- GitHub Actions run `50070381213` (#2169), commit `c1099f46d09090e5ad9338d485bd62f3b4f6c9dd`: **success** for both jobs.
- Full non-legacy regression: **1,124 passed, 27 legacy tests deselected, 1 warning, 91 subtests passed in 62.04 seconds**.
- Smoke suite: **370 passed, 781 deselected, 1 warning in 13.94 seconds**.
- Dependency consistency and Futures runtime compilation passed.
- The temporary push trigger for full regression has been removed. Normal pushes again run smoke only; full regression remains on PR, manual dispatch and nightly.
- Real connected Finam feed, account snapshot and contract/session/economics checks from packages 1–3 remain pending operator validation on 18 December 2026. A green local/CI readiness code audit is not evidence that these live checks occurred.

Conditional completion: final software readiness audit is complete once CI is green. Operational PAPER acceptance remains blocked until the operator verifies packages 1–3 on the connected Finam workstation and confirms at least one selected contract reaches `READY_FOR_EXPLICIT_START` with current market data. Before starting the PAPER soak, confirm the journal and state DB paths are writable and the initial portfolio is empty or intentionally initialized.


## Long-running PAPER soak — package 5 preparation

Implemented soak acceptance controls:
- Requires at least two unique selected `SYMBOL@MIC` contracts, a running local PAPER worker, connected real-time market feed, and a consistent PAPER ledger.
- Each five-second sample rechecks contract readiness (including contract metadata, fee/session policy and market-data readiness), per-symbol feed freshness, clean local consumer delivery counters, bounded queue depth, PAPER worker health and read-only routing state.
- The run fails closed on disconnect, sample gaps above 15 seconds, feed/queue loss, stale or rejected events, metadata/calendar/readiness degradation, ledger inconsistency, worker errors, diagnostic journal loss or sample persistence failure.
- Every sample is written to SQLite `system_metrics` as `FUTURES_PAPER_SOAK_SAMPLE`, including selected contract readiness, per-symbol health, queue/delivery counters, ledger audit and PAPER activity. The runtime verifies the journal is running, checks queue-drop/write-error counters and drains/validates accepted samples before retaining a `PASSED` result.
- Provider-side sequence gaps are explicitly reported as unavailable when Finam does not provide sequence identifiers; the soak validates the local WebSocket consumer path only.
- Default soak duration remains 2 hours, sample interval 5 seconds, maximum sample gap 15 seconds, minimum 2 selected contracts. Stopping early yields `STOPPED`, never `PASSED`.

Verification:
- Added regression coverage for repeated contract-readiness checks, non-selected/unready contract failures, sample journal persistence, journal-not-running refusal and journal enqueue/write integrity.
- GitHub Actions run `50073474522` (#2173), commit `e850fb3b6694d1da12bfcb2df1231e5b8e849fa5`: **success** for both jobs.
- Full non-legacy regression: **1,129 passed, 27 legacy tests deselected, 1 warning, 91 subtests passed in 54.73 seconds**.
- Smoke suite: **389 passed, 767 deselected, 1 warning in 39.02 seconds**.
- Dependency consistency and Futures runtime compilation passed.
- The temporary push trigger for full regression has been removed. Normal pushes again run smoke only; full regression remains on PR, manual dispatch and nightly.
- No long soak was run on test fixtures or synthetic feeds and no live Finam data is claimed. Start the operational soak only after packages 1–3 are validated on the connected workstation and the PAPER dashboard reports at least two selected contracts `READY_FOR_EXPLICIT_START` with clean live feed diagnostics.

Conditional completion: soak harness changes are ready after CI is green. The real two-hour PAPER soak and statistical acceptance remain pending operator execution on the connected Finam workstation.


## Next priorities

1. On 18 December 2026, verify package 1 against a live Finam feed: book/trade freshness, exact subscriptions and recovery after a stale/rejected book.
2. Verify package 2 with a read-only snapshot from the selected Finam account: exact `SYMBOL@MIC`, Futures allowlist, exclusion counts, mismatch history and proof that the PAPER ledger remains unchanged.
3. Verify package 3 on the connected Finam account: contract specs, `TRADE` schedule types, side-specific margin, market-data unit semantics and the complete fee model including the active `Стратег` tariff.
4. Review the final readiness status on the connected workstation; confirm one or more exact contracts reach `READY_FOR_EXPLICIT_START`, with no unreviewed blockers.
5. Run the operational two-hour PAPER soak only after the live feed/account/contract acceptance gates pass; review the persisted five-second samples, per-contract feed integrity, event-delivery, queue, worker and ledger diagnostics.


## Logging, operational dashboard and automatic PAPER — 17 December 2026

Implemented in this package:

- Human-readable TXT (logs/futures/futures.log) and structured JSONL (logs/futures/diagnostics.jsonl) contain operational lifecycle events, warnings and errors; routine SDK/WebSocket/HTTP chatter is filtered.
- SQLite (logs/futures/research_*.sqlite3) remains the structured research/statistics journal. It stores completed strategy observations, PAPER lifecycle/trade events, compact runtime metrics and detailed five-second soak samples.
- Accepted and rejected ORDER_BOOK/trade messages are coalesced by exact symbol, event type and outcome into compact 15-second diagnostic rows. Full depth arrays, raw event envelopes and credentials are not copied.
- Routine FUTURES_RUNTIME snapshots are compact health counters recorded once per 60 seconds. Five-second soak samples remain detailed because they are the long-run acceptance dataset.
- All new individual TXT, JSONL and SQLite journal files use a 10 MiB hard limit. Text/JSONL streams retain no more than nine rotated segments plus the active file; SQLite uses its bounded shard count/retention policy.

Dashboard:
- The main screen now shows live subsystem cards for Finam authorization, market feed, contract/economic readiness, strategy warm-up, Finam schedules, PAPER worker, ledger consistency, SQLite journal health and broker-order safety state.
- Each card exposes current state and relevant blocker/error summary; status refresh remains every five seconds.

Automatic PAPER:
- auto_start_paper defaults to true and is enabled in the supplied settings. Minimum warm-up is two selected strategy contracts, each with the strategy's required closed-bar history (currently eight closed bars).
- PAPER starts automatically only after exact contract identity/specification, economics, Finam TRADE calendar, selected order-flow mapping, fresh connected market data and ledger integrity all pass, followed by strategy warm-up. It remains a local simulator; broker order submission/routing remains false.
- The dashboard stop action pauses automatic PAPER restart for the remainder of the current application run. Restarting the process returns to automatic readiness checks; it does not restore an armed worker.

CI verification and operational validation are recorded after the package run below. Connected Finam/account validation and the real two-hour PAPER soak remain operator steps; no live data acceptance is claimed by this code change.

- Follow-up CI: run #2175 initially reported 387 smoke tests passed and two failures caused by test assertions that still required manual PAPER startup; those stale assertions were corrected. Run #2176 passed with 389 smoke tests, 768 deselected, one dependency warning; compile and dependency checks passed. Full regression was skipped by the standard push workflow.


## Hybrid logging and storage cap — implementation package, 17 December 2026

- Added human-readable TXT plus structured JSONL operational streams; both use the same event filter and secret redaction, and exclude debug-level and routine transport-library chatter.
- All new individual TXT, JSONL and SQLite research-journal files are capped at 10 MiB (10 × 1024 × 1024 bytes). TXT/JSONL retain the active file plus at most nine numbered segments.
- Hardened file rotation: a failed rollover or oversized record cannot cause a file to exceed its byte limit; the record is reported to the console instead.
- Generic research payloads omit raw depth/trade arrays and cap ordinary list histories. Legacy unsplit research DB migration compacts old market-event rows into 15-second summaries and verifies original row representation before removing the source.
- SQLite diagnostics report row counts and JSON payload bytes by table, actual total/largest shard bytes and any previously-created shards already larger than the new cap.
- Kept five-second soak samples and 60-second runtime metrics because they are essential statistical/operational records, not noise.

Verification:
- GitHub Actions run #2181 (run ID 50098915256), code commit 5b66afb3f051ae2bc44f50f43e6675e5e852867c: **success**.
- Futures smoke suite: **413 passed, 751 deselected, 1 warning in 22.87 seconds**. The full Futures research-journal test module, including legacy compaction, ran in this smoke suite.
- Dependency consistency (pip check) and compileall passed.
- The standard push workflow skips full regression; no full-regression result is claimed here.

Operational caveats:
- No local/connected Finam soak was run as part of this logging package.
- Previously generated SQLite shards above 10 MiB are not rewritten or deleted automatically. They are reported in journal status as oversized legacy shards; all newly created shards obey the 10 MiB cap.
- Live Finam checks and the actual two-hour PAPER soak remain separate workstation steps.

- No HTTP `/api/v1/futures/paper/start` endpoint is exposed. PAPER activation is controlled by automatic readiness/warm-up; the operator can stop it to pause automatic restart.


## Finam-only migration — 19 December 2026

- The Futures runtime no longer calls MOEX ISS, reads MOEX reference tables or enriches contracts with external exchange fee schedules. Finam is the only market-data, instrument-metadata and session-schedule provider.
- Removed the unreachable legacy MOEX/ISS enrichment block from `exchange/finam_asset_metadata.py`; contract discovery now returns the normalized Finam `GetAsset` / `GetAssetParams` result directly.
- Renamed the Finam session-type allowlist and policy identifier to Finam-native names. Exact provider labels remain allowlisted; auctions, clearing, closed and unknown phases remain excluded.
- Finam WebSocket `OrderBook` / `Trade` size units remain unverified. Raw values are retained for Research diagnostics only; PAPER requires controlled Finam-specific reconciliation.
- Broker commission `Стратег` (0.01% turnover) remains distinct from exchange fees. Since the complete fee model is not confirmed, PAPER readiness must remain blocked.


## Ledger consistency, exit attribution and Finam unit evidence — 19 December 2026

Implemented and verified on branch `futures`:

- PAPER account balance, open positions, reserved margin and optional session-risk inputs can now be read through one immutable SQLite snapshot. The pipeline, coordinator, portfolio risk calculation and runtime dashboard use the same snapshot rather than mixing reads from opposite sides of a concurrent fill.
- Position plus opening-fill cycle identity is reconstructed from the same SQLite transaction and is used by exit recovery.
- Completed exit PnL is attributed to the exact closing fill joined to its local PAPER order and contract. The exit manager no longer derives a trade's PnL from a global account-PnL delta, which could include another contract's concurrent close.
- Added a durable lookup index and schema audit for fill-to-order attribution; added concurrent-write, multi-contract PnL and crash-recovery regression cases.
- Removed the permissive legacy config shortcut that accepted `FINAM_SUPPORT` / `BROKER_EXPORT` or converted `unknown` to `lots`. Only an explicit `lots` mapping with `CONTROLLED_RECONCILIATION` is accepted; raw or provisional feed values remain Research-only.
- The CI-only asynchronous worker test now waits for observable worker completion rather than assuming Windows will schedule it within 10 ms. The production 5 ms execution-latency gate is unchanged.

Verification:
- CI #2330, run ID `50518621119`, commit `1170146ae0a63d433418c6b81a7d95a478ac903e`: **success** for both `fast-futures-checks` and `full-regression`.
- Smoke suite: **465 passed, 759 deselected**, 2 dependency warnings.
- Full non-legacy regression: **1,197 passed, 27 deselected, 91 subtests passed**, 2 dependency warnings.
- Dependency consistency and Futures runtime compilation passed.

Operational boundary unchanged: this CI result verifies code and tests, not the live Finam account, current contract metadata, exchange-fee schedule, volume-unit reconciliation or the real two-hour PAPER soak. Finam receives no PAPER orders; live routing remains disabled.


## Strict PAPER execution-report reconciliation and fee attribution — 19 December 2026

Implemented in the next code package:

- Every simulated fill now stores three separately auditable amounts: total fee, exchange fee and broker turnover commission. The fill is accepted only when the two components are finite, non-negative and sum exactly to the total.
- The market-depth and passive-limit simulators calculate the broker tariff component from the actual simulated fill price, verified Finam price-cost coefficient, fill quantity and the configured Strateg rate. The fixed exchange component remains a separate input from the exact-symbol verified exchange-fee schedule; it is never inferred as zero.
- Immutable execution-report payloads now carry fee-breakdown version 1 and both components for each fill. Recovery rejects legacy reports without that evidence instead of guessing how a historical total fee was split.
- Runtime's pre-recovery, post-recovery and periodic ledger audit now runs in strict mode: every persisted order must have an execution report, every report's fill sequence/quantity/average price/status must reconcile with the persisted fills, fee components must sum to each fill fee, and the aggregate fill fees must match the account fee total.
- The low-level audit API retains a non-strict compatibility mode for diagnostic fixtures; the production Futures runtime explicitly requests both strict checks. Existing legacy orders/reports without an auditable report or versioned fee split are not silently migrated and will block PAPER until archived/reconciled.

Finam readiness review:

- The official Strateg schedule confirms a 0.01% broker turnover commission and separately states that exchange commission is charged per contract. The exact exchange fee schedule is therefore still a mandatory, separate input; an empty FUTURES_PAPER.fees map must continue to block PAPER.
- Current Finam API reference describes trade_lot_size as the account-specific size used to form order quantities. The documented market-data schema describes OrderBook buy_size/sell_size and trade size, but does not state that those stream values use the same order-quantity units. No automatic mapping to CONTRACTS is justified.
- Authenticated per-contract metadata, margin, tradability, expiry and dated TRADE schedule still require a live refresh on the connected workstation. Code-only review does not certify the user's current account data or contract eligibility.

The above gates remain closed until the connected Finam diagnostics provide the required evidence. No long PAPER soak is started by this code package; Finam order routing remains disabled.

## Repository runtime-state hygiene — 20 December 2026

- Added explicit ignore rules for the durable local PAPER ledger and SQLite WAL/SHM/journal sidecars under `data/futures/`; these files are operational state and must never be committed.
- Expanded the repository hygiene regression to reject SQLite journal/WAL/SHM sidecars and common `.db` artifacts anywhere in the tracked tree, in addition to logs and existing SQLite files.
- The current branch tree contains no tracked `.venv/`, `logs/`, or PAPER database files; `test-logs/.gitkeep` is the only retained runtime-log placeholder.
- This is repository hygiene only. It does not modify contract readiness, feed units, fees, risk, execution, accounting or PAPER activation policy.

## Diagnostic writer liveness guard — 20 December 2026

- Research Journal now rejects new records when its writer thread has exited, instead of accepting data into a queue that can no longer be drained.
- Market-event aggregation follows the same liveness guard, preventing silent accumulation of undeliverable in-memory summaries.
- A second `start()` call after an unexpected writer exit now raises an explicit operational error rather than silently returning as if the journal were healthy.
- Added regression coverage for dead-writer writes, market-event aggregation, status reporting and restart refusal. This affects diagnostics only; trading execution and PAPER readiness are unchanged.
