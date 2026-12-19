# Futures-only architecture audit

Audit date: 2026-12-15  
Audited branch: `futures`  
Audited head before cleanup: `b61024ddd2b2e46121c5085c2d78e9d4342ab83a`

## Scope

Reviewed the tracked repository tree, application entry points and lifecycle, Futures runtime imports, FastAPI routes, market-data manager, Finam client/component boundaries, configuration and environment template, PAPER portfolio ledger, tests, workflow, and legacy compatibility/storage surfaces.

## Confirmed architecture

- `futures_main.py` creates the dedicated FastAPI Futures application.
- `app.factory` owns the app lifecycle; `app.runtime` orchestrates Finam auth, catalog/session refresh, read-only market feed, research and manually armed PAPER.
- `app.market_data.FuturesMarketDataManager` owns the Futures WebSocket connection and bounded event queue.
- Shared WebSocket timestamp, keepalive, queue-coalescing and reconnect helpers live in `exchange.finam_stream_utils`; the Futures manager imports this neutral utility module directly.
- `FinamBrokerClient` no longer inherits the legacy `FinamMarketStreamMixin`; order-book and trade parsers remain in `FinamOrderBookMixin`.
- The Futures market-data manager uses exact Finam `SYMBOL@MIC` identities; it does not depend on the equity screener.
- The PAPER ledger is a separate durable SQLite implementation in `futures/portfolio_state.py`. It does not submit broker orders.
- The Finam account context is read-only for contract metadata. LIVE routing remains disabled.
- The root `main.py` and `finam_client.py` are small compatibility launch/import aliases, not the old stock application.
- Telegram modules and their Redis compatibility storage remain dormant for the future Telegram integration. The Futures runtime must not import or start them.

## Cleanup applied in this audit

- Removed the obsolete stock scalping strategy specification `SCALPING_STRATEGY_V1.md`.
- Removed the committed legacy AOF seed containing old equity/RAG scalping rules.
- Removed the empty, unused `trading_journal.json` runtime artifact.
- Removed unused `JOURNAL_FILE` constants from the Finam client and legacy stream module.
- Added ignore rules so these runtime artifacts cannot be accidentally recommitted.
- Added tests proving the Futures runtime import path does not load Telegram or legacy Redis storage, and that stock-only artifacts remain absent.
- Kept the Telegram source and Redis compatibility storage intentionally dormant; removing them would break the deferred Telegram subsystem and is not required by the Futures runtime.

## Findings and residual technical debt

### 1. Legacy Finam stream mixin

The Futures broker no longer inherits `FinamMarketStreamMixin`, and the Futures market-data manager no longer imports helpers from that legacy module. Shared transport-neutral helpers are extracted to `exchange/finam_stream_utils.py`; Futures parsing remains in `FinamOrderBookMixin`, and the dedicated WebSocket lifecycle is owned by `FuturesMarketDataManager`. The old mixin remains isolated as a compatibility module only; it is not part of the Futures runtime inheritance graph.

### 2. Dormant Telegram / Redis compatibility

`interface/tg_bot.py`, `interface/telegram_runtime.py`, `storage/db_manager.py`, and the root `db_manager.py` alias remain for the explicitly deferred Telegram feature. They are not imported by the Futures runtime. Redis is therefore not a runtime requirement for starting the Futures agent, although the dependency remains available for the dormant adapter and its tests.

### 3. Finam delivery observability

The local consumer can prove delivery integrity from WebSocket ingress to the Futures event consumer. Without provider sequence numbers, it cannot prove that the provider omitted no upstream events before the client received them. Do not describe zero local drops as proof of upstream completeness.

### 4. Session refresh safety

A failed Finam schedule refresh now invalidates any prior Finam-sourced profile for that symbol. A timeout or provider error therefore cannot leave an expired schedule looking verified; readiness fails closed until a fresh exact-symbol schedule is loaded.

### 5. Runtime acceptance still requires live observation

CI validates deterministic behavior, not provider availability. The deployed agent still requires a real Finam run confirming successful exact-symbol session-calendar loads, fresh book/trade data, and a stable feed. PAPER must remain disabled until verified contract economics, fee profiles, session calendars, selected-contract readiness and execution/exit policy are all present.

## Safety invariants

- PAPER is disabled by default and starts only by explicit operator action.
- PAPER execution is local simulation only; no Finam order endpoint is used for fills.
- Unknown fees, contract multipliers, tick values, margin or session data fail closed.
- The Futures runtime does not require Telegram credentials or Redis.
- Do not infer contract MIC, lot size, volume multiplier, fee schedule or tick value from stock defaults.

## Verification baseline before this audit cleanup

- Branch head: `b61024ddd2b2e46121c5085c2d78e9d4342ab83a`
- GitHub Actions run `49582915073`: success
- `1107 passed, 1 warning, 91 subtests passed`

The cleanup commit and its CI result are recorded in the subsequent audit update.


## Final pre-PAPER code audit — 17 December 2026

Audit scope: Futures branch head `368e1372e3202f0241770016a4c4ce1acbf96e9a`; application entry point, Finam client boundaries, market-data parser, runtime imports, core Futures modules, central configuration and CI selectors.

Cleanup and hardening applied:
- Changed the default web bind from `0.0.0.0` to `127.0.0.1`; the operator console is local-only by default.
- Added HTTP middleware that rejects cross-site and mismatched-Origin state-changing requests.
- Added smoke coverage for the Origin guard, loopback configuration and the invariant that importing the Futures runtime does not load the dormant `exchange.finam_market_stream` module.

Intentionally retained:
- The old `FinamMarketStreamMixin` source remains an isolated compatibility module. `FinamBrokerClient` does not inherit it; the Futures stream lifecycle is owned by `FuturesMarketDataManager` and the Futures runtime import path does not load the old mixin.
- Telegram/Redis compatibility modules and their dependencies remain dormant for the deferred Telegram integration; they are not required to start the Futures-only app.
- No contract volume multiplier, tick value, execution profile or trading calendar was made more permissive or guessed during this cleanup.

Verification limits:
- The push CI workflow runs the mandatory Futures smoke lane. The full non-legacy regression is configured for workflow dispatch, pull requests and nightly runs; it is not part of ordinary push CI.
- A green smoke run does not replace a connected Finam session check or the continuous PAPER soak.

- Follow-up cleanup removed the stale `JOURNAL_FILE` constant, three duplicate literal `symbol` keys in order-book event dictionaries and unused imports from the active Finam/Futures modules. No parser calculations, subscription behavior, contract conversions or PAPER execution rules changed.

- Removed dormant stock-era `get_portfolio`/`get_securities`, the fail-closed `place_order` stub and `market_close_all_positions` from the active Futures Finam client. The client now exposes read-only data/account functionality only; boundary smoke tests assert these order/stock methods are absent.
- Removed the HTTP manual PAPER start route. A process cannot bypass strategy warm-up through the operator API; automatic startup remains the supported activation path.

- Full-regression test failures exposed three stale test/config consumers still reading non-secret account IDs, WebSocket heartbeat tuning and Order Flow unit maps from environment variables. Updated them to read or patch the central JSON settings contract. The dormant stream compatibility helper now reads typed `FUTURES_ORDER_FLOW_UNITS` rather than the removed JSON-string environment key.


## Follow-up — PAPER commission readiness

- The configured `FUTURES_PAPER.fees` map is not auto-populated from an external exchange source. Finam `GetAsset` / `GetAssetParams` do not establish the complete exchange-fee schedule required for PAPER.
- An empty map is now treated as a pre-refresh/incomplete readiness state rather than a malformed PAPER policy. This does **not** make fees optional: `fee_for(symbol)`, sizing and execution still reject every contract without a verified RUB schedule.
- The user-provided Finam `Стратег` broker turnover tariff remains a separate 0.01% component. It does not prove exchange fees are zero or included; missing fee components continue to block PAPER.
- Added policy, readiness and contract-refresh regression coverage ensuring no external exchange-fee schedule is invented and missing fee components fail closed.


## Follow-up — Order Flow unit mapping safety

- Runtime may retain provisional/raw Finam book/trade quantities for read-only Research diagnostics, but they are not verified contract units and cannot authorize PAPER orders.
- Added `FUTURES_PAPER.allow_provisional_market_data_units_for_paper`, default `false`. A provisional mapping now blocks that contract from PAPER readiness with `PROVISIONAL_ORDER_FLOW_UNITS_NOT_ALLOWED_FOR_PAPER`; Research can still collect shadow/diagnostic data.
- The PAPER readiness path accepts only `CONTROLLED_RECONCILIATION` evidence. A provisional 1:1 assumption is never sufficient to authorize PAPER, even if it is enabled for Research diagnostics.
- Added readiness tests for default blocking and explicit calibration opt-in.


## Follow-up — event-driven PAPER entry latency

- Configured per-contract entry latency is now a real event-driven delay. The worker stages the signal without blocking the WebSocket consumer and waits for a new valid order-book snapshot received at or after the configured deadline.
- The delayed entry is cancelled if the research signal ceases to be READY, its setup/direction changes, the position manager blocks entry, or no post-deadline book arrives within the bounded wait. Execution revalidates the latest book's freshness, contract, tick grid, fees and risk gates.
- Execution reports distinguish measured `latency_ms` from configured `configured_latency_ms`. Both values are persisted for ledger recovery and surfaced in the worker's last result.
- This change models **entry latency** only. The exit manager still evaluates and executes on the current accepted book; delayed protective exits remain a separate required improvement before PAPER performance can be considered execution-calibrated.
- No blocking sleep or wait is used in the market-data event handler.

## Follow-up — PAPER entry latency signal freshness

- Fixed delayed entry processing to execute against the latest post-deadline Research observation, not the stale observation captured when the latency timer began. The original signal timestamp and configured latency remain attached to the candidate.
- When a signal remains SHADOW_READY but its setup/direction changes during the latency window, the previous pending entry is cancelled and the changed setup is allowed to start a new latency window. This avoids leaving the symbol stuck behind the old ready latch.
- Added regression coverage for post-latency observation freshness and changed-scenario re-arming.
- This does not yet add modeled latency to protective exits; exit latency remains a separately tracked execution-model limitation.

## Follow-up — raw feed reconciliation evidence

- Raw-volume diagnostics now retain the provider event timestamp, timestamp field, available sequence identifier and trade ID beside each quantity sample. Local receive time remains stored separately, so a provider timestamp is never confused with the local capture clock.
- Provider metadata coverage counters are exposed per contract/feed type. Existing SQLite diagnostic rows remain readable through backward-compatible defaults.
- Validated raw events are recorded before Research unit validation. This allows calibration evidence to accumulate for a contract whose Order Flow unit mapping is not yet configured or is deliberately rejected.
- Raw quantities remain labelled UNVERIFIED_RAW_PROVIDER_UNITS; automatic unit inference remains disabled and PAPER remains blocked for provisional mappings.
- Added tests for provider-field preservation and diagnostic capture when Research rejects a feed event.

## Follow-up — PAPER exit latency and execution costs

- Position exits now use the same per-contract execution profile as entries: configured latency, adverse-selection ticks and slippage ticks per side.
- A triggered stop, target, adaptive exit or partial-profit exit is persisted as a pending local intent. It is simulated only after a fresh book whose receive time is at or beyond the latency deadline arrives; elapsed wall time alone never creates a fill.
- Pending latency intent survives restart, but its monotonic deadline is re-based to the new process generation and a fresh post-restart book is required before execution.
- Exit execution reports retain configured and observed latency plus adverse-selection and slippage inputs.
- Added regression tests for no fill on a pre-deadline book, post-deadline execution costs, and safe restart recovery.

## Follow-up — regression corrections for delayed PAPER exits

- Execution profile validation accepts fractional slippage ticks (the simulator rounds these upward conservatively); adverse-selection ticks remain integral.
- Runtime integration coverage now checks that partial and final exits remain pending until a post-deadline book arrives, then commit fills against that new book.
- Worker scenario-change coverage now uses a monotonic test clock that advances consistently with provider receive timestamps.
- Added a policy regression test ensuring fractional adverse-selection values remain rejected.

## Follow-up — deterministic clocks in regression fixtures

- Corrected the scenario-change latency test to advance its mocked monotonic clock only in that test (the previous edit had updated a neighboring test fixture instead).
- The manual start/disconnect integration test now spaces its consecutive synthetic book receive timestamps so they remain strictly increasing on Windows CI runners, matching the production feed clock contract.
- The event-acceptance assertion includes runtime diagnostics on failure, without relaxing any event validation or PAPER safety gate.


## Finam-only migration — 19 December 2026

- Removed the unreachable legacy MOEX ISS/reference enrichment block from `exchange/finam_asset_metadata.py`. The active discovery path normalizes Finam `GetAsset` and `GetAssetParams` directly; no MOEX variables, fee fields or reference lookups remain in the function.
- Removed MOEX-specific naming from the Finam session calendar. Finam exact-symbol schedule payloads remain the sole source of dated trading intervals; unknown session labels fail closed.
- The user-provided `Стратег` 0.01% broker tariff is not treated as an exchange-fee schedule. No exchange fee is assumed to be zero. PAPER remains blocked until all applicable fee components are verified.
- Finam WebSocket book/trade volume semantics remain raw/provisional for Research. Only controlled Finam-specific reconciliation can verify the conversion to contract quantities for PAPER.
- The `futures` branch CI smoke workflow is green at `31ab4327`; subsequent migration commits require their own CI result. Full regression was skipped on the prior push run.
