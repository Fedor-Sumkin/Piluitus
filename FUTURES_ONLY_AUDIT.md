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

`exchange/finam_market_stream.py` still contains the historical `FinamMarketStreamMixin.start_market_data_stream` orchestration and equity-shaped subscription settings. The current Futures runtime does not call that orchestration: it uses `app.market_data.FuturesMarketDataManager` and imports only shared transport/parser helpers. The mixin remains attached to `FinamBrokerClient` for compatibility and parser functionality. A complete extraction into a parser-only component is a separate high-risk refactor; it should be done with dedicated behavior-parity tests rather than deleting the mixin wholesale.

### 2. Dormant Telegram / Redis compatibility

`interface/tg_bot.py`, `interface/telegram_runtime.py`, `storage/db_manager.py`, and the root `db_manager.py` alias remain for the explicitly deferred Telegram feature. They are not imported by the Futures runtime. Redis is therefore not a runtime requirement for starting the Futures agent, although the dependency remains available for the dormant adapter and its tests.

### 3. Finam delivery observability

The local consumer can prove delivery integrity from WebSocket ingress to the Futures event consumer. Without provider sequence numbers, it cannot prove that the provider omitted no upstream events before the client received them. Do not describe zero local drops as proof of upstream completeness.

### 4. Runtime acceptance still requires live observation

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
