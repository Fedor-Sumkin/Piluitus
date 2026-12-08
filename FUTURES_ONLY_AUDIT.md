# Futures-only architecture audit

Audit date: 2026-12-08  
Audited branch: `futures`  
Audited head: `265538cb9433306d66ebb6aa6225e20a9c8c0606`

## Objective

Reduce the application to one futures-scalping agent and one-page web UI while preserving Finam authentication, JWT refresh, market-data transport, contract metadata, Futures research, risk controls and the local PAPER simulator. Telegram code is retained but must not be required for startup or trading while it is deferred.

No LIVE trading or broker order submission is part of this cleanup.

## Findings

### 1. Application entry point is still the old equity application

- `main.py` is approximately 5,373 lines and imports both the equity pipeline and the newer `futures/*` pipeline.
- Equity-only imports include the legacy screener, equity scalping strategy, equity execution engine, equity risk manager, equity candidate recovery, equity BBO replay/reconciliation, news and Telegram runtime.
- The same module owns both `equities` and `futures` runtime flags, the equity `MarketWorker`, the Finam bridge, all HTTP routes and the WebSocket dashboard.
- `process_market_event` sends Finam events into Futures Research, then also routes trade/book/quote events through the equity screener whenever the equities runtime is enabled.
- `lifespan` constructs the legacy equity worker and starts shared background services. Telegram polling is currently started automatically when a bot is configured.

**Conclusion:** the central monolith is the main source of architectural coupling. The Futures code is not yet the actual application core.

### 2. Futures market-data activation is coupled to an equity-shaped subscription path

- Finam connection/JWT and WebSocket reconnect logic live in `exchange/finam_client.py` and `exchange/finam_market_stream.py`; these are worth preserving.
- Initial subscriptions are assembled from the equity `TICKERS_TO_TRADE` plus the Futures order-flow unit map.
- Bare subscription symbols are normalized to `@MISX`, which is appropriate only for the old equity universe and must not be used to infer a futures MIC.
- Futures subscriptions are added separately only when exact Finam symbols are present in `PILUITUS_FUTURES_ORDER_FLOW_UNITS_JSON`. Research itself also remains disabled without verified per-contract unit mappings.
- The stream's dynamic Top-N selection and several subscription-retention rules are tied to the equity screener.

**Conclusion:** preserve the transport/parser/reconnect/resync machinery, but replace equity Top-N subscription ownership with a Futures contract-universe/subscription manager that uses exact Finam symbols and explicit unit metadata.

### 3. Web UI is still two applications

- `/` serves `interface/templates/index.html`, the old equity dashboard with equities/futures runtime controls and a link to Futures.
- `/futures` serves `interface/templates/futures.html`, a separate Futures diagnostics page.
- `/maintenance` serves an equity-oriented PAPER maintenance page.
- The Futures page already contains useful contract discovery, readiness, Research, Finam read-only account, broker audit and PAPER controls, but it is a separate page and currently exposes diagnostic JSON rather than a concise operator dashboard.

**Conclusion:** make the Futures page the only page at `/`. Consolidate only Futures status and operator controls there. Remove equity dashboard and equity PAPER maintenance routes after their dependencies are replaced or proven unused.

### 4. Futures domain modules form a separable core

Keep and audit as the Futures domain:
- contract models, registry and metadata adapters;
- MOEX ISS and reviewed exchange references;
- session calendar and contract readiness;
- order-book/trade normalization and order-flow features;
- market structure, scenarios, Research and forward outcomes;
- Futures economics, position sizing, risk and PAPER gates;
- depth-based PAPER execution, durable ledger, portfolio state and reconciliation;
- Futures PAPER operator control, worker, exit manager and diagnostics.

These modules must remain isolated from equity lots, equity price/volume assumptions and the old equity execution engine.

### 5. Shared services to preserve, but decouple

- Finam authentication, JWT/session details, account-context resolution, REST client, WebSocket lifecycle, event parsing, BBO/depth reconstruction and asset metadata.
- Central configuration loading, secret handling, logging, diagnostics and persistent storage where Futures still uses them.
- AI/LLM infrastructure only if the Futures strategy actually calls it; deterministic Futures scenario analysis must remain usable without Telegram or the equity AI candidate pipeline.
- Telegram source files and settings may remain in the repository, but no Telegram import, polling task or credential should be required to start the Futures agent.

### 6. Equity-only legacy areas requiring dependency proof before deletion

Likely removable after import/reference and test checks:
- equity screener/funnel, stock ticker and lot-size universe;
- equity signal guards, equity scalping strategy and equity candidate recovery;
- equity market worker, equity execution and equity risk path;
- equity dashboard, equity maintenance page and equity-only endpoints;
- stock-specific news/RAG candidate pipeline and stock-only replay/calibration code;
- tests that exclusively assert removed equity behavior.

Do not delete shared Finam transport, generic logging/config/storage or Telegram source merely because those files were originally introduced for the equity application.

### 7. Repository integration risk

The `futures` branch is substantially divergent from `master` (2,208 commits ahead and 35 behind at audit time). The comparison also includes a large amount of virtual-environment file removal noise. Do not merge `master` as part of this cleanup. Keep the work based on the audited `futures` head and preserve its history.

## Target architecture

```text
main.py                         # tiny compatibility launcher
app/
  factory.py                    # FastAPI app and lifecycle
  lifespan.py                   # explicit start/stop of Futures services
  routes.py                     # Futures-only API
  runtime.py                    # Futures runtime orchestration
interface/
  templates/
    index.html                  # one-page Futures operator dashboard
exchange/
  finam_client.py               # auth, JWT, REST, WebSocket, market data
  finam_market_stream.py        # transport only; no equity screener policy
  finam_order_book.py           # provider payload normalization
  finam_asset_metadata.py       # catalog and contract metadata
futures/                        # Futures domain, Research, risk and PAPER
config/
  settings.json                 # non-secret Futures/runtime configuration
  settings.local.json           # local overrides, ignored by Git
.env                            # credentials/tokens only
telegram/ or existing interface Telegram modules
                                # retained, dormant until explicitly enabled
tests/
  test_futures_*.py
  test_finam_*.py
  test_app_*.py
```

The exact package boundaries may be adjusted to existing stable imports; the behavioral boundary is mandatory.

## Implementation sequence

### Stage 1 — Isolate a Futures application without deleting domain logic
- Create a dedicated Futures app factory and lifecycle.
- Make `python main.py` launch the new app for compatibility.
- Start only Finam auth/market-data and Futures Research services.
- Remove equity runtime flags and the equity MarketWorker from the new runtime path.
- Keep Telegram code installed but dormant; no polling at startup.
- Route `/` to the single Futures dashboard.

### Stage 2 — Replace equity-shaped market-data orchestration
- Build subscriptions from the Futures contract registry / explicitly configured Finam contract IDs.
- Never append `@MISX` to an unqualified Futures symbol.
- Keep exact MIC and contract identity on every event.
- Separate Futures order-book and trade subscriptions from equity Top-N logic.
- Add tests for futures-only subscriptions, reconnect, BBO resync and unit conversion.

### Stage 3 — Reduce UI and API to Futures
- Consolidate Research, contract discovery/readiness, Finam connection, PAPER state, positions, diagnostics and logs on one page.
- Keep controls explicit and fail-closed.
- Remove equity routes, websocket messages and maintenance controls.
- Do not expose a LIVE order path.

### Stage 4 — Remove proven equity-only code and settings
- Use import graph, route references and test coverage to identify unreachable stock modules.
- Delete only code with no Futures/shared dependency.
- Remove stock tickers, equity lot tables and equity-only configuration.
- Keep Finam connection, generic logging/storage and Telegram source dormant.

### Stage 5 — Verification
- Run the full test suite after each stage.
- Add a clean-start smoke test with no Telegram token and no equity settings.
- Verify JWT acquisition, Finam WebSocket handshake/reconnect, futures-only subscriptions and contract refresh.
- Verify dashboard and API endpoints.
- Verify PAPER remains DISARMED by default and cannot start without verified contract metadata, fees, execution/exit profiles, sessions and fresh books.
- Verify no code path submits/cancels broker orders.
- Do not begin PAPER statistics collection until the above checks pass.

## Acceptance criteria

1. One page at `/`; no equity dashboard or equity runtime controls.
2. App starts without Telegram credentials and does not start Telegram polling.
3. Finam authentication/JWT and market-data connection remain operational.
4. Only explicit Futures contracts are subscribed; no default `@MISX` inference.
5. Futures Research and diagnostics run independently of the equity screener.
6. Futures PAPER stays safely disarmed and fail-closed until all contract/economics/session inputs are verified.
7. No equity scalping strategy, equity execution or stock-specific signal pipeline is imported by the application runtime.
8. Tests and clean-start smoke checks pass.
