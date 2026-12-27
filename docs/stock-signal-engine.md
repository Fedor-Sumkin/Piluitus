# Deterministic stock Signal Engine

## Runtime contract

Stock candidate evaluation is performed locally by the deterministic pipeline:

1. Finam supplies quotes, trades, order-book events and historical M1 bars.
2. The screener/funnel selects a bounded active cohort and derives local market evidence.
3. The PRE-SIGNAL gate checks evidence freshness, direction, M1 structure, market-data quality and analytical trading costs.
4. `strategy.signal_engine.evaluate_stock_signal()` applies the mathematical scoring and eligibility rules.
5. The result remains non-executable (`authorization = SHADOW_ONLY`). Separate post-signal checks, PAPER entry-quality checks, risk limits, sizing, session checks and execution reconciliation remain mandatory.
6. Only the execution layer records PAPER fills and updates the position journal.

The signal score is a strategy diagnostic, not a probability or confidence estimate. The deterministic evaluator does not call an external model, vLLM, Ollama or a local model server. Those systems are not runtime dependencies.

## Configuration boundaries

PRE-SIGNAL parameters in `settings.toml` control candidate analysis only:

- `PRE_SIGNAL_ANALYSIS_MAX_COST_TO_ATR_RATIO`
- `PRE_SIGNAL_ANALYSIS_MAX_SPREAD_TO_ATR_RATIO`
- `PRE_SIGNAL_ANALYSIS_MIN_VOLUME_SPIKE`
- `PRE_SIGNAL_MIN_KNOWN_TRADES_30S`
- `PRE_SIGNAL_MAX_OPPOSING_FLOW_IMBALANCE`

These analytical ceilings do not authorize order execution. Final execution limits and all risk controls remain separate; no limit was relaxed by the PRE-SIGNAL rename.

## Retired integrations

The news parser, RSS status indicator, RAG runtime status, RAG Redis read/write methods and the scripts that regenerated/merged RAG JSON have been removed from the active stock application. They did not participate in the deterministic signal path.

The JSON/TXT files in `data/knowledge/` are retained as archived reference material. The trading runtime does not load them. Historical `llm_*` attribution fields in persisted shadow records are compatibility data only and do not imply an active model dependency.

## Safety invariants

- PAPER remains the committed default.
- Signal-engine eligibility never authorizes execution on its own.
- Final BBO freshness, fee/slippage completeness, market-session, sizing, portfolio-risk and reconciliation gates remain independent.
- LIVE order routing remains prohibited by the current project safeguards.
