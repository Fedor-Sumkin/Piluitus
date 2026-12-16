# Futures diagnostic logging

All Futures runtime logs are written under `logs/futures/` (created automatically).
The directory is ignored by Git and should be included when collecting a diagnostic
archive for analysis. The separate PAPER account-state ledger remains in
`data/futures/paper_state.sqlite3` because it is durable simulator state, not a log.
Do not copy `.env`, JWTs, account credentials, or other secrets.

## Files

- `futures.log` — human-readable application, Finam connection, reconnect and error log.
  Rotation: 15 MiB per file, three backups.
- `research_000001.sqlite3`, `research_000002.sqlite3`, ... — durable research journal shards
  written by a dedicated background thread using a bounded queue and batched transactions.
  Each file is capped at 15 MiB; SQLite uses a bounded page count and DELETE journaling so
  an unbounded WAL sidecar is not created. Existing unsplit `research.sqlite3` files are
  migrated to numbered shards on the next clean startup, with row counts verified before
  the old file is removed.
- SQLite WAL/SHM sidecars may exist while the process is running. Stop the agent cleanly
  before copying the database so the writer can flush and close.

## Research journal tables

| Table | Contents |
|---|---|
| `market_events` | Normalized order-book levels and individual trades, event timestamps, exact Finam symbol, validation outcome, and processing latency. |
| `strategy_decisions` | Every Research observation, setup/direction, evidence, blockers, structure and order-flow metrics. |
| `paper_events` | PAPER start/stop, simulated fills and blocked outcomes, fees/slippage/latency where supplied by the execution report. |
| `system_metrics` | Periodic feed counters, queue depth, connection state, worker/thread counts and journal health. |
| `runtime_events` | Finam authentication, feed lifecycle, malformed/rejected events and runtime transitions. |

Indexes cover symbol/time, event type/time, decision status/time and metric component/time.
The default retention is 30 days. The queue is bounded (20,000 records by default); batch
size is 250 records and the flush interval is one second. Shards are chronological and
share the same schema; inspect them in numeric filename order. Queue overflow is counted and
exposed in the dashboard's diagnostic status. Logging is best-effort and must never block
the market-data event loop.

## Market-event freshness checks

Receive-time freshness (monotonic age from WebSocket ingress to consumer) and exchange-event
freshness are tracked separately. The production configuration enables exchange-time checks:

- order-book event time: maximum age 5 seconds;
- individual trade event time: maximum age 30 seconds;
- future-clock tolerance: 2 seconds.

Events with absent or invalid exchange timestamps, excessive age, or future timestamps beyond
the tolerance are rejected before Research state or PAPER can be mutated. Rejections are
persisted in `market_events` with their outcome; the dashboard/API exposes counters under
`research.exchange_time_validation`. These initial limits reflect the stale timestamps seen
in the December 16 diagnostic capture and should be re-evaluated from a fresh live capture.

## Collection and interpretation

1. Run the agent normally; the journal and market-data acquisition start automatically.
2. PAPER auto-start is enabled as a feature, but remains blocked while the PAPER policy,
   verified per-contract fees, execution/exit profiles, contract units or market readiness
   are incomplete. After those checks pass, it starts automatically once at least one selected
   contract has accumulated eight closed strategy bars (configurable).
3. The stop button halts PAPER and pauses automatic restart for the remainder of that process.
   A market-data disconnect disarms PAPER; after reconnect and a fresh strategy warm-up it may
   auto-start again.
4. Stop the agent cleanly before packaging `logs/futures/`.
5. Include the dashboard diagnostic status and the exact test interval with the archive.
6. A zero local-drop count only describes events received by this client; it cannot prove
   that the provider omitted no upstream events.

## Commission model

The configured Finam tariff is **Strateg**. Its broker commission is 0.01% of turnover
per execution (rate `0.0001`). The simulator calculates this separately for each actual fill:
`price × verified price_cost × filled contracts × 0.0001`.
Entry and exit executions are charged independently. A verified `price_cost` is required;
contracts without it cannot be PAPER-ready under a percentage-turnover tariff.

The `fees` map remains a separate, exact-symbol schedule for MOEX/exchange charges:
`round_trip_per_contract`, `execution_per_contract` and `exit_per_contract` represent that
fixed component only. No MOEX rate is inferred from the Finam tariff. Until the official
exchange charge for each selected contract is filled in, PAPER readiness remains blocked
and no profitability estimate is reported as net of all costs.

The portfolio headline balance is starting equity plus PnL from fully completed trade cycles.
Open-position mark-to-market and partial close fills do not change the headline balance/PnL;
open positions and completed trades are displayed in separate dashboard tables.

The journal redacts fields whose names indicate tokens, passwords, secrets, authorization
headers, API keys or private keys. It does not record broker credentials or send orders.
