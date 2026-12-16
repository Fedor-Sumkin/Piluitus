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

## Collection and interpretation

1. Run the agent normally; the journal starts automatically. PAPER remains manually armed
   and disabled by default.
2. Allow a representative period of real market data to accumulate before starting PAPER.
3. Stop the agent cleanly before packaging `logs/futures/`.
4. Include the dashboard diagnostic status and the exact test interval with the archive.
5. A zero local-drop count only describes events received by this client; it cannot prove
   that the provider omitted no upstream events.

The journal redacts fields whose names indicate tokens, passwords, secrets, authorization
headers, API keys or private keys. It does not record broker credentials or send orders.
