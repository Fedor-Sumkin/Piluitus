# Futures diagnostic logging

All Futures logs and research statistics are written under logs/futures/.
The directory is created automatically and is ignored by Git. Include it when collecting
a diagnostic archive. The separate PAPER account-state ledger remains in
data/futures/paper_state.sqlite3: it is durable simulator state, not a log. Never copy
.env, JWTs, account credentials or other secrets.

## Log formats

| File | Purpose | Per-file limit |
|---|---|---:|
| futures.log | Readable operational timeline: startup, Finam connection lifecycle, reconnects, warnings and errors. | 10 MiB |
| futures_partNN.log | Rotated operational TXT segments; keeps at most nine numbered segments plus the current file. | 10 MiB |
| diagnostics.jsonl | Same actionable operational records in machine-readable JSON Lines format, one JSON object per line. | 10 MiB |
| diagnostics_partNN.jsonl | Rotated structured diagnostic segments; keeps at most nine numbered segments plus the current file. | 10 MiB |
| research_NNNNNN.sqlite3 | Structured research/statistics journal, split into independently readable SQLite databases. | 10 MiB |
| volume_diagnostics.sqlite3 | Bounded raw Finam OrderBook and Trade quantity samples by exact contract/event type, with socket-ingress receive time and provider timestamp/sequence/trade ID. Units remain unverified; this file is for controlled reconciliation only. | 100 contract/event rows × 20 recent quantity samples per row (defaults) |

TXT and JSONL contain operational events only. Debug-level traffic, routine HTTP/WebSocket/GRPC chatter
and raw per-tick messages are not copied into these files. JSONL includes UTC timestamp, level,
logger, message, process/thread and source file/line; exception details are included for errors.
Credentials and common bearer/token assignments are redacted before JSONL output.

Each text/JSONL segment is hard-capped using its UTF-8 byte size. If one record itself exceeds the
cap, or the next segment cannot be opened, the handler skips that record rather than exceeding
the limit; a rate-limited warning is sent to the console. The current file plus at most nine
numbered segments are retained per stream.

## SQLite research journal

SQLite is retained for data that benefits from filtering, joining and statistical analysis.
It is not the general-purpose text log.

The separate `volume_diagnostics.sqlite3` database is not part of the sharded research journal.
It retains a bounded window of raw Finam Book/Trade size observations and their socket-ingress
timestamps for contract-specific controlled reconciliation. It deliberately does not assign
quantity units and does not feed Research or PAPER. Include this database in any archive intended
to investigate provider quantity scales or ingress-time coverage.

| Table | Contents |
|---|---|
| market_events | Coalesced accepted/rejected feed summaries by exact symbol, event type and outcome; sample count, time range, latency summary, exchange-age and top-of-book / last-trade fields. |
| strategy_decisions | Coalesced Research decisions by exact symbol/status/reason/setup/direction/evidence/blockers; sample count, first/last timestamps, latest values and min/max order-flow metrics. |
| paper_events | PAPER lifecycle and actionable PAPER signal results only. Full order/fill/accounting detail stays in the durable PAPER account-state ledger. |
| system_metrics | Compact runtime health snapshots and five-second PAPER soak samples. |
| runtime_events | Finam authentication, feed lifecycle, malformed/rejected events and runtime transitions. |

Accepted and rejected ORDER_BOOK/trade messages are aggregated over 15-second windows by exact
symbol/type/outcome. Repeated equivalent strategy observations are also coalesced over the same
window, while changes in status, reason, setup, direction, evidence or blockers remain separate.
Each decision aggregate preserves its sample count, first/last timestamps, latest observation and
min/max/last order-flow metrics. This avoids writing one SQLite row for every high-frequency book
update without discarding changes relevant to strategy evaluation.

The runtime no longer writes a full worker/position-manager snapshot for every feed observation.
The strategy decision stream already captures those observations; only actionable non-empty PAPER
pipeline results are added to paper_events. Detailed orders, fills, fees and position state remain
in the separately durable PAPER account-state ledger. Full depth arrays, raw event envelopes and
credential values are not stored. Generic diagnostic payloads also omit raw depth/trade arrays and
cap ordinary list histories. SQLite status exposes per-table record counts, approximate JSON payload
bytes, actual total shard bytes, largest shard, queue depth, drops and write errors so growth can be
attributed rather than guessed.

The runtime records compact FUTURES_RUNTIME metrics every 60 seconds. A two-hour soak still
stores one diagnostic sample every five seconds (about 1,440 samples) because feed integrity,
contract readiness, worker state, ledger consistency and PAPER performance over time are essential
acceptance evidence. These records are intentionally retained, not treated as noise.

Existing unsplit research.sqlite3 databases are integrity-checked and migrated into numbered
shards. During migration, legacy market rows are compacted into 15-second summaries; source-row
counts are verified before the old file is removed. New SQLite shards use DELETE journaling and
bounded page counts, avoiding unbounded WAL sidecars. SQLite storage retention is 30 days by
default. Stop the agent cleanly before copying the database files.

Previously generated SQLite shards larger than the new cap are not deleted or rewritten
automatically; the dashboard journal status identifies them as oversized legacy shards. New
shards created by the upgraded runtime obey the 10 MiB limit.

## Interpreting market-data diagnostics

Receive-time freshness (monotonic age from WebSocket ingress to consumer) and exchange-event
freshness are tracked separately. The production configuration enables exchange-time checks:

- order-book event time: maximum age 1.5 seconds;
- individual trade event time: maximum age 3 seconds;
- future-clock tolerance: 2 seconds.

Events with absent/invalid exchange timestamps, excessive age, or future timestamps beyond the
tolerance are rejected before Research state or PAPER can be mutated. Rejections are persisted
as compact market-event outcomes. A zero local-drop count only describes events received by this
client; it cannot prove that the provider omitted no upstream events.

Research unit profiles can be enabled provisionally only for exact symbols listed in
`FUTURES_MARKET_DATA.research_symbols` (or, for older configuration files, in
`diagnostic_symbols`) and only when
`allow_provisional_market_data_units_for_research` is true. These profiles preserve quantities
as `RAW_FEED_UNITS`; they are not a lot-to-contract conversion and are available only for
scale-invariant Research features. They never satisfy PAPER unit readiness. PAPER still requires
independently verified book and trade unit evidence, verified contract economics, exchange fees,
calendar, fresh data, risk checks and ledger consistency.

The `research.pipeline` dashboard status and each `FUTURES_RUNTIME` system-metrics row report
Research initialization state, exact profile symbols, verified/provisional profile counts, feed
events without an engine, ingest attempts/rejections, observations emitted, and whether the
decision journal accepted each observation. The diagnostic audit artifact carries the latest
pipeline snapshot, so a healthy socket with an inactive Research engine is no longer mistaken for
a working strategy-analysis path.

## Collection

1. Run the agent normally; the journal and market-data acquisition start automatically.
2. Automatic PAPER starts only after exact contract identity/specification, verified economics,
   Finam TRADE calendar, selected order-flow mapping, fresh connected market data, ledger
   integrity and the required strategy warm-up pass. Broker routing remains disabled.
3. Stop the agent cleanly before packaging logs/futures/ so SQLite files are closed.
4. Include the complete `logs/futures/` directory, especially `volume_diagnostics.sqlite3`
   and all `research_NNNNNN.sqlite3` shards; do not omit the raw-volume database when requesting
   Finam Book/Trade unit reconciliation.
5. Include the dashboard diagnostic status and exact test interval with the archive.
6. Do not copy .env, data/futures/paper_state.sqlite3 unless specifically requested, or any
   credential files.

## Commission model

The configured Finam tariff is Strateg. Its broker commission is 0.01% of turnover per
execution (rate 0.0001). The simulator calculates this separately for each actual fill:
price × verified price_cost × filled contracts × 0.0001. Entry and exit executions are charged
independently. A verified price_cost is required; contracts without it cannot be PAPER-ready
under a percentage-turnover tariff.

The fees map remains a separate, exact-symbol schedule for exchange-side charges.
The Finam broker tariff does not establish that exchange fees are zero or included.
Until every applicable exchange-side charge for each selected contract is verified,
PAPER readiness remains blocked and no profitability estimate is reported as net of
all costs.

The PAPER portfolio headline balance is starting equity plus PnL from completed trade cycles.
Open-position mark-to-market and partial close fills do not change headline balance/PnL.


## Fee component and order/report reconciliation

New immutable PAPER execution reports use fee-breakdown version 1. Each fill stores:
- fee: the total charge posted to the ledger;
- exchange_fee: the fixed exchange-side amount for the filled quantity;
- broker_commission: the Strateg turnover component calculated from the actual fill price and quantity.

The simulator/service boundary rejects missing, negative, non-finite or inconsistent component amounts. A fill is valid only when:

fee = exchange_fee + broker_commission

The strict production ledger audit additionally requires a report for every persisted PAPER order and checks the report's fills, order identity, cumulative quantity, status, average price and total fees against the immutable fill ledger. The sum of persisted fill fees must still equal the account's fees_total.

Older report payloads without fee attribution are left untouched. They are readable in non-strict diagnostics but block strict runtime readiness/recovery; no historic fee split is invented. Back up and explicitly archive/reconcile a legacy PAPER database before replacing it with a clean test ledger.


## Дополнительные проверки допуска PAPER

- Единицы Finam RTSX проверяются независимо от значения `GetAsset.lot_size`:
  поле сохраняется как underlying-лот и не используется как множитель стакана
  или ленты. Для нормализации нужен отдельный RTSX market-data evidence.
- Клиентский тариф требует точную область применения `FINAM_CLIENT_ACTUAL`,
  HTTPS-источник и дату начала действия; опциональная дата окончания
  ограничивает период применимости.
- Публичные тарифы MOEX/НКЦ являются справочными тарифами биржи/участника и
  автоматически не принимаются в качестве комиссии конкретного клиента Finam.
- Автоматический PAPER сохраняет все временные причины в текущем статусе,
  но не создаёт новую запись журнала при каждом кратковременном изменении
  только recoverable-причин свежести/сессии. Постоянные блокировки и смена
  статуса продолжают регистрироваться.


## Local resource monitoring and priority metadata

The local status API and web console expose process/host CPU and RAM, free disk
space and process thread count. Metrics are collected independently: a disk
counter failure no longer hides available CPU and memory values. The `PARTIAL`
state means some counters are unavailable; exact error codes are available in
`resource_usage.errors`.

Once per minute, `diagnostics.jsonl` and `futures.log` receive a
`[FUTURES RESOURCES]` line with collector status and key metrics. If
`PSUTIL_NOT_INSTALLED` is reported, install project requirements in the exact
Python environment used to launch `futures_main.py` with
`python -m pip install -r requirements.txt`.

For Finam metadata enrichment, exact symbols in
`FUTURES_MARKET_DATA.research_symbols`, `diagnostic_symbols` and execution/exit
profile keys are queued ahead of other candidates. The separate
`priority_metadata` object in `contract_discovery_progress` shows which target
symbols were found and whether their enrichment completed. This changes only
request order: full catalog discovery and strict contract, fee, calendar,
market-data-unit and PAPER-readiness gates remain in place. The current
catalog-discovery call still waits for the remaining candidates before returning;
priority ordering alone does not mean market subscriptions start before the
full enrichment completes.
