# Piutilus Futures Scalping Modernization

**Working branch:** `futures`  
**Execution policy:** local PAPER simulator only; live broker-order routing stays disabled.

> **Historical-plan note:** MOEX ISS/reference enrichment and statements in early stages that PAPER has no automatic startup describe superseded designs, not the current runtime. Since the Finam-only migration on 19 December 2026, Finam Trade API is the sole source for Futures market data, instrument metadata and contract session schedules. The current runtime may start the local PAPER worker automatically only after every readiness gate and strategy warm-up pass; it never enables broker order routing. No MOEX ISS or MOEX reference request is part of the current Futures application.

## Design boundary

The existing equity strategy is not enabled for derivatives by changing ticker lists.
The futures engine will reuse infrastructure only where its semantics are genuinely
instrument-neutral (market-data transport, logging, diagnostics and selected storage).
Contract sizing, price increments, tick value, margin, expiry, trading sessions,
order execution and PnL are futures-specific.

## Stage 1 — Contract domain and trading economics

- Represent each listed contract as a dated instrument, not as a perpetual ticker.
- Keep price tick, tick value, contract size, quantity step, minimum quantity,
  long/short initial margin, last trading date and expiry as explicit facts.
- Preserve the source of every metadata field. Never silently substitute equity
  LOT_SIZES or infer a missing tick value, margin or expiry.
- Calculate gross PnL from verified tick value; calculate fees and slippage
  separately from the account tariff and execution model.
- Block new entries when tradeability, expiry, tick value or side-specific margin
  is unconfirmed.
- Resolve active contract selection and rollover explicitly; never auto-roll an
  open position.
- Enrich Finam contract records with exact-symbol MOEX ISS RFUD minimum tick and
  last trading date. Reject tick disagreements.
- Use reviewed MOEX contract references for Si, CNY and the perpetual IMOEXF
  contract. Keep unknown products blocked rather than inferring tick value.
- Model perpetual contracts explicitly: no synthetic expiry date and no forced
  contract rollover; retain the exchange's clearing and risk checks.

## Stage 2 — Futures market-data and Order Flow Engine

- Normalize trades, BBO and depth with exchange timestamps and monotonic receive time.
- Track aggressor-side volume, event-based OFI, queue imbalance, depth changes,
  spread in ticks, quote/trade freshness and data coverage.
- Keep contract identity and expiry attached to every event and candidate.
- Reject crossed, stale, out-of-order or incomplete books; no synthetic executable
  quotes and no quote-update-as-trade fallback.
- Calibrate features independently by contract family and liquidity regime.

### Stage 2 implementation checkpoint

- Added provider-neutral immutable book/trade models with mandatory quantity units.
- Added exchange-side, quote-test and tick-rule aggressor classification; ambiguous prints remain UNKNOWN.
- Added spread/tick, microprice, multi-level queue imbalance, best-quote OFI, aggressor delta and classification coverage.
- Added fail-closed checks for stale/crossed/empty books, un-reconstructed deltas and unit mismatches.
- Added a Finam shadow adapter for ORDER_BOOK and INSTRUMENT_TRADES. It converts book lots only with an explicit contract multiplier and trade sizes only with a separately configured multiplier.
- Wired shadow observation into the existing event consumer. It logs features only; no candidate scoring, risk permission or order execution is changed.
- Shadow activation is opt-in through `PILUITUS_FUTURES_ORDER_FLOW_UNITS_JSON`. Keep it unset until verified per-contract conversions are available.

### Stage 3 implementation checkpoint

- Added deterministic scenario assessment for trend continuation, pullback continuation and failed-breakout reversal.
- Scenario eligibility requires explicit market-structure facts plus supportive order-flow evidence: spread, queue imbalance, OFI, fresh trades and classified aggressor-volume coverage.
- Missing setup produces OBSERVE; stale structure or conflicting/insufficient flow produces BLOCKED. No confidence percentage is fabricated.
- Scenario output is research-only (`SHADOW_READY`), not an execution instruction. No position sizing, risk approval or order routing is connected.

### Stage 4 implementation checkpoint

- Added strict OHLCV bar normalization for one contract, completed bars only, strictly increasing event/receive timestamps and valid OHLC ranges.
- Added ATR-normalized displacement plus confirmed swing structure, pullback-resumption confirmation and failed-breakout detection.
- Stale or incomplete bar streams do not produce directional context. The analyzer is pure and does not place orders.

### Stage 5 implementation checkpoint

- Added a one-minute trade-print bar builder. It emits only completed bars after at least two prints, never fabricates missing minutes, and resets contiguous structure history after gaps or underfilled bars.
- Added a research orchestrator that combines Finam Order Flow snapshots with closed-bar structure and deterministic setup assessment; structure freshness is recalculated on both book and trade events.
- Wired the orchestrator into the existing Finam INSTRUMENT_TRADE and ORDER_BOOK event consumer. Telemetry is throttled per contract and reports structure, flow, setup and blockers.
- Configured futures can be subscribed independently of the equity screener only when an exact Finam instrument ID including MIC is supplied as `finam_symbol`; bare tickers are never assigned an assumed MIC.
- This remains opt-in via verified per-contract unit mappings. It does not change screener decisions, risk permission, PAPER execution or LIVE routing.
- Trade-bar volume is intentionally not populated or used: Finam trade-size unit semantics have not been independently confirmed. OHLC structure currently uses price only.
- A verified book-lot multiplier is sufficient to activate book-only observation. If trade-size multiplier is omitted, trade delta stays unavailable and the scenario gate cannot return `SHADOW_READY`.

### Stage 6 — Forward outcome evaluator and net economics checkpoint

- Added a bounded, in-memory forward evaluator for first-observed `SHADOW_READY` episodes. Confirmation is latched on book/trade events; entry basis is the first subsequent trade print, never the print that contributed to confirming the scenario.
- Measures real subsequent trade-print markouts at 60/180/300/600 seconds, with MFE/MAE in ticks. It does not interpolate missing observations or synthesize prices.
- Net markout deducts the observed entry and exit spreads, explicit round-trip fees, and explicit slippage on both sides. Fee value is converted to ticks only through verified tick value.
- Economics are enabled per contract only when `price_tick`, `tick_value`, `fee_round_trip`, and `slippage_ticks_per_side` are all explicitly configured. Missing or invalid values fail closed; zero costs must be explicitly stated.
- Repeated `SHADOW_READY` updates belong to one setup episode; a new sample requires the scenario to leave READY and later re-enter. Records are bounded in memory.
- Forward outcomes are attached to research observations and diagnostics. No order routing, PAPER execution, risk permission, or LIVE path is changed.
- This is a measurement layer, not a validated profitability gate. Threshold calibration and PAPER eligibility require enough independent samples, out-of-sample review, and verified per-contract fees/slippage.

## Stage 3 — Strategy, risk and PAPER execution

- Begin with one liquid contract family at a time (initial research candidates:
  Si and IMOEX futures; selection is conditional on current liquidity and contract
  metadata, not hardcoded as a trading recommendation).
- Use deterministic setup definitions (trend continuation, pullback continuation,
  failed breakout/reversal) and a complete net-edge gate before AI review.
- Keep the model as a structured scenario assessor, not as the source of prices,
  contract math, position size or risk permission.
- Simulate queue position, partial fills, adverse selection, latency, fees and
  slippage conservatively. Mark-to-market and realized PnL must use contract tick
  value and actual fills.
- Enforce side-specific margin, portfolio exposure, daily loss, loss-streak,
  session and expiry controls.
- Compare out-of-sample results by contract, side, setup and session. No LIVE
  routing until a pre-registered paper acceptance report passes.

### Stage 3 implementation checkpoint — PAPER eligibility foundation

- Added a pure, deterministic pre-PAPER gate that combines a `SHADOW_READY`
  scenario with exact contract identity, tradability/expiry, verified tick value,
  side-specific margin, quantity step, tick-aligned entry price, fresh market
  data, open session, daily loss and loss-streak controls.
- Stop risk is calculated from explicit stop distance, verified tick value,
  per-contract round-trip fee and two-sided slippage. Missing tick value or
  margin blocks eligibility; no equity lot-size or monetary defaults are used.
- The gate returns `PAPER_ELIGIBLE` or `BLOCKED` with structured reason codes
  and estimates. It is not connected to the existing order router and cannot
  submit either PAPER or LIVE orders.
- Added regression coverage for positive eligibility, scenario/data/session
  blocks, daily loss, loss streak, stop-risk budget, margin, contract identity,
  tick alignment and unknown contract economics.
- Next: add a futures-specific PAPER fill simulator (queue position, partial
  fills, latency, adverse selection, fees/slippage) and persistent position/
  reconciliation state. Only after those are independently tested should this
  gate be considered for PAPER routing.

### Stage 3 implementation checkpoint — conservative PAPER execution simulator

- Added a pure market-order depth sweep using only the supplied reconstructed
  book snapshot. It reports per-level fills, weighted average price, explicit
  per-contract fees, filled/remaining quantity and partial/unfilled status.
- Added explicit adverse-selection price adjustment and latency metadata. These
  are caller-supplied assumptions, not fabricated measurements or hidden
  delays; calibration must come from observed feed/order timing.
- Added passive-limit simulation that requires a visible same-side price level,
  explicit queue-ahead quantity and observed traded volume at that price.
  Cancellations ahead are not assumed, and elapsed time alone never creates fills.
- Rejects stale/crossed/non-snapshot books, non-contract quantity units,
  fractional contract depth, off-tick prices and marketable orders passed to
  the passive-limit path. The simulator has no broker or order-router access.
- Added regression tests for depth sweeps, partial fills, bid/ask direction,
  queue depletion, zero fills, stale books, unit mismatches and invalid ticks.
- Still outstanding before any PAPER routing: validate fee tariff wiring,
  latency/adverse-selection calibration, portfolio-level margin reservation,
  durable position state and restart reconciliation. This simulator is not yet
  evidence of realistic live fill quality and must remain research/PAPER-only.


### Stage 3 implementation checkpoint — durable PAPER position and portfolio state

- Added a file-backed SQLite ledger with atomic transactions, WAL mode and a unique fill ID. Replayed fills are acknowledged as duplicates and do not alter position, PnL, fees or margin.
- Tracks one net position per exact contract symbol, weighted average entry, remaining entry fees, realized PnL and side-specific reserved initial margin. Partial closes allocate entry and exit fees proportionally; reversals close the old side before opening the residual on the new side.
- Persists PAPER order lifecycle and fill records; restart recovery reads the durable database rather than reconstructing positions from memory.
- Exposes portfolio totals, order status updates, stuck non-terminal order detection, state export and explicit position reconciliation.
- All accounting uses Decimal values; unknown tick value or margin blocks accounting. The store has no broker or order-router access and is not connected to the existing execution path.
- Added regression tests for partial/full closes, fees, weighted average, reversals, margin release, duplicate fills, restart recovery, order status, reconciliation and stale orders.
- Still required before PAPER routing: run full CI, review account-level risk integration and validate restart/reconciliation behavior under a controlled paper-only end-to-end harness. The state store is a foundation, not a live broker reconciliation adapter.


### Stage 3 implementation checkpoint — portfolio mark-to-market and risk controls

- Added futures-specific portfolio valuation using best bid for long positions and best ask for short positions; midpoint pricing is never used for executable liquidation valuation.
- Net unrealized PnL deducts remaining entry fees and explicitly configured estimated exit fees. Equity, available equity, reserved margin and margin utilization are calculated from durable PAPER state.
- Added portfolio-wide gates for margin utilization, daily realized loss, consecutive losses and maximum open positions. Decisions return explicit blocker codes.
- Missing contract metadata, fee assumptions, stale/crossed/non-snapshot books, non-contract quantity units and off-tick quotes fail closed.
- Added tests for long/short mark direction, fee accounting, equity and margin, stale/invalid data and portfolio limits.
- Added `futures/paper_coordinator.py` to combine candidate economics, fresh portfolio marks and portfolio-wide limits in one deterministic entry decision.
- The coordinator derives equity and available margin from the marked durable portfolio, checks projected margin after the proposed entry, checks projected open-position count, and blocks opposite-direction entries into an already-open contract.
- The coordinator can build marks directly from the SQLite state store and supplied fresh contract books; missing/stale marks fail closed. It remains a pure decision layer and does not create orders or connect to a broker.
- Added durable realized-event and completed-trade ledgers. Session PnL includes every realized partial exit immediately; consecutive-loss streak advances only when a complete position cycle closes or reverses. Session boundaries are explicit, timezone-aware and UTC-normalized.
- The durable coordinator now derives session PnL and consecutive-loss count from the SQLite ledger rather than trusting caller-supplied values. The lower-level pure evaluator still accepts explicit values for deterministic unit testing.
- Added regression tests for partial-close PnL, completed-cycle accounting, consecutive-loss resets, session-window validation and coordinator wiring.
- Still outstanding before PAPER routing: independent broker/account reconciliation adapter, order-router integration behind a disabled-by-default PAPER feature flag, and an end-to-end harness covering restart, partial fills and rejected/stuck orders. Session calendar/rollover must supply the correct exchange-local session window.

### Stage 3 implementation checkpoint — read-only account reconciliation and restart gate

- Added a normalized, provider-neutral account snapshot contract for external positions and orders. A future Finam adapter must populate it from authoritative account/order endpoints; this module does not invent or call undocumented broker APIs.
- Reconciliation compares exact contract symbol, side, integer contract quantity, order identity, filled quantity and status against the durable SQLite ledger.
- Incomplete, stale, future-dated, malformed or source-less snapshots are untrusted. Position mismatches, orphan external orders, and locally working orders missing externally produce explicit blockers.
- The production-style integrated decision builder now requires a fresh successful account reconciliation; missing reconciliation data blocks the entry decision. The low-level pure evaluator remains available for isolated unit tests only.
- Added regression tests for matching state, position mismatch, stale/incomplete snapshots, duplicate positions and orphan orders.
- Limitation: this is the comparison and fail-closed gate, not yet a live Finam account adapter. No automatic state repair, order cancellation, broker call or order routing is performed. Next: implement the Finam read-only snapshot provider using verified API methods, durable reconciliation audit history, exchange-session calendar/rollover, and restart/rejected/stuck-order end-to-end tests.

## Futures Web UI — dedicated trading interface

The existing application already runs one FastAPI process, one lifespan, broker/feed workers and a shared WebSocket manager. Launching a second copy of `main.py` on port 1328 would risk duplicate broker connections, subscriptions, background workers and competing state. Therefore the preferred first implementation is a dedicated futures section inside the existing web application, with a separate page and API namespace:

- Add a clear navigation link from the current dashboard to `/futures`, and a return link from the futures page to the existing dashboard.
- Create a separate `interface/templates/futures.html` and futures-specific static assets; do not overload the equity dashboard DOM or reuse equity lot/price/PnL assumptions.
- Add read-only futures endpoints under `/api/v1/futures/*` and a dedicated `/ws/futures` stream. Initial UI must be observational only.
- Display contract identity/expiry, market-data freshness, scenario/setup and blockers, PAPER orders and fills, open positions, bid/ask mark, realized and net unrealized PnL, estimated exit fees, reserved/available margin, portfolio limits and session state.
- Keep futures state, identifiers, contract units and PnL isolated from equity PAPER tables. All values must originate from the futures domain services and verified contract metadata.
- Add responsive mobile layout, clear stale-data/blocked states, connection status and tests for API payloads and WebSocket messages.
- Do not expose order controls until the futures risk gate, durable state, execution simulator and reconciliation are connected and validated end-to-end.
- Port 1328 remains an alternative only if a later deployment design extracts a standalone futures service with its own lifecycle, explicit broker subscription ownership and isolated state. Do not run a second copy of the current monolithic application merely to obtain a separate port.

## Current implementation

The current Futures runtime is Finam-only. Contract discovery and available
instrument economics come from authenticated Finam `GetAsset` /
`GetAssetParams` responses; dated contract sessions come from the exact
instrument's Finam schedule endpoint. Finam market-data streams supply the
read-only order book and instrument trades. The application does not query
MOEX ISS/reference data or infer missing tick value, contract size, margin,
expiry, session or fee fields from another provider.

Verified contract metadata and the complete applicable fee model remain
mandatory for PAPER. Raw Finam order-book/trade sizes stay labelled as raw
provider units until a contract-specific `CONTROLLED_RECONCILIATION` establishes
both conversion scales. The user's Finam `Стратег` broker commission (0.01% of
turnover) is distinct from exchange-side fees; an empty/unverified exchange-fee
schedule blocks readiness. All PAPER fills remain in the local SQLite ledger;
the Futures runtime does not send orders to Finam.


### Stage 7 — Finam quantity-unit verification checkpoint

- Reviewed the official Finam protobuf definitions for market-data streams. The streamed order-book level fields `buy_size`/`sell_size` and streamed trade field `Trade.size` are Decimal values, but the schema does not declare their unit for futures. The separate `AccountTrade.size` comment says units ("шт.") for account executions; that does not establish the unit of the market-data stream and must not be reused as evidence.
- `GetAssetParams.trade_lot_size` is documented as the lot size for trading operations. It is not, by itself, proof that futures WebSocket depth sizes use that multiplier or that streamed trade sizes use the same unit.
- Therefore neither book nor trade conversion may be enabled from an assumed multiplier. Runtime unit maps now require `CONTROLLED_RECONCILIATION` evidence for `book_lot_size`; a configured `trade_size_multiplier` independently requires the same evidence. Missing evidence rejects the mapping. Trade conversion remains unconfigured by default.
- Next validation procedure: for each exact `SYMBOL@MIC`, capture raw WebSocket depth/trade sizes alongside authoritative Finam contract/trading parameters and a controlled paper/demo reconciliation. Verify integer quantities, lot relationships and repeated observations before adding the evidence flag. Do not infer units from ticker family or from account-trade schema comments.
- No PAPER or LIVE behavior is enabled by this checkpoint. The result is a stricter fail-closed configuration contract, not a claim that any futures volume unit has already been empirically verified.


### Stage 8 — strict PAPER readiness input contract

- PAPER readiness now accepts only actual boolean contract/book readiness flags. Truthy strings, integers and other coercible values cannot qualify a contract.
- Duplicate normalized contract symbols invalidate every duplicate row instead of allowing ambiguous readiness counts.
- Malformed contract rows, readiness-reason collections and non-sequence contract inputs are reported as blockers rather than raising or being silently interpreted.
- A contract is counted as ready only when its input flag is exactly `True`, its row has no blockers, and verified fees, session calendar, execution profile and exit profile all pass.
- Added regression coverage for string/integer/null readiness flags, duplicate symbols, malformed rows/reason collections and invalid top-level inputs.
- This is a fail-closed validation hardening only. It does not enable PAPER by default, start the worker, or introduce broker order routing.


### Stage 9 — strict worker start authorization

- PAPER worker startup now requires literal `armed is True`; truthy integers and strings are rejected.
- Readiness must be a mapping with the explicit ready status, literal `enabled is True`, and a positive integer ready-contract count. Booleans, numeric strings, floats and malformed values are rejected without coercion.
- Startup requires a non-empty operator timestamp; invalid readiness and timestamp inputs cannot leave the worker running.
- Added regression tests for malformed readiness objects, authorization coercion, invalid contract counts and empty timestamps.
- Worker remains explicitly started, stopped on process restart, and local-simulator-only; no broker routing was added.


### Stage 10 — serialized per-contract exit lifecycle

- Exit processing is now serialized per exact contract symbol across recovery, position inspection, exit decision, simulator commit and sidecar persistence.
- Concurrent observations for the same contract cannot race through the same in-memory manager and independently advance the same exit-state revision.
- Different contracts retain independent locks and can continue to be managed concurrently.
- Added a threaded regression test proving that a second same-contract exit pass waits for the first pass to complete.
- This is a local concurrency safeguard; SQLite uniqueness and idempotent fill/report recovery remain the durable cross-process protections. No broker routing or automatic worker startup was introduced.


### Stage 11 — cross-process optimistic concurrency for exit state

- Added a durable monotonically increasing state_version to the exit-state sidecar, with an in-place migration for existing databases.
- Exit-state writes use SQLite BEGIN IMMEDIATE and compare-and-swap against the version read with the state. Stale snapshots cannot overwrite a newer stop/trailing/pending-exit state across independent store instances.
- The manager converts a stale-write conflict into the explicit EXIT_STATE_CONCURRENT_UPDATE blocker and does not continue with a potentially stale exit decision.
- Added regression coverage for two independent store instances racing from the same snapshot and migration of a pre-versioned database.
- This hardens sidecar state writes and the pending-exit intent boundary. It does not replace unique order/fill IDs and immutable simulator reports in the main ledger, and does not introduce broker routing.


### Stage 11 CI correction — versioned cycle replacement and guarded deletion

- Fixed new position-cycle initialization to carry forward the sidecar row version before saving a reset stop/trailing state.
- Sidecar deletion now supports compare-and-swap and is used with the observed version when clearing a closed cycle or completing a recovered exit, preventing a stale process from deleting a newer sidecar revision.
- Corrected the CAS regression test to capture the pre-write version; the store intentionally updates the supplied mutable state with the committed version for subsequent writes in the same lifecycle.


### Stage 12 — pending-exit recovery integrity

- Pending exit intents now persist the position cycle, original position side/quantity, intended closing side and requested exit quantity.
- Recovery cross-checks the immutable simulator report against the exact PAPER order row and pending intent before replaying any fills. A different contract, side, quantity or position cycle is blocked without changing the ledger.
- An order row without its immutable execution report is treated as inconsistent durable state and retained for operator review; recovery no longer clears that intent as though no order had been created.
- Added regression tests for orphan PAPER orders and report/intent mismatches. The simulator remains local-only; no broker routing or LIVE execution is introduced.


### Stage 13 — immutable simulator evidence

- Enforced append-only semantics for persisted PAPER execution reports at the SQLite layer: UPDATE and DELETE are rejected by database triggers, matching the existing fill-ledger protection.
- The storage boundary now verifies that an attached report's contract, side and requested quantity match the durable order identity before inserting either.
- Corruption-focused audit tests explicitly remove the protection trigger to simulate out-of-band database damage; ordinary runtime paths retain the protection.
- Added tests for direct report mutation/deletion and mismatched order/report identity. No execution or broker-routing behavior changed.


### Stage 13 CI correction — canonical contract identity

- Fixed PAPER order/report identity validation to normalize the report's exact `SYMBOL@MIC` before comparison. Ticker case is not identity-significant, while explicit MIC, symbol structure, side and strict integer requested quantity remain mandatory.
- The ledger audit already applied the same canonicalization; this aligns the write boundary with recovery/audit behavior and preserves rejection of malformed or genuinely mismatched contract identities.
- Corrected four regression failures caused by mixed-case legacy/test report symbols. No simulator, portfolio accounting or broker-routing behavior changed.


### Stage 13 CI follow-up — corruption-test isolation

- Updated the invalid persisted slippage audit test to explicitly drop the immutable-report UPDATE trigger only in its isolated test database before simulating out-of-band corruption.
- Production immutability remains enforced; the test now reaches the intended ledger-audit validation instead of failing prematurely at the database guard.


### Stage 14 — pre-recovery ledger integrity gate

- PAPER startup now refreshes and validates the durable ledger before scanning or replaying pending orders. A corrupt or unreadable ledger blocks startup with `PAPER_LEDGER_INCONSISTENT_BEFORE_RECOVERY`; recovery cannot mutate fills, positions, fees or PnL while trying to recover an already inconsistent store.
- The existing post-recovery audit remains in place, so both the precondition and recovery result are independently checked before the worker is armed.
- Added an application-runtime regression test that injects a ledger mismatch and proves pending-order enumeration/recovery is never reached, the worker stays stopped, and operator arming stays disabled.
- This remains local PAPER-only. It does not enable Finam order routing or LIVE execution.


### Stage 14 CI correction — restore the cached ledger readiness snapshot

- The new corruption regression correctly proved that a failed audit blocks before pending-order recovery, but the test then restored the audit method without refreshing the runtime's cached ledger status. The subsequent healthy-start assertion therefore still saw the deliberately injected inconsistent snapshot and failed readiness.
- The test now explicitly refreshes the ledger audit after restoring the real audit method, matching the runtime's intended recovery from a transient test-only fault. Production fail-closed behavior is unchanged.


### Stage 15 — durable ledger schema-protection audit

- Extended the read-only ledger audit to verify all four SQLite immutability triggers protecting fills and persisted simulator reports.
- The audit also verifies the unique fill-sequence index required for deterministic replay ordering.
- Missing protections produce explicit issue codes and block the existing pre-recovery PAPER startup gate; the audit does not attempt automatic schema repair.
- Added isolated corruption tests for each missing trigger and the missing unique index. Normal initialization continues to create/migrate these protections for existing databases.
- No changes to accounting, market-data handling, PAPER execution economics, Finam routing or LIVE behavior.


### Stage 16 — verify ledger protection semantics, not object names

- Hardened schema auditing to inspect each immutable-ledger trigger definition and reject same-name no-op replacements.
- Verify the fill-sequence index is actually UNIQUE and covers exactly the sequence_id column; same-name non-unique or wrong-column indexes now fail closed.
- Added regression cases for all four no-op trigger replacements and both invalid-index variants.
- These checks remain read-only and feed the pre-recovery PAPER gate. No automatic repair or LIVE/broker-routing changes.


### Stage 17 — terminal-order crash-recovery integrity

- Tightened the read-only ledger audit at the boundary between immutable simulator reports and terminal PAPER orders.
- A terminal order must now have every deterministic report fill applied, an order filled quantity equal to the report's filled quantity, and a terminal status consistent with the simulator report.
- This closes a recovery gap: startup intentionally skips terminal orders, so a partially applied report must never be allowed to appear terminal and bypass replay.
- Added a fault-injection regression that interrupts a multi-fill report after its first fill, confirms the valid non-terminal prefix remains recoverable, then proves premature terminalization is rejected by the audit.
- No automatic ledger repair, re-simulation, Finam order routing or LIVE execution was introduced.


### Stage 18 — global exit-outcome idempotency

- Made paper_order_id the global idempotency key for the durable exit-outcome journal, not a per-symbol key.
- Outcome lookup and insert now execute under the existing BEGIN IMMEDIATE transaction and scan the complete journal. Replays with the same symbol and payload are acknowledged; reuse under another symbol or with changed data fails closed.
- Added regression coverage for same-process replay, cross-symbol collisions, conflicting payloads and store restart.
- This remains a local PAPER journal change; broker routing and LIVE execution are untouched.


### Stage 19 — exit sidecar and main-ledger consistency audit

- Extended the read-only PAPER ledger audit to include exit-state and exit-outcome sidecar rows in the same SQLite snapshot as positions, orders, immutable reports and fills.
- Pending exit intents may legitimately exist before the simulator's atomic order/report commit, but an intent with a missing position, orphan order, missing report, or mismatched order/report identity now blocks the ledger audit.
- Order-linked exit outcomes must resolve to the matching contract's terminal PAPER order and immutable execution report, with matching filled quantity; duplicate outcome order IDs are rejected.
- The audit remains read-only and does not clear intents, replay reports, alter PnL or repair damaged state. Legacy diagnostic outcome rows without order IDs remain readable.
- Added regression coverage for the valid pre-commit crash window, orphan pending orders, and orphan exit outcomes. No broker routing, automatic worker start or LIVE execution was introduced.


### Stage 20 — exit outcome versus applied fill economics

- Tightened the read-only PAPER ledger audit so an exit outcome must agree with the quantity of fills actually applied to its terminal simulator order, not merely the immutable report's claimed filled quantity.
- Reconciles the persisted average exit price against the weighted average of applied order fills.
- Validates required realized-PnL and excursion metrics as finite decimals; negative excursion magnitudes are rejected.
- Added a regression test with a fully recovered two-fill order and a deliberately incorrect average exit price.
- The audit remains read-only. No position, fee, PnL or fill is changed, and no broker/LIVE execution is introduced.


### Stage 21 — strict immutable fill quantity validation

- The read-only ledger audit now accepts fill quantities only when SQLite returns a true positive integer. Fractional REAL values, non-numeric text and zero are rejected rather than being silently truncated by `int(...)` during order aggregation or position replay.
- The same validated quantity is used consistently for order-fill reconciliation, position-cycle reconstruction, entry-fee replay and exit-outcome fill economics.
- Added corruption-focused regression coverage for fractional, malformed and non-positive persisted quantities. The tests remove the append-only trigger only inside their isolated database to simulate out-of-band damage.
- The audit remains read-only and fail-closed. No auto-repair, broker routing or LIVE execution was introduced.


### Stage 22 — immutable financial-ledger key constraints

- The read-only audit now verifies that fills, orders, execution reports, realized events and completed trade outcomes retain their expected single-column primary keys.
- It independently scans persisted rows for duplicate logical keys, so a table recreated without its original constraints cannot silently collapse records in in-memory maps or distort ledger reconciliation.
- Added corruption tests that recreate realized-event and trade-outcome tables without primary keys and insert duplicate close records; the audit must fail closed with explicit schema and duplicate-key issues.
- Existing account-level commission and realized-PnL aggregate checks remain in place and continue to compare persisted totals against immutable fills and realized events.
- No automatic repair or LIVE/broker execution was introduced.

### Stage 23 — core schema, singleton and foreign-key integrity

- The read-only ledger audit now detects missing core tables before issuing table-specific queries, returning explicit blockers instead of leaking SQLite query errors during startup checks.
- Added primary-key verification for the active-position key (positions.symbol) and account singleton (account.singleton).
- The account audit requires exactly one row for singleton 1 and independently detects duplicate singleton keys when a damaged table has lost its primary-key constraint.
- The audit verifies the declared paper_execution_reports.order_id to orders.order_id cascading foreign key and runs SQLite foreign_key_check to detect persisted violations.
- Added corruption-focused tests for missing tables, removed account/position primary keys, duplicate account singleton rows, missing foreign-key declarations and orphan foreign-key records.
- The audit remains read-only and fail-closed. It does not repair schemas, alter financial rows, enable broker routing or change PAPER/LIVE policy.

### Stage 23 CI correction — remove duplicate unparameterized corruption test

- Removed a redundant copy of the financial-key corruption test that referenced parametrized arguments without its own pytest parametrization, causing pytest to look for a nonexistent `table` fixture.
- The preceding parametrized `test_ledger_audit_rejects_duplicate_logical_keys` already covers both realized-event and trade-outcome tables, including missing primary keys and duplicate logical keys; coverage is retained without duplicating setup.
- No production code or PAPER/LIVE execution behavior changed.

### Stage 24 — core ledger column and nullability contract

- The read-only PAPER ledger audit now verifies the required column set for every core ledger table before issuing table-specific queries.
- Missing columns produce explicit `MISSING_LEDGER_COLUMN` blockers; the audit returns safely instead of leaking SQLite query errors into startup/recovery.
- Critical persisted fields are checked for their declared NOT NULL contract, including financial amounts, order/fill identity and timestamps. Legitimately nullable fields (such as reconciliation observed_at and migrated fill sequence metadata) are not incorrectly tightened.
- Added corruption tests for missing fill/reconciliation columns and a nullable account PnL column. The audit remains read-only and fail-closed; no automatic schema repair, broker routing or LIVE execution is introduced.


### Stage 25 — exact PAPER ledger lookup-index contract

- Extended the read-only ledger audit to validate the actual definitions of all required durable lookup indexes: fill sequence uniqueness, completed-trade chronology, reconciliation attempt chronology and realized-event chronology.
- The audit checks exact indexed column order, uniqueness and partial-index flags; a same-name index over the wrong columns or with weakened/altered semantics is rejected.
- Added regression tests for missing indexes and same-name wrong-column replacements across all three history indexes.
- Index validation remains read-only and fail-closed. Initialization remains responsible for creating expected indexes; audit never repairs a damaged database. No accounting, Finam routing, PAPER execution or LIVE behavior changed.


### Stage 26 — safety CHECK and exit-sidecar schema contract

- Extended the read-only ledger audit to inspect normalized SQLite table definitions for safety-critical CHECK constraints on position/order sides and quantities, account singleton identity, and reconciliation trust/consistency flags.
- Added complete schema validation for both exit sidecar tables: required columns, NOT NULL declarations, exact primary keys, and the positive state-version CHECK. A partial or malformed sidecar schema now returns explicit blockers before sidecar SELECTs, avoiding raw SQLite missing-column errors.
- Added regression tests for removed core CHECK constraints, missing sidecar columns and a weakened state-version constraint.
- Audit remains read-only and fail-closed; schema creation/migration remains in the existing store initialization paths. No accounting formulas, Finam integration, worker start policy, PAPER routing or LIVE execution changed.


### Stage 26 CI correction — isolate duplicate-key audit from CHECK-constraint validation

- Updated the damaged-account fixture in the primary-key regression test to retain the valid `CHECK(singleton = 1)` constraint while deliberately removing only the primary key.
- This allows the audit to proceed to its duplicate-key scan, so the test verifies both the missing primary-key blocker and duplicate singleton detection instead of being correctly short-circuited by the separate safety-CHECK schema gate.
- Production audit behavior is unchanged; malformed schemas continue to fail closed before row-level queries.


### Stage 27 — SQLite declared-type affinity contract

- Extended the read-only ledger schema audit to verify SQLite type affinity for every required core-ledger column and both exit-sidecar tables.
- Detects schema drift such as text-backed integer identifiers/quantities and floating-point affinity on exact-decimal text fields before row-level reconciliation queries run.
- Uses SQLite's documented affinity classification rules rather than comparing raw type spelling, so equivalent declarations such as `INT` and `INTEGER`, or `VARCHAR` and `TEXT`, remain compatible.
- Added regression coverage for incorrect account key/financial affinities and an exit-sidecar state-version affinity mismatch.
- The audit remains read-only and fail-closed; no migration, coercion, financial-row rewrite, broker routing or LIVE execution is introduced.


### Stage 28 — exact relational foreign-key contract

- Tightened the read-only ledger audit to require the complete execution-report relationship definition, not merely the presence of a partially matching foreign key.
- The contract now checks the exact parent table and columns, sequence, ON UPDATE, ON DELETE, and MATCH behavior; additional, duplicated, or weakened FK declarations are rejected.
- Added a regression test proving that a changed ON UPDATE action is detected even when the expected parent and ON DELETE CASCADE remain present.
- Existing `PRAGMA foreign_key_check` orphan detection remains in place and runs within the same read snapshot.
- No schema migration or automatic repair is performed. PAPER simulation, Finam connectivity, order routing, and LIVE behavior are unchanged.


### Stage 29 — full SQLite integrity and closed foreign-key inventory

- Replaced the lightweight `quick_check` with full `integrity_check`, which also validates index/table consistency and UNIQUE constraints that the quick variant omits.
- The audit now rejects unexpected foreign-key declarations on core ledger tables; the execution-report-to-order relationship remains the only declared core FK under the current schema contract.
- Added regression coverage for an unexpected relationship on trade outcomes and for invoking the full integrity pragma.
- All checks remain read-only and execute within the existing audit snapshot. No automatic repair, schema migration, PAPER execution change, Finam routing change, or LIVE enablement.


### Stage 30 — persisted SQLite storage-class integrity

- Added row-level storage-class validation for every core ledger table and both optional exit sidecars. TEXT-backed identifiers, timestamps, JSON and exact-decimal fields must actually be text; integer keys, flags and quantities must actually be integers.
- The nullable reconciliation observation timestamp remains supported; BLOB payloads/identifiers and fractional REAL values now produce bounded, field-specific audit blockers before unsafe coercion or reconciliation.
- Added corruption-focused tests covering BLOBs in financial, identity, JSON and event fields, plus non-integer quantity/flag storage.
- Audit remains read-only and fail-closed. No migration, automatic repair, accounting change, broker routing or LIVE enablement.


### Stage 30 CI correction — repair corruption-test fixtures

- Corrected the BLOB-corruption fixtures to update the actual opening fill ID and to retain an active position while testing the position primary key.
- The execution-report corruption case now disables only its immutability trigger inside the isolated test database, matching the existing pattern used to simulate out-of-band corruption.
- Production audit behavior is unchanged; this correction fixes test setup so it reaches the intended storage-class validation.


### Stage 31 — event chronology and completed-cycle PnL reconciliation

- The read-only ledger audit now verifies that each persisted fill timestamp falls inside its linked order's created/updated lifecycle window.
- Final exit outcomes are linked to exactly one completed-trade record through the applied fills of the same PAPER order.
- The exit journal's realized_net_pnl is compared exactly (Decimal) with the authoritative completed position-cycle PnL. Missing or multiply-linked completed cycles and PnL drift fail closed.
- Added tests for fills recorded before order creation or after order update, exit-outcome PnL corruption, and a valid final exit following an earlier partial profit.
- Audit remains read-only. No historical contract PnL is guessed; no execution, risk, broker-routing or LIVE behavior is altered.


### Stage 31 CI correction — import isolated-test utilities

- Added the standard-library imports required by the new SQLite corruption and event-timestamp regression tests (sqlite3 and timedelta).
- No runtime code or audit semantics changed.

### Stage 32 — strict operator arming and app-to-ledger PAPER integration

- Hardened the operator arming latch: readiness must be a mapping with the exact ready status, literal enabled flag, and a true positive integer ready-contract count. Truthy strings, booleans, floats and coercible values are rejected. Arming also requires a non-empty operator timestamp.
- Removed boolean coercion when passing the operator latch into the worker. Only the literal True permission can start the worker.
- Extended the application-runtime integration test to drive a controlled SHADOW_READY observation through the actual event callback, worker, portfolio sizing, gate, local simulator, durable order/fill/position ledger and post-fill audit.
- Added a repeated READY event assertion: one signal episode creates only one PAPER order and cannot duplicate the position. The test explicitly verifies LOCAL_PAPER_SIMULATOR_ONLY and disabled order submission.
- No network order-routing path, automatic startup, Telegram behavior or LIVE permission was added.

### Stage 32 CI correction — assert depth-realistic PAPER fills

- Corrected the application integration test to accept both a fully filled order and a legitimate partial fill from the supplied finite depth snapshot.
- The assertion now reads the durable order's filled_quantity and cross-checks the persisted position quantity. It no longer calls a non-existent list_fills convenience method.
- This preserves the intended end-to-end guarantee: a positive simulator fill must be reflected in exactly one durable order and one position, repeated READY updates must not duplicate it, and the ledger audit must remain consistent.
- No production code or execution policy changed.


### Stage 32 CI follow-up — capture application processor exceptions in integration tests

- The end-to-end app test now refreshes the normalized executable book immediately before the signal, so test setup time cannot age the market snapshot beyond the runtime freshness limit.
- Added a test-only wrapper around the actual worker processor to surface the original exception message if the application event-to-PAPER path fails. Production exception handling and telemetry remain unchanged.
- This is diagnostic test instrumentation only; no trading behavior or policy changed.


### Stage 32 production correction — propagate verified OPEN session to PAPER gate

- Fixed an application integration defect: the worker intentionally omitted caller-supplied session_open and relied on the verified session calendar, but the resolved OPEN state was not propagated to the downstream pipeline's strict boolean input.
- After confirming the exact-symbol calendar returns status OPEN and literal is_open=True, the runtime now passes literal True into the PAPER pipeline. Closed, unknown, missing or malformed sessions continue to block before order creation.
- Added a direct regression test for the production call pattern where session_open is unset but the verified calendar supplies the authoritative OPEN decision.
- This is not a relaxation of the session gate; it removes a missing handoff between two strict checks.


### Stage 32 production correction — validate executable adverse-selection ticks before arming

- Tightened futures PAPER readiness to parse execution assumptions as exact finite Decimal values rather than binary floats.
- Fractional slippage remains allowed and is rounded upward to an executable whole tick by the risk/execution layers. Adverse-selection ticks must be finite, non-negative and integral, matching the simulator's actual price-grid operation.
- Invalid profiles now prevent a contract from counting as ready, so the operator cannot arm a worker that is guaranteed to reject its first execution.
- Added regression coverage for fractional, negative, non-finite, boolean and malformed adverse-selection values, plus accepted integral values. The app integration fixture now uses a valid whole-tick adverse-selection profile.
- No relaxation of execution checks, no live routing and no change to default-disabled PAPER policy.


### Stage 33 — application startup recovery of interrupted PAPER execution

- Added an application-level recovery test using the real SQLite PAPER store and immutable simulator report: the test interrupts a two-fill commit after the first persisted fill, leaving a valid recoverable PARTIAL order.
- On the next explicit application start, runtime must replay the missing report fill before creating/arming the worker. The test verifies terminal order status, exact filled quantity, restored position, fee aggregate, full ledger audit and explicit operator arming.
- The worker remains local-simulator-only; no broker order routing or automatic process startup is involved.


### Stage 34 — exact execution and exit-profile readiness parity

- Replaced binary-float readiness checks with finite Decimal parsing for all execution and exit assumptions. Boolean values, NaN, infinities, negative values and malformed numeric settings are rejected before arming.
- Aligned profile source validation with runtime consumers: non-text, blank and unconfirmed source labels cannot count as verified execution or exit assumptions.
- Preserved the distinct execution contract: fractional slippage remains allowed for conservative whole-tick rounding; adverse-selection ticks remain integral; exit distances and timing values remain positive; partial-profit fraction must be in [0,1).
- Added parameterized readiness tests to cover numeric type coercion, non-finite values, invalid ranges and unverified sources.
- No changes to order routing, PAPER simulation, worker auto-start or LIVE policy.


### Stage 35 — isolate local PAPER state from read-only Finam reconciliation

- Added an application-level regression with a real local PAPER fill and position, followed by a deliberately mismatching empty Finam account snapshot.
- The reconciliation result correctly reports the external mismatch and persists a diagnostic history event, while the local PAPER export (orders, positions, fees and PnL) remains unchanged and the ledger audit remains consistent.
- Clarified the UI action as read-only and documented that the Finam comparison does not merge external holdings, repair local PAPER state, or submit/cancel broker orders.
- This preserves the local simulator boundary. A future LIVE transition must use a distinct broker-account preflight and an explicit state handoff; real broker positions are not silently imported into the local PAPER portfolio.


### Stage 35 CI correction — distinguish snapshot trust from account consistency

- Corrected the new mismatch test to reflect the reconciliation contract: a complete authoritative Finam snapshot can be trusted while still being inconsistent with the local PAPER ledger.
- The result remains BLOCKED; only the semantic trust assertion changes. The test continues to verify no mutation of local positions, orders, fees or PnL.
- No production code changed.

### Stage 35 CI correction — assert stable reconciliation reason code

- Updated the integration test to check the stable POSITION_MISMATCH reason prefix while retaining detailed local/external position values in diagnostics.
- The full reason string is intentionally descriptive and may include quantities and sides; test matching no longer assumes it is a fixed literal.
- No production code or reconciliation behavior changed.

### Stage 36 — app-level position lifecycle: partial exit, final exit and episode deduplication

- Added an application/worker end-to-end test that opens a four-contract PAPER position through the real research event callback and local simulator.
- A +0.6R market event triggers the configured half-position profit action. The test exposes only one contract at the exit bid and verifies the simulator records exactly one partial fill, retains the remaining three-contract position, and marks the exit liquidity-limited.
- A later deeper book reaches the verified 2R target and closes only the remaining three contracts. The test validates the durable exit outcome, exit-fill counters, full ledger audit and one completed cycle.
- A further READY update in the same signal episode cannot reopen the closed position or create a duplicate entry.
- All actions remain local PAPER simulation. No broker order submission, automatic start, or LIVE routing is introduced.

### Stage 36 CI correction — make the E2E risk budget match the intended four-lot scenario

- Corrected only the test risk budget from 1.0% to 0.5%. The actual risk-based sizing correctly selected nine contracts at the previous budget; that was not a runtime defect.
- The test now intentionally sizes the intended four-contract position so the partial-exit fraction and finite-depth assertions are deterministic.
- Production risk sizing, portfolio limits and execution behavior are unchanged.
### Stage 36 CI correction — provide a normalized multi-level exit book

- Expanded the synthetic exit snapshots to two levels while keeping only one contract visible at the best bid, preserving the intended one-contract partial fill against a two-contract exit request.
- Added an explicit assertion that the normalized research book has advanced to the new best bid before verifying position reduction. Failure output now includes the exit-manager diagnostic snapshot.
- Production exit logic is unchanged.
### Stage 36 CI correction — keep test books valid for research normalization

- Replaced zero-quantity second book levels (rejected by the normalized Order Flow book contract) with positive executable depth.
- The app-level test now verifies a valid two-contract partial-position profit exit from a four-contract position, followed by a separate final target exit of the remaining two contracts.
- The dedicated exit-manager suite continues to cover under-depth partial execution and retries, so the full test coverage still includes both partial-position closes and liquidity-limited fills.
### Stage 36 CI correction — permit partial exit above the verified minimum quantity

- Corrected the test contract minimum quantity from four to one. The prior fixture correctly caused the exit manager to skip a two-contract partial close because both the exit request and remaining position were below the contract minimum of four.
- The 0.5% test risk budget still selects a four-contract initial position; the corrected minimum permits its two-contract partial exit and two-contract final exit.
- Production exit sizing and minimum-quantity enforcement are unchanged.

### Stage 36 CI correction — permit immediate distinct protective exits

- The app-level lifecycle test exposed that a retry cooldown from a fully filled partial-profit order could suppress a later, newly triggered take-profit/stop-loss decision.
- Changed the exit manager to throttle only the same exit reason when the previous order remained liquidity-limited with unfilled quantity. A distinct newly triggered protective reason is evaluated immediately.
- Added focused tests proving both sides of the contract: an immediate target exit completes after a fully filled partial profit, while a repeated liquidity-limited stop-loss remains subject to cooldown.
- Corrected the end-to-end expectation to close the two contracts actually remaining after the fully filled half-position exit. No execution route or LIVE behavior changed.

### Stage 37 — reason-aware exit retry and protective-trigger priority

- Retry cooldown now applies only to the same reason after a liquidity-limited execution leaves unfilled quantity.
- A newly triggered stop-loss, take-profit, or other distinct protective exit is not delayed by a prior completed partial exit or an unrelated retry timer.
- Added regression coverage for immediate final target execution and continued cooldown protection on repeated same-reason liquidity-limited exits.
- Kept the entire path local PAPER simulator only; no broker routing, automatic worker start, or LIVE enablement.


### Stage 37 CI correction — persistently identify retryable partial exits

- Made the retry throttle use durable execution-report state (PARTIAL/UNFILLED) plus the exact remaining unfilled quantity and matching exit reason. This avoids depending on a secondary diagnostic boolean when determining whether the same exit is still incomplete.
- Added explicit assertions that a partial exit retains its reason, report status, unfilled quantity, and position-cycle identity in the sidecar before the next retry.
- Added diagnostic readiness assertions before the interrupted-start recovery test arms the worker, so stale/missing feed or contract readiness is surfaced with its exact blocker rather than a generic start error.
- No readiness conditions were loosened; local PAPER-only execution remains mandatory.


### Stage 38 — fail-closed Finam account discovery boundary

- Finam account reconciliation no longer stringifies arbitrary discovery results or proceeds with a list/dict/boolean as though it were one account ID.
- Account discovery transport failures, missing methods, empty identifiers and ambiguous/invalid return shapes now produce a structured BLOCKED reconciliation result.
- Each failed attempt is persisted in the metadata-only reconciliation history with a sanitized reason code. Exception messages and raw broker payloads are not included.
- The adapter does not call GetAccount/GetOrders when account discovery fails or returns an invalid identifier. The local PAPER orders, positions, fees and PnL remain unchanged.
- Added regression coverage for discovery exceptions, multiple accounts, malformed IDs, booleans, empty values and absent IDs.
- The feature remains read-only and does not tie the external broker account's holdings to local PAPER trading state.


### Stage 39 — single-session Finam contract catalog pagination

- Pinned every AllAssets page request to the JWT captured for the current scan instead of reading a potentially rotated token between pages.
- Detects JWT changes before a page request, after a response, and on HTTP failure. A mixed-session catalog is reported as incomplete with a sanitized SESSION_CHANGED diagnostic and a pending-cursor flag.
- Responses returned after the session changed are discarded before their asset rows are merged into the catalog.
- Preserved first-page 401 refresh behavior: a successful refresh restarts the scan from its first page under the new token.
- Added regression tests for rotation between pages and during an in-flight page response. Contract refresh remains fail-closed when catalog discovery is incomplete.


### Stage 40 — explicit session-date override precedence

- Date-specific special sessions now take precedence over both the recurring weekly schedule and the holiday closure list. This permits an explicitly verified exchange exception to open a date that would otherwise be closed.
- An empty special-session list remains an explicit full-day closure, including on a normally open weekly session.
- Added regression coverage for special-open-on-holiday and special-closed-on-weekly-open-date behavior.
- No exchange hours or holidays are embedded in code; profiles remain operator-supplied, source-labelled and explicitly verified. Unknown/invalid schedules continue to fail closed.

### Stage 41 — session-aware PAPER exit execution integration

- Added an exit-manager integration test proving that a stop-loss trigger cannot create a simulated exit order merely because an apparently executable quote is visible during a verified holiday closure.
- The test verifies the local position, orders, exit sidecar and exported PAPER ledger remain unchanged while the calendar is closed.
- It then supplies an explicitly verified date-specific special session overriding the holiday and confirms that the same still-open position can execute its already-triggered stop once the session opens and the book is fresh.
- Runtime wiring was audited: the exit manager receives a calendar built from the same FUTURES_SESSIONS configuration used by entry/readiness. No market hours or holiday data are embedded in production code.

### Stage 42 — structured central Order Flow unit configuration

- Replaced the non-secret JSON-string setting PILUITUS_FUTURES_ORDER_FLOW_UNITS_JSON with the native FUTURES_ORDER_FLOW_UNITS object in config/settings.json.
- Added a strict central-config getter that returns an isolated deep copy and rejects any non-object value before the runtime validates per-contract identity, quantity units and controlled-reconciliation evidence.
- Updated the Futures entry point to pass a structured mapping directly into FuturesRuntime; it no longer reads Order Flow conversion parameters through a string/environment setting.
- Added configuration regression tests for object shape, deep-copy isolation, invalid root types and removal of the legacy JSON-string key.
- Secrets remain environment-only. PAPER remains disabled by default; an empty unit map means no contract volume conversion is enabled.

### Stage 42 CI correction — deterministic recovery-test book refresh

- The configuration migration itself passed 958 tests; one existing app-recovery test intermittently invalidated its second book snapshot because two consecutive test events used immediately sampled wall-clock and monotonic timestamps.
- Made the test explicitly wait for a later receive/event timestamp and assert monotonic progression before sending the replacement snapshot.
- Improved failure diagnostics to include feed-validation counters and normalized Order Flow diagnostics. Runtime order-book rejection semantics are unchanged.

### Stage 43 — collision-safe Order Flow contract keys

- Added a pre-validation inventory of normalized contract roots. Every row that collides after trim/case normalization is rejected with UNIT_MAP_DUPLICATE_NORMALIZED_ROOT; no last-write-wins overwrite can silently select a different unit conversion.
- Contract root keys must be strings. Numeric/object keys now fail with a dedicated reason even if their string representation resembles a valid ticker.
- Added regression tests proving all colliding entries are rejected and non-string roots cannot enter the accepted unit map.
- No contract metadata, conversion multiplier or source evidence is inferred. Invalid configuration remains excluded from research and PAPER readiness.

### Stage 44 — trustworthy Finam snapshot and account-scope restoration

- `account_scope=MATCHED` now requires a complete normalized snapshot whose declared account scope matches the discovered account. A network failure, missing collection, unsupported order status, JWT/session mismatch or other incomplete response cannot be presented as a matched account.
- Historical reconciliation restoration now reconstructs `snapshot_complete` from the persisted source and explicit SNAPSHOT_INCOMPLETE blocker. Discovery-only attempts are no longer restored as complete snapshots.
- Restored `account_scope` is derived fail-closed; missing snapshot evidence or account/session mismatch remains BLOCKED after process restart.
- Added tests for successful complete account scope, account endpoint timeout (including ensuring orders are not queried afterward), and persisted discovery/read failures across restart.
- No local PAPER rows are repaired or altered; Finam endpoints remain read-only and LIVE routing stays disabled.


### Stage 45 — serialized Finam control-plane lifecycle

- Added one runtime-owned asynchronous lock around Finam authentication, contract refresh, account reconciliation, and market-data start/stop operations. Concurrent UI actions can no longer interleave REST control-plane work against one mutable JWT/account context or race a contract refresh against stream startup.
- The lock covers account discovery and the complete account+orders snapshot pair at the runtime boundary; the adapter's existing session lock and JWT pinning remain the lower-level protection for each snapshot.
- Added an application-runtime concurrency test that launches two account reconciliations simultaneously and proves discovery/account/orders requests execute as two complete, non-overlapping sequences. Both results must remain complete, account-scoped and consistent, and the local PAPER ledger remains intact.
- This is coordination only: Finam operations remain read-only except existing metadata discovery, PAPER remains local-simulator-only and disabled by default, and LIVE routing remains disabled.


### Stage 46 — Futures console status polling and action-state integrity

- Added a three-second status refresh while the console tab is visible; polling pauses in background tabs and refreshes immediately when the operator returns.
- Added an in-flight guard so slow status requests cannot overlap. Polling is also suspended while an operator action is executing, preventing stale status responses from racing action results.
- Added a visible last-success timestamp and an explicit refresh-error indicator without replacing the last known good status payload.
- Centralized action busy tracking. PAPER start/stop buttons are recalculated from authoritative worker/readiness state after each status refresh, so action completion cannot accidentally re-enable a control that must remain disabled.
- Preserved manual-only PAPER start, local simulator execution, fail-closed readiness, and disabled LIVE routing. No trading or signal logic changed.
- Added source-level regression checks for polling cadence, visibility handling, in-flight protection, freshness/error feedback and PAPER button-state integrity.


### Stage 47 — closed-runtime control-plane guards

- Contract refresh and market-data startup now reject requests after runtime shutdown with the stable FUTURES_RUNTIME_CLOSED reason, before touching broker/feed state.
- The existing Finam connection action remains a harmless status read after closure and cannot construct a new broker client.
- Added regression coverage for post-close connect/refresh/feed-start attempts and shutdown after an already-disarmed PAPER worker.
- This closes a lifecycle edge case without changing the normal startup sequence, manual PAPER controls, local simulator boundary, or LIVE-disabled policy.


### Stage 48 — serialized, retryable runtime shutdown

- Concurrent shutdown requests now coalesce behind a dedicated lifecycle lock; only one feed-stop operation runs and subsequent completed close calls are no-ops.
- Shutdown cleanup always clears the active broker connection state and closes raw-volume diagnostics, even if feed shutdown raises. The completion flag is set only after a successful stop, so a later close call can retry an interrupted feed shutdown.
- Added regression coverage for concurrent/repeated close and retry after a transient feed-stop failure.
- No changes to trading startup, explicit PAPER arming, simulator-only execution, broker order submission or LIVE policy.

- Stage48 CI follow-up: test doubles now implement the market manager's synchronous `status()` contract as well as asynchronous `stop()`; the production runtime lifecycle code was not weakened or bypassed.


### Stage 49 — exactly-once market-feed disconnect transitions

- The runtime disconnect callback is now emitted exactly once for each successfully established Finam WebSocket session, even though both the reconnect exception handler and task-finally cleanup may run.
- Queue draining, stream-generation invalidation and freshness reset remain idempotent on every cleanup pass; only the side-effecting runtime callback is deduplicated.
- Extended the reconnect integration test to verify one callback on the first disconnected session and one callback when the recovered session is explicitly stopped.
- This prevents duplicate PAPER disarm/research reset transitions without weakening disconnect safety or automatic reconnect behavior.


### Stage 50 — bounded market-feed queue backpressure and fail-closed recovery

- Added a validated enqueue deadline for the bounded WebSocket event queue. If non-coalescible events (including trades) cannot be accepted before the deadline, the stream exits the current session and enters the existing disconnect/reconnect path instead of blocking its receive loop indefinitely.
- Preserved same-symbol order-book coalescing as the first overflow response; the deadline is used only when safe coalescing cannot free capacity.
- Exposed the stable MARKET_DATA_QUEUE_SATURATED diagnostic, reset stream-generation state through the existing disconnect path, and wired the timeout to the central Futures market-data configuration with a conservative default.
- Added regression coverage for invalid timeout values, bounded saturation failure and continued order-book coalescing.
- No events are silently declared processed, no stale feed can keep PAPER ready, and all execution remains local PAPER simulator only; LIVE routing stays disabled.


### Stage 51 — market-feed recovery diagnostics

- Added a dedicated cumulative queue-saturation counter so operators can distinguish bounded-queue overload from ordinary rejected/stale events.
- A successful WebSocket handshake now clears the previous session's active transport error while preserving cumulative incident counters; status no longer reports an old disconnect as the current error after recovery.
- Extended queue saturation regression coverage to verify the incident counter. Existing fail-closed reconnect and freshness reset behavior is unchanged.
- No trading behavior, PAPER arming, broker order routing or LIVE policy changed.


### Stage 52 — market-feed queue pressure telemetry

- Added bounded-queue diagnostics for configured capacity, observed high-watermark, enqueue timeout and age of the latest saturation incident.
- High-watermark advances only after an event is accepted into the queue; rejected/saturated events cannot inflate accepted-depth telemetry.
- Queue pressure metrics reset at a fresh manager start and remain available across reconnects within the same run, alongside the cumulative saturation counter.
- Extended regression coverage for accepted queue depth and saturation diagnostics. No queue policy, event ordering, readiness threshold, or execution behavior changed.


### Stage 52 CI correction

- Corrected the queue-saturation regression fixture to fill the queue through the manager's enqueue path rather than mutating its internal asyncio queue directly.
- This makes the high-watermark assertion exercise the same accepted-event instrumentation used in production; queue behavior and runtime code are unchanged.

### Stage 53 — preserve WebSocket ingress timestamps through event extraction

- Propagated the socket-ingress monotonic timestamp from each Finam DATA envelope into every extracted order-book and instrument-trade event before enqueue.
- This aligns the producer field with the consumer freshness contract, so queue delay is measured from actual socket receipt rather than an absent/default timestamp.
- Added a WebSocket-to-consumer integration regression test proving a real DATA envelope reaches research with a valid receive timestamp and refreshes book health instead of being discarded as stale.
- No freshness thresholds, trading signals, PAPER controls, broker order routing, or LIVE policy changed.

### Stage 54 — idempotent market-stream disconnect invalidation

- Made stream-generation invalidation, queue draining and feed-freshness reset idempotent across the WebSocket exception path and task-finally cleanup.
- A successfully established/recovered handshake re-arms exactly one invalidation for its session; duplicate cleanup no longer increments the generation twice or repeats session cleanup.
- Added regression coverage for duplicate disconnect cleanup and successive recovered sessions.
- Disconnect still invalidates all prior-session data and PAPER readiness remains fail-closed. No trading signal, order routing, or LIVE behavior changed.


### Stage 55 — fail-closed disconnect transport state and full feed recovery

- Made the disconnect transition itself clear the connected flag, rather than relying on each caller to do so first. Any direct, exception-path or shutdown cleanup now exposes a disconnected state before callbacks run.
- Added a multi-contract recovery test proving a successful reconnect restores transport connectivity but does not restore prior-session freshness.
- PAPER readiness returns only after fresh order-book and trade observations have been processed for every subscribed contract.
- No freshness thresholds, contract metadata, strategy decisions, order execution or LIVE policy changed.


### Stage 56 — deterministic market-feed shutdown and ingress fencing

- Shutdown now drains accepted but unprocessed events after both stream and consumer tasks have stopped, balancing every queue task counter so `queue.join()` cannot remain blocked by abandoned events.
- Ingress is fenced as soon as the stop event is set; late callbacks are counted as session-dropped and cannot repopulate the queue during shutdown.
- Added regression coverage for pending-event drain, queue task accounting, late-ingress rejection and reopening ingress for a fresh explicit session.
- This is lifecycle/telemetry hardening only. No strategy, risk thresholds, contract metadata, PAPER fills or LIVE execution policy changed.


### Stage 57 — serialized market-data start/stop and clean restart

- Added an application-level concurrency regression test for simultaneous market-feed starts and a stop request while startup is still in flight.
- Verifies the control-plane lock creates exactly one manager, prevents duplicate stream starts, serializes stop after startup, and permits a later explicit start to create a fresh manager rather than reusing the stopped session.
- The test also exercises orderly cleanup after the restarted session. No automatic PAPER re-arm, strategy/risk change, contract inference, broker order routing, or LIVE enablement.


### Stage 58 — strict market-event type validation at ingress and consumer

- Added an explicit allowlist for Futures order-book and instrument-trade event types.
- Unsupported event types are rejected before queue admission and counted separately; the consumer repeats the check as defense in depth for malformed/internal queue writes.
- Added regression coverage proving unsupported event types never reach research callbacks and do not inflate valid book/trade counters.
- No strategy, feed freshness thresholds, contract metadata, PAPER execution, broker order routing, or LIVE policy changed.

### Stage 60 — изоляция некорректных Finam payloads

- Ошибки разбора конкретного сообщения и неожиданные типы результата extractor больше не должны ронять WebSocket-цикл и запускать ненужное переподключение.
- В очередь допускаются только словари событий; исключения extractor, не-коллекции и повреждённые элементы учитываются как rejected.
- Добавлены unit-регрессии для исключения extractor, некорректного результата и смешанного списка событий.
- Не менялись торговая логика, readiness, риск, PAPER-модель, контрактные метаданные или LIVE-политика.

 
### Stage 61 — точная диагностика повреждённых WebSocket-кадров

- Добавлен единый декодер WebSocket-кадров для handshake и потока данных: некорректный JSON и JSON не-объектной формы учитываются отдельно и не обрывают соединение.
- Неизвестный тип DATA-подписки получает отдельный счётчик; известные heartbeat/event сообщения не считаются ошибками.
- Обработчик extractor ограничен ожидаемыми ошибками разбора payload. Неожиданные внутренние RuntimeError больше не скрываются и проходят в штатный контур транспортной ошибки.
- Добавлены регрессии на повреждённый JSON, неверную форму envelope и проброс неожиданной ошибки extractor.
- Не менялись подписки, стратегия, freshness/readiness, риск, PAPER-исполнение, контрактные метаданные или LIVE-политика.


### Stage 62 — диагностика полноты отправки подписок

- Для каждого типа потока и каждого контракта фиксируются ожидаемые и успешно отправленные SUBSCRIBE-запросы.
- При частичной ошибке отправки статус сохраняет список контрактов, для которых запрос не был отправлен; исключение отправки не подавляется и ведёт в существующий reconnect-контур.
- Диагностика явно указывает broker_acknowledged=false: успешная запись в WebSocket не выдаётся за подтверждение подписки со стороны Finam.
- Readiness по-прежнему определяется свежими обработанными рыночными данными для каждого контракта; отправка запроса сама по себе readiness не открывает.
- Стратегия, риск, PAPER-исполнение, контрактные метаданные и LIVE-политика не менялись.

 
### Stage 63 — привязка диагностики подписок к поколению WebSocket

- Диагностика SUBSCRIBE помечает поколение потока, в котором были выполнены отправки, и отдельно показывает, относится ли запись к текущему поколению.
- При разрыве соединения успешные отправки прошлого сокета остаются видимыми как исторические (`current=false`), а новая попытка подключения начинает чистый учёт до handshake.
- Частичная отправка в новом поколении не наследует успешные запросы старой сессии; после reconnect статусы REQUESTED/PARTIAL/NOT_REQUESTED относятся только к текущей попытке.
- Добавлена регрессия на полный цикл: отправка → disconnect/invalidation → новая попытка с нулевым числом отправок.
- `broker_acknowledged` остаётся false; readiness требует свежих обработанных данных. Торговая логика, риск, PAPER-исполнение и LIVE-политика не менялись.

 
### Stage 64 — диагностика рыночных данных по каждому контракту в UI

- В панели Futures добавлено отдельное представление по каждому выбранному контракту: свежесть стакана и сделок, возраст последних наблюдений, готовность market-data и причины блокировки.
- Для каждого контракта отображается факт отправки SUBSCRIBE по стакану и сделкам; данные помечаются неактуальными, если относятся к предыдущему поколению WebSocket.
- В общей строке видны подключение, поколение потока и глубина очереди; отдельно указано, что broker ACK не подтверждён.
- Полная исходная диагностика сохранена в раскрываемом блоке. Динамические данные вставляются через `textContent`, не через HTML-разметку.
- Добавлены проверки шаблона на вывод контрактной свежести, причин readiness и состояния подписок. Пороговые значения, алгоритмы, PAPER-контроль и LIVE-политика не менялись.
- Дополнительно: пустой набор диагностик подписок не трактуется UI как «текущий»; до первой фактической попытки подключения состояние остаётся неопределённым/неподтверждённым.

 
### Stage 65 — readiness требует актуальных и полных SUBSCRIBE-запросов

- Готовность каждого контракта теперь требует не только свежих обработанных стакана и сделок, но и актуального журнала отправки подписок в текущем поколении WebSocket.
- Отдельно блокируются неотправленная подписка стакана, неотправленная подписка сделок и устаревшая диагностика предыдущего поколения.
- В per-symbol status добавлен объект `subscriptions` с признаками актуальности и успешной клиентской отправки каждого типа запроса.
- Общий readiness получает явные причины `SUBSCRIPTION_DIAGNOSTICS_NOT_CURRENT` и `SUBSCRIPTION_REQUESTS_INCOMPLETE`; отправка запроса не трактуется как broker ACK.
- Добавлены регрессии на отсутствие журнала, частичную отправку и полный комплект подписок; тест восстановления моделирует повторную отправку после reconnect.
- Изменение только ужесточает fail-closed gating. Порог свежести, стратегия, риск, PAPER-модель и LIVE-политика не менялись.

### Stage 66 — единая конфигурация очереди и согласованность readiness

- Вынесены queue_capacity и max_queue_depth_for_ready в FUTURES_MARKET_DATA; значения по умолчанию сохранены: 5000 и 100.
- Runtime валидирует параметры до запуска потока, передаёт их менеджеру и использует тот же порог при расчёте PAPER readiness. Устранено расхождение между порогом менеджера и жёстко заданным 100 в runtime.
- В диагностике очереди отображается фактический порог готовности рядом с ёмкостью и high-watermark.
- Добавлены регрессии на разные допустимые пороги, превышение порога, несогласованную конфигурацию ёмкости и видимость порога в статусе.
- Поведение по умолчанию не меняется; стратегия, freshness-пороги, риск, PAPER-модель и LIVE-политика не менялись.

### Stage 67 — явное подтверждение приёма события runtime

- Контракт обработчика событий допускает явный False: менеджер не обновляет feed freshness для события, которое runtime отклонил, и учитывает его в rejected. Старые обработчики, возвращающие None, сохраняют совместимое поведение.
- Runtime принимает оба варианта названия потока сделок (INSTRUMENT_TRADE и INSTRUMENT_TRADES); plural-вариант нормализуется только для Research, исходное событие остаётся доступно raw-диагностике.
- Добавлены регрессии на явный отказ runtime и на plural alias.
- Не менялись пороги свежести, стратегия, риск, PAPER-модель, контрактные метаданные и LIVE-политика.


### Stage 68 — строгая привязка очереди к поколению WebSocket

- Consumer больше не принимает внутренние/тестовые события без `_stream_generation`: отсутствие маркера, неверный тип (включая bool) и поколение старого сокета приводят к `session_dropped`.
- Маркер поколения назначается только на транспортном ingress (`_enqueue`); fallback на текущее поколение удалён, чтобы внутреннее событие не могло случайно обойти fencing.
- Существующие тесты stale timestamp и invalid event type явно задают текущее поколение, а отдельная регрессия подтверждает отказ события без маркера и отсутствие обновления feed freshness.
- Никакие freshness-пороги, стратегия, риск, PAPER-модель, контрактные данные и LIVE-политика не менялись.


### Stage 69 — регрессии fencing и полного восстановления подписок

- Расширен consumer-тест: `bool`, строковое, отсутствующее и будущие значения поколения, а также `None` отклоняются; ни одно событие не обновляет feed freshness.
- Сквозной тест реального reconnect теперь проверяет увеличение поколения, актуальность subscription ledger именно нового поколения и полный повторный SUBSCRIBE по обоим потокам для каждого контракта.
- Проверяется, что диагностический REQUESTED не выдаётся за broker ACK; `broker_acknowledged` остаётся false.
- Не менялись алгоритмы reconnect/backoff, freshness-пороги, стратегия, риск, PAPER-модель и LIVE-политика.


### Stage 70 — сквозная регрессия lifecycle disconnect/reconnect

- Добавлен интеграционный тест, связывающий реальный FuturesMarketDataManager с runtime callback и Research: disconnect инвалидирует поколение, очищает очередь и Research snapshot, а старые данные не восстанавливают feed health.
- После моделируемого handshake новая subscription ledger привязана к новому поколению; только свежие события стакана и сделок возвращают readiness.
- Проверяется, что восстановление потока и readiness не запускают и не вооружают PAPER без отдельной команды оператора.
- Производственная логика, пороги freshness, reconnect/backoff, стратегия, риск, PAPER-исполнение и LIVE policy не менялись.


### Stage 71 — дедупликация сделок в Research и целостность OHLC

- FuturesTradeBarBuilder теперь учитывает trade_id: повторный ID в пределах ограниченного окна отклоняется до изменения временных watermark и OHLC.
- Окно дедупликации согласовано с trade_window FinamOrderFlowShadow (по умолчанию 200; нижняя граница 10), работает отдельно для каждого контракта и очищается при reset/reconnect.
- Добавлены регрессии на повтор ID с более поздней временной меткой, отсутствие загрязнения high/close, независимость контрактов, ограничение памяти и сброс окна.
- Пороги свежести, стратегия, риск, PAPER-исполнение, контрактные данные и LIVE policy не менялись.


### Stage 72 — согласование Research validation и feed freshness

- Runtime теперь обновляет счётчик принятых событий и raw-volume diagnostics только после явного подтверждения Research; отклонённая сделка возвращает False в MarketDataManager и не освежает PAPER feed health.
- Research различает корректную сделку без доступного стакана (она допустима для OHLC и freshness) и некорректное событие; для стакана отсутствие валидного snapshot считается отказом.
- Размер Finam-сделки проверяется как положительное целое количество до изменения OHLC; это закрывает случай, когда цена попадала в бары при некорректном размере.
- Параметр trade_id_history теперь принимает только положительное конечное целое значение; добавлены проверки дробных, строковых, bool и нечисловых значений.
- Изменения не ослабляют readiness/freshness thresholds, не меняют стратегию, риск, PAPER sizing или LIVE policy.


### Stage 73 — атомарная проверка optional trade fields

- До изменения OHLC Research проверяет типы optional полей Finam trade: side и trade_id. Это предотвращает ложное принятие malformed print через fallback snapshot уже существующего стакана.
- Исправлен fallback размера: null/отсутствующий size корректно использует quantity, согласованно с FinamOrderFlowShadow.
- Добавлены тесты, что некорректные optional поля не меняют OHLC и не обновляют feed freshness, а quantity fallback работает.
- Не менялись пороги свежести, контрактные единицы, стратегия, риск, PAPER sizing и LIVE policy.


### Stage 74 — согласованность fallback quantity и acceptance marker

- FinamOrderFlowShadow теперь использует quantity, если size отсутствует **или равен null**; это согласует order-flow с Research и не теряет валидную сделку в аналитике потока.
- При ожидаемой ошибке нормализованной обработки Research явно сбрасывает last_ingest_accepted, исключая остаточный признак успеха.
- Добавлены регрессии на null-size fallback и сброс acceptance marker при ошибке order-flow.
- Не менялись дедупликация, freshness-пороги, стратегия, риск, PAPER sizing, контрактные метаданные или LIVE policy.


### Stage 75 — безопасный повторный запуск MarketDataManager

- При повторном start после завершившейся WS-задачи менеджер теперь отменяет и дожидается старого consumer/stream task до создания новой сессии.
- Это исключает оставшийся в ожидании старый consumer и конкурирующую обработку очереди после восстановления менеджера.
- Добавлен регрессионный тест terminal stream + orphan consumer + restart.
- Не менялись подписки, freshness-пороги, торговая логика, риск, PAPER sizing и LIVE policy.


### Stage 76 — атомарный fallback размера Finam trade

- В extractor INSTRUMENT_TRADES fallback на quantity/tradeSize/volume выполняется только при отсутствующем или null предыдущем поле.
- Явный ноль и пустая строка в приоритетном поле размера больше не маскируются вторичным полем и отклоняются как некорректная сделка.
- Добавлены регрессии на zero/empty masking и допустимый fallback при null/отсутствии size.
- Не менялись timestamps/freshness, стратегия, риск, PAPER sizing, контрактные метаданные и LIVE policy.


### Stage 77 — fail-closed parsing of exchange timestamps

- Numeric, numeric-string and protobuf timestamps now share a bounded epoch conversion path.
- NaN/Infinity and epochs outside the platform datetime range are normalized to a controlled ValueError; malformed events cannot leak OverflowError/OSError into the market-data consumer.
- Added regression coverage for non-finite values, extreme positive/negative epochs, numeric strings, ISO timestamps and protobuf seconds.
- No freshness thresholds, event ordering rules, strategy, risk, PAPER sizing, contract metadata or LIVE policy changed.


### Stage 78 — совместимость OHLC с одинаковыми exchange timestamps

- FuturesTradeBarBuilder принимает несколько различных сделок с одинаковой биржевой временной меткой, если receive-monotonic строго возрастает.
- Защита от действительно более старых биржевых событий сохранена; повтор trade_id по-прежнему отклоняется до изменения OHLC и watermark.
- Добавлены регрессии на агрегацию одинаковых timestamp и на сохранение дедупликации при совпадении timestamp.
- FinamOrderFlowShadow уже допускал равные event timestamps при строгом порядке получения; Research OHLC теперь согласован с этим контрактом.
- Не менялись freshness/readiness thresholds, торговая логика, риск, PAPER sizing, контрактные метаданные или LIVE policy.


### Stage 79 — согласование forward markout с порядком биржевого потока

- Forward evaluator допускает равные exchange timestamps для отдельных последовательно полученных сделок.
- Строго возрастающий receive-monotonic остаётся обязательным; timestamp, который движется назад, отклоняется.
- Регрессии проверяют обновление MFE на равной временной метке и отсутствие загрязнения sample более старым событием.
- Горизонты forward evaluation, комиссии, slippage и правила завершения sample не менялись.


### Stage 80 — fail-closed parsing timestamp forward-evaluator

- Forward evaluator использует ограниченное преобразование Unix epoch: NaN/Infinity и значения за диапазоном datetime отклоняются как контролируемый ValueError, включая платформенные OSError.
- Protobuf seconds/nanos разбираются через Decimal; nanos должны быть конечным целым числом в диапазоне [0, 1e9). Переполнение и некорректные поля не выходят за границы market-data consumer.
- Numeric strings поддерживаются наравне с числовыми epoch и ISO timestamp; bool не принимается как epoch.
- Некорректные входы учитываются как invalid_market_event и не создают/не изменяют forward samples.
- Добавлены регрессии на числовые строки, ISO, protobuf, NaN/Infinity, экстремальные положительные/отрицательные epoch и некорректные nanos.
- Порядок событий Stage 79, горизонты, комиссии, slippage, стратегия, риск, PAPER sizing и LIVE policy не менялись.


### Stage 81 — строгая типизация входных флагов forward evaluator

- received_monotonic больше не принимает bool как числовые 0/1; сохраняется проверка конечности и положительного значения.
- is_trade должен быть настоящим bool: строковые и числовые псевдофлаги отклоняются, а не трактуются по truthiness.
- Некорректные типы учитываются через invalid_market_event до изменения состояния sample.
- Добавлены регрессии на bool receive clock, нулевой/бесконечный clock и неboolean trade flags.
- Fail-closed timestamp parsing Stage 80, event ordering, readiness, стратегия, риск, PAPER sizing и LIVE policy не менялись.

### Stage 82 — строгая валидация конфигурации forward evaluator

- Горизонты принимаются только как непустая последовательность положительных целых значений; bool, дроби, строки, нули, отрицательные значения и дубликаты отклоняются вместо скрытого int-приведения или дедупликации.
- Порядок корректных горизонтов по-прежнему нормализуется сортировкой.
- max_records теперь обязан быть положительным целым числом (не bool) и покрывать количество горизонтов; исключены неявные дробные/строковые значения и ошибки deque на старте.
- max_horizon_lateness_sec проверяется на bool, некорректное преобразование, NaN/Infinity и отрицательные значения; корректные числовые строки сохранены для совместимости.
- Верхний economics-контейнер проверяется как Mapping; некорректная запись отдельного инструмента диагностируется как config error и не мешает загрузке остальных инструментов.
- Добавлены регрессии на типы/границы горизонтов, ёмкость, lateness и частично повреждённую economics-конфигурацию.
- Действующие значения по умолчанию и корректные конфигурации не меняются; расчёт markout, комиссии, slippage, стратегия, риск, PAPER sizing и LIVE policy не затронуты.

### Stage 83 — сохранение типов входных timestamp на границе Research

- Устранено предварительное преобразование `received_monotonic` через `float()` в `FuturesResearchShadow._observe_forward`.
- Forward Evaluator теперь получает исходный тип события и может отклонить bool до числового преобразования; ранее `True` превращался в `1.0` и обходил защиту Stage 81.
- Отсутствующее/ложное значение по-прежнему передаётся как нулевой sentinel и отклоняется валидатором как невалидное время.
- Добавлен интеграционный тест адаптера Research → Forward Evaluator: проверяются счётчик `invalid_market_event` самого evaluator, отсутствие активных образцов и отсутствие скрытого преобразования bool. Обычный отказ валидатора возвращается пустым результатом, а не исключением, поэтому счётчик исключений Research adapter не увеличивается.
- Изменение не затрагивает OHLC, order-flow, торговые сигналы, PAPER pipeline и execution policy.

### Stage 85 — единая проверка источника price_cost

- Согласована fail-closed проверка `price_cost_source` в Forward Evaluator с контрактной моделью: `none`, `null`, `n/a` и их варианты с пробелами/регистром больше не считаются подтверждённым источником.
- Переменная tick ladder не загружается в forward economics, если `price_cost` сопровождается placeholder-источником; контракт остаётся вне списка активной экономики с диагностикой config error.
- Добавлены регрессии на все placeholder-источники и на корректный регистр/пробелы у реального идентификатора источника.
- Не менялись формулы PnL, spread/slippage/fee, торговая логика, риск, PAPER sizing, contract metadata и LIVE policy.

### Stage 84 — защита от коллизий economics symbol normalization

- Устранён last-write-wins при совпадении нормализованных Finam symbols из разных ключей economics mapping.
- При повторном символе запись удаляется из активной economics-конфигурации и помечается диагностической ошибкой `duplicate economics symbol`; evaluator не выбирает произвольный tick/fee/slippage набор.
- Добавлен тест на алиас без суффикса и полное имя Finam, нормализующиеся к одному контракту.
- Неоднозначная экономика работает fail-closed: forward samples для такого символа не стартуют. Остальные уникальные контракты продолжают работать.


### Stage 86 — диагностика активных forward horizons

- Диагностика Forward Evaluator теперь показывает количество активных samples по каждому символу и число незавершённых samples по каждому горизонту.
- Счётчики горизонтов вычисляются из фактического состояния активных samples: завершённые и пропущенные горизонты не учитываются как ожидающие.
- Добавлены регрессии на полный цикл sample: все горизонты ожидают, первый завершён, затем sample полностью закрыт.
- Это только наблюдаемость: сроки горизонтов, правила пропуска, формулы PnL, spread/slippage/fee, входные условия, риск, PAPER sizing и LIVE policy не менялись.


### Stage 87 — строгая валидация expiry gate

- `validate_contract_for_entry` теперь проверяет тип даты до сравнений: `datetime`, строки и отсутствующее значение возвращают контролируемый blocker, а не потенциальный TypeError.
- Буфер запрета новых входов перед экспирацией принимает только целое неотрицательное число; bool, дроби, строки и None отклоняются единым `INVALID_EXPIRY_BUFFER`.
- Нулевой буфер остаётся допустимым явным значением. Добавлены параметризованные регрессии на ошибочные типы и граничный случай.
- Не меняются расчёт PnL/margin, сами expiry thresholds при корректной конфигурации, стратегия, риск, PAPER sizing и LIVE policy.


### Stage 87 CI correction

- Исправлен пропущенный импорт `datetime` в `futures/economics.py`: проверка типа даты экспирации теперь выполняется без `NameError`.
- Ошибка проявлялась во всех путях PAPER readiness/entry, использующих `validate_contract_for_entry`; связанные падения сквозных тестов были каскадными.
- Повторный запуск полного CI обязателен перед продолжением модернизации.


### Stage 88 — строгая типизация contract registry readiness

- FuturesContractRegistry.readiness больше не сравнивает дату последней торговли с datetime, строкой или числом: невалидный тип возвращает INVALID_EXPIRY_VALIDATION_DATE без исключения и без ложного CONTRACT_EXPIRED.
- Проверка freshness стакана больше не принимает bool как числовые monotonic clock или max age; bool в receive timestamp также блокируется как BOOK_RECEIVE_TIMESTAMP_INVALID.
- Сохранена совместимость с корректными датами и существующими числовыми строками для freshness-параметров.
- Добавлены регрессии на ошибочные типы expiry date, bool freshness policy и bool receive clock.
- Не меняются фактические пороги freshness, расчёты PnL/margin, стратегия, риск, PAPER sizing и LIVE policy.


### Stage 89 — изоляция discovery diagnostics contract registry

- Реестр делает глубокую копию входных discovery diagnostics при refresh: последующая мутация исходного mapping/вложенных списков вызывающей стороной не меняет состояние реестра.
- diagnostics() возвращает независимый глубокий snapshot; потребитель UI/API/логирования не может изменить внутренние данные через вложенные объекты ответа.
- Добавлена регрессия на мутации обеих границ (вход и выход) для вложенных dict/list.
- Контрактные факты, полнота каталога, readiness, freshness, PnL/margin, стратегия, риск, PAPER sizing и LIVE policy не меняются.


### Stage 90 — атомарная readiness-проверка стакана

- Метод readiness_with_book удерживает registry lock на всём протяжении проверки: контрактные спецификации, полнота каталога и ожидаемый символ стакана теперь относятся к одному поколению refresh.
- Перед чтением полей проверяется тип стакана; произвольный mapping/object/string возвращает BOOK_INVALID, а не вызывает AttributeError и не обходит fail-closed gate.
- Добавлена регрессия на несколько неверных типов book input.
- Пороги freshness, расчёты PnL/margin, контрактная модель, стратегия, риск, PAPER sizing и LIVE policy не меняются.



### Stage 91 — атомарная публикация поколения contract registry

- Подготовка нового состояния реестра полностью завершается до публикации: глубокая копия discovery diagnostics и timestamp создаются до изменения активных полей.
- Если копирование diagnostics завершается ошибкой, прежнее поколение контрактов, catalog completeness, diagnostics и updated_at остаются неизменными.
- Добавлена регрессия с намеренно некопируемым вложенным объектом.
- Сохранены блокировки чтения/записи, правила readiness/freshness, контрактные факты, PnL/margin, стратегия, риск, PAPER sizing и LIVE policy.


### Stage 91 CI correction

- Исправлен тест атомарности refresh: добавлен отсутствовавший импорт `pytest`, необходимый для проверки ожидаемого исключения при deepcopy diagnostics.
- Ошибка была только в тестовом файле; production-проверка Stage 91 прошла отдельно. Повторный полный CI обязателен.


### Stage 92 — согласованность readiness и валидация структуры стакана

- Обычный readiness теперь удерживает registry lock на всём чтении спецификации и catalog completeness; результат не может смешивать поколения refresh.
- PAPER book gate проверяет тип/значение symbol и строгий boolean snapshot; malformed внутренние уровни стакана отклоняются как BOOK_INVALID вместо AttributeError/IndexError.
- Добавлены регрессии на согласованность состояния и повреждённые поля OrderBookState.
- Торговые пороги, контрактные факты, PnL/margin, стратегия, риск, PAPER sizing и LIVE policy не менялись.



### Stage 93 — fail-closed верхний вход session calendar

- Некорректный top-level session calendar (не Mapping) больше не выбрасывает исключение при построении PAPER readiness: возвращается явный blocker `SESSION_CALENDAR_INPUT_INVALID`, а контракты остаются неготовыми.
- Внутренний пустой календарь используется только для безопасной диагностики; он не подменяет расписание и не разрешает запуск.
- Добавлены регрессии на list/string/integer вместо calendar mapping и проверка сохранения `execution_started=False` / `execution_routed=False`.
- Не менялись расписания биржи, контрактные данные, пороги freshness, комиссии, PnL/margin, стратегия, риск, PAPER sizing и LIVE policy.



### Stage 93 CI correction

- Полный CI выявил, что пустой list `[]` превращался в пустой dict через `session_calendars or {}` до валидации, поэтому ожидаемый blocker не добавлялся.
- Убран truthy-fallback: только `None` означает отсутствие календаря; любой переданный неверный тип, включая пустой list, проходит строгую валидацию и блокирует readiness.
- Исправление проверяется полным CI на актуальном HEAD.
### Stage 94 — устранение коллизий ключей session calendar

- Нормализованные дубликаты символа контракта больше не приводят к выбору последнего профиля: соответствующий символ блокируется с `SESSION_CALENDAR_SYMBOL_DUPLICATE`.
- Некорректная запись профиля для известного символа теперь диагностируется как `SESSION_CALENDAR_PROFILE_INVALID`, а не маскируется под отсутствие календаря.
- Дубликаты weekday после нормализации ключей и дубликаты special-session date отклоняются (`WEEKDAY_DUPLICATE`, `SPECIAL_SESSION_DATE_DUPLICATE`).
- Добавлены регрессии на коллизии регистра/пробелов символа, смешанные int/string ключи дня недели, эквивалентные date/string даты и не-Mapping профиль.
- Корректные расписания и правила выбора праздничных/специальных сессий не меняются; неоднозначный календарь остаётся fail-closed.
### Stage 95 — укрепление PAPER execution и immutable fee policy

- PAPER execution теперь проверяет `FuturesContractSpec` до чтения полей и отклоняет повреждённые контейнеры bids/asks и элементы глубины контролируемой ошибкой, а не случайным `AttributeError`.
- Bool больше не принимается как monotonic clock или max-book-age (Python считает bool подклассом int); это закрывает обход freshness-проверки через `True`/`False`.
- `FuturesPaperRiskConfig` копирует fee mapping и публикует его как read-only snapshot; внешняя мутация исходного словаря и запись через конфигурацию не меняют комиссии активной PAPER-сессии.
- Добавлены регрессии на bool timestamps/age, повреждённые уровни стакана, неверный contract spec и неизменяемость fee schedules.
- Формулы fill/slippage/fees, sizing, риск-пороги, торговые сигналы, контрактные факты и LIVE routing policy не менялись.


### Stage 96 — строгая валидация границы PAPER pipeline и operator control

- PAPER pipeline проверяет типы candidate ID, signal timestamp, contract, scenario, торговой даты и контейнеров до чтения вложенных полей.
- Bool больше не преобразуется в числовые monotonic clock / max-book-age; bool receive clock стакана блокируется до float-преобразования.
- Тип стакана проверяется до доступа к symbol/flags; некорректный объект получает безопасный blocker без создания ордера.
- Конфигурационные политики и durable store валидируются при создании pipeline.
- disarm требует непустую временную метку до изменения latch; ошибочный вызов не меняет armed state.
- Добавлены регрессии на bool clock, malformed candidate и атомарность невалидного disarm.
- Формулы исполнения, комиссии, slippage, sizing, риск-пороги, торговые сигналы, контрактные данные и LIVE routing policy не менялись.


### Stage 97 — selected PAPER contour, verifiable specifications and market-event delivery

- Runtime readiness and market-feed health now gate only exact Finam symbols explicitly selected in the futures unit map. Unselected catalog instruments remain visible with CONTRACT_NOT_SELECTED_FOR_PAPER but cannot block a correctly selected contract.
- Extended the full application PAPER-start regression with one selected RTSX contract and an additional discovered-but-unselected contract. The test continues through the local worker, risk gate, simulator and durable ledger, including disarm on feed disconnect and explicit manual restart.
- Contract registry diagnostics now expose price tick and variable tick bands, metadata source, quantity unit/step, contract size, separate long/short initial margin values and both expiration dates. Discovery diagnostics count the completeness of price/PnL/margin/tradability fields and cross-check provenance; adapter regression verifies Finam/MOEX enriched sample values.
- Market-data status now separates received, enqueued and processed order-book/trade events, queue saturation, stale/session drops, callback rejects/errors, and intentional full-book snapshot coalescing. A lost trade print or failed delivery is visible as DEGRADED; full reconstructed book replacement is reported separately as an intentional state refresh.
- The delivery report is scoped to the local WebSocket consumer. Without provider sequence numbers the client cannot prove there were no omissions upstream before arrival.
- CI tests cover local delivery accounting, safe snapshot coalescing, trade queue saturation and full selected-contract PAPER lifecycle. They cannot substitute for a continuous 2–3 hour Finam JWT/data-feed soak in the deployed environment.
- No contract facts, strategy, risk thresholds, fill/PnL/commission formulas or execution routing were changed. LIVE remains disabled; PAPER is still a local simulator only.


### Stage 98 — непрерывный acceptance soak для реального Finam → PAPER контура

- Добавлен отдельный `FuturesPaperSoakMonitor`: запуск требует минимум два уникальных точных `SYMBOL@MIC`, работающий PAPER worker, активный Finam market-data feed и согласованный финансовый журнал.
- Runtime запускает фоновый sampler с настраиваемыми длительностью (по умолчанию 2 часа), периодом выборки (5 секунд), максимально допустимым разрывом (15 секунд), минимальным числом контрактов (2) и пределом очереди.
- На каждой выборке проверяются оба свежих потока каждого выбранного контракта, подключение WebSocket, локальная delivery integrity, нулевые потери/отбрасывания/ошибки/переполнение/ожидающие события, монотонность счётчиков, отсутствие разрыва наблюдения, активный PAPER worker, отсутствие worker/position-management ошибок и согласованность SQLite ledger.
- Любое нарушение завершает прогон как FAILED с конкретной причиной; ручная остановка до истечения периода имеет статус STOPPED и никогда не считается успешной. PASSED возможен только после полного времени и достаточного числа чистых выборок.
- Отчёт фиксирует число выборок, максимальную глубину очереди, delivery-счётчики, PAPER orders/fills proxy через order status, открытые позиции, комиссии, реализованный PnL и резерв ГО. Сам монитор не создаёт/не отменяет ордера и не меняет торговую политику.
- Добавлены API start/stop и кнопки в Futures console. Контроль запускается отдельно после ручного запуска PAPER; закрытие приложения прерывает прогон как FAILED, автоматический старт PAPER не добавлен.
- Добавлены unit-тесты на минимальный набор контрактов, чистое завершение, потерю событий, stale feed, ошибки worker/ledger, counter reset, пропуск sampling interval и ручную остановку.
- Ограничение протокола сохранено: отсутствие provider sequence numbers не позволяет доказать upstream gaplessness; отчёт проверяет локальную доставку от WebSocket ingress до consumer.
- Никакие торговые сигналы, размеры позиции, риск-пороги, комиссии, PnL/fill формулы, contract metadata и LIVE policy не изменялись. `execution_routed=false`, PAPER остаётся локальным симулятором.


## Завершено: автоматическое подключение и упрощение интерфейса

- Подключение Finam, получение JWT, каталог и спецификации запускаются автоматически в lifespan приложения.
- В read-only режиме автоматически собираются стаканы и сделки максимум по 15 подтверждённым торгуемым RTSX-контрактам.
- Торговые сессии обновляются из Finam по точному символу контракта и MIC.
- Интерфейс заменён единой рабочей панелью без сырых JSON-дампов и ручного подключения/обновления.
- Лог `data/futures/futures.log` автоматически ротируется.
- PAPER по-прежнему запускается вручную; маршрутизация реальных заявок отключена.


### Stage 99 — Finam-only provider boundary (19 December 2026)

- Removed the unreachable legacy MOEX ISS/reference enrichment block from `exchange/finam_asset_metadata.py`; active contract discovery now returns normalized Finam metadata directly.
- Removed MOEX-specific session calendar names. Contract-specific dated schedules are sourced only from authenticated Finam schedule responses; unrecognized session types remain non-tradable.
- Removed automatic external exchange-fee enrichment. The user-provided Finam `Стратег` broker commission (0.01% turnover) remains separate from exchange fees; unknown fee components block PAPER.
- Raw Finam WebSocket order-book and trade sizes remain unverified provider-native units. Research diagnostics may retain them, but PAPER requires `CONTROLLED_RECONCILIATION` evidence before treating them as contract quantities.
- The prior fast Futures CI run at `31ab4327` passed, but its full-regression job was skipped. CI must be rerun against the post-migration commits before operational PAPER testing.


### Stage 100 — fee attribution and strict order/report reconciliation (19 December 2026)

- Added explicit exchange-fee and broker-turnover-commission amounts to every simulated fill. Their sum must equal the recorded fill fee; both market-depth and passive-limit simulators produce the same auditable structure.
- PAPER execution-report JSON is versioned. The service validates the fee components before persisting an order/report and replays the persisted component values during recovery. Missing legacy attribution is a hard recovery blocker, not a reason to synthesize values.
- Extended the ledger audit with strict production switches. Futures runtime requires every stored order to have an execution report and requires versioned per-fill fee attribution before recovery, after recovery and during periodic audits.
- Regression tests cover component arithmetic, partial/passive fills, malformed fee splits, missing reports, legacy reports without fee attribution and strict runtime calls.
- The exchange-fee schedule remains independently verified per exact contract. Finam's Strateg broker commission is not treated as an exchange fee. Market-data size units remain blocked pending controlled reconciliation; Finam trade_lot_size is not used as proof of the units in OrderBook/trade market-data messages.
- No market-data provider, strategy parameters, risk limits, simulated order routing or LIVE execution policy is relaxed. Long PAPER soak remains gated on a live Finam acceptance review and green CI.
