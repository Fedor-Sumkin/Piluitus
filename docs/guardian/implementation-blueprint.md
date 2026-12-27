# Guardian: implementation blueprint

## Scope and invariants

Guardian is a separate local Python service for the stock PAPER application. It is not imported by the trading runtime and has no role in signal generation, entries, exits, sizing, or strategy decisions.

Repository: Fedor-Sumkin/Piluitus  
Allowed application branch: `refactor/project-structure` only. Never inspect, fetch, merge, or modify `futures`.

Hard invariants:
- PAPER only; LIVE is never enabled by Guardian.
- Preserve all existing protective mechanisms. Diagnostic mode changes enforcement only for explicitly approved PAPER trading protections; it does not delete code or disable process/data/state-integrity safeguards.
- 3-loss, 5-loss, configured PAPER total-loss threshold and their configured cooldowns are observed and logged as `would_trigger` events, but not enforced in diagnostic mode.
- No-trade trigger: 120 minutes of eligible trading time, only while the market session is open, market data is fresh, the engine is ready, and eligible opportunities are being observed. Persist the exact eligibility intervals and reasons the timer is paused.
- Technical integrity failures, corrupted state, unexpected process death, stale critical market data, and unsafe execution state remain stop conditions.
- Never discard local diagnostic originals. Git diagnostic cleanup must preserve `test-logs/.gitkeep`.

## Operating cycle

1. Attach to the user-started PAPER process and record PID, start time, commit SHA, configuration fingerprint, run ID and heartbeat.
2. Collect read-only process, market-feed, signal, risk, execution, position, PnL, storage and resource telemetry.
3. Evaluate configurable triggers and persist every trigger evaluation.
4. On a stop-level incident, request graceful PAPER maintenance/stop, wait for in-flight work to settle, then terminate only after a bounded timeout.
5. Snapshot all relevant logs, SQLite/Redis/AOF state and metadata. Redact secrets and validate archive contents.
6. Upload the incident bundle under `test-logs/` on `refactor/project-structure`; never upload credentials.
7. Use a separately authenticated browser automation session to submit the incident request to ChatGPT and attach/provide the bundle. Persist delivery state and retry safely.
8. Wait for an explicit completion signal and a linked PR/commit. A natural-language response alone is not proof that code is ready.
9. Poll required CI checks. On failure, attach the failing check/log excerpt to the same incident and request correction. Limit retries and stop for human intervention after the configured cap.
10. After all checks pass, verify PR base/head, merged state, target branch, expected commit, PAPER-only config, absence of LIVE-routing changes, state compatibility and clean local worktree. Only then fetch and fast-forward pull the approved target branch.
11. Start a new PAPER run and verify heartbeat, data readiness and state reconciliation before returning to monitoring.

## Existing integration points identified

- `monitoring/logging_setup.py`: run-scoped and thematic log files; existing file size cap is 15 MB.
- `monitoring/trading_status.py`: deterministic trading status snapshot.
- `monitoring/terminal_status.py`: terminal status display source.
- `storage/db_manager.py`: Redis-backed state and AOF fallback; startup recovery semantics require deeper review before restart automation.
- `strategy/paper_startup_gate.py`: PAPER integrity/recovery gate; do not bypass.
- `execution/execution_layer.py`, `risk/risk_manager.py`, `risk/risk_limits.py`: distributed protection and execution constraints; complete call-site inventory required before diagnostic-mode changes.
- `main.py`: FastAPI app, lifespan, WebSocket dashboard and PAPER maintenance endpoints. Guardian must not import this module; run Piluitus as a child process and use a narrow authenticated/local control interface.
- `.github/workflows/tests.yml`: CI currently runs pytest and pip check; Ruff is configured non-blocking and should be reviewed separately.

## Proposed package boundary

`guardian/`
- `__main__.py`: service entry point
- `config.py`: validated configuration
- `models.py`: incident/run/trigger records
- `state_store.py`: Guardian-owned SQLite state and outbox
- `process.py`: PID/heartbeat/graceful-stop/start lifecycle
- `collectors/`: logs, process, market, trades, positions, PnL, storage and host metrics
- `triggers.py`: configurable detection and eligibility clocks
- `diagnostics.py`: redaction, manifest, archive and integrity checks
- `github.py`: upload/cleanup, PR and CI polling
- `chatgpt_browser.py`: Playwright adapter; no passwords stored by Guardian
- `recovery.py`: guarded fetch/fast-forward/restart
- `service.py`: finite-state orchestration

Guardian dependencies should be isolated in a dedicated optional requirements file or package extra, not added to the trading runtime's mandatory dependencies.

## Configuration defaults to validate

- mode: `paper_diagnostic`
- no-trade eligible-time threshold: 120 minutes
- 3 consecutive losses: log-only
- 5 consecutive losses: log-only
- PAPER total-loss threshold: log-only
- configured loss cooldown: record intended duration; do not enforce in diagnostic mode
- critical technical/state-integrity stops: enabled
- auto-recovery: disabled until all safety checks and human-reviewed dry runs pass
- CI correction attempts: bounded; on exhaustion remain stopped

## Required implementation gates

Before any automatic restart is enabled:
- document exact startup cleanup/archive behavior and prove no PAPER history is lost;
- identify authoritative sources for closed trades, open positions, realized/unrealized PnL and market freshness;
- prove graceful stop drains in-flight execution and persists state;
- ensure a diagnostic-only log upload does not trigger code CI unnecessarily;
- require CI success and branch/commit identity checks;
- test crash recovery, duplicate incident delivery, network outage, ChatGPT timeout, CI red, malformed archive, dirty local worktree and stale branch;
- verify LIVE routing remains disabled in code, configuration and environment.

## Open design decision

The no-trade trigger should not infer an opportunity from the absence of trades alone. The stock strategy must expose a deterministic opportunity/readiness signal, or Guardian should report a two-hour no-trade observation for analysis without stopping the run. Confirm the authoritative opportunity signal during implementation.
