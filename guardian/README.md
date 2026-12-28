# Piluitus Guardian (foundation stage)

Guardian is a separate local Python process for observing a user-started Piluitus PAPER run. It is not imported by the trading application and has no access to strategy decisions or order routing.

## Stage 1 scope

Implemented:
- validated TOML configuration restricted to `paper_diagnostic`;
- Guardian-owned SQLite event journal and key/value state;
- explicit lifecycle state machine with fail-closed transitions;
- read-only PID existence observation;
- command-line configuration validation, local store initialization, telemetry inspection, and redacted incident-bundle creation;
- a versioned, atomic JSON telemetry snapshot written by Piluitus every two seconds in PAPER mode;
- a bounded append-only JSONL event journal for newly observed deterministic signal verdicts, closed PAPER trades, and changed balance snapshots;
- Guardian-side validation of snapshot schema, timestamp freshness, PID, and PAPER-only mode.

Intentionally not implemented or enabled:
- stopping, starting, signaling, or attaching control handles to Piluitus;
- market/trade collectors or trigger evaluation;
- Guardian does not control process or order routing; the separate, explicit Piluitus PAPER diagnostic flag is implemented as described below;
- automatic process control, GitHub cleanup, CI polling, ChatGPT browser automation, or automatic code recovery. GitHub incident upload is available only through an explicit CLI flag.

These omissions are deliberate safety boundaries. Stage 1 cannot affect a running trading process.

## Telemetry bridge

Piluitus writes `guardian_data/telemetry.json` (override with `PILUITUS_GUARDIAN_TELEMETRY_PATH`) using atomic replace. Guardian reads the path configured by `[telemetry].snapshot_path` in `guardian.toml`. Keep both paths aligned if the environment override is used.

The snapshot includes PID/heartbeat timestamp, PAPER session and trading status, Finam stream connectivity, selected symbols and BBO freshness, bounded signal-flow counters, active positions, recent closed trades, balance/PnL fields, risk state, market-queue depth, current run ID, log file locations, and the latest completed-trade timestamp (when available). The companion `events.jsonl` journal records each newly observed deterministic signal verdict with its decision/status/rejection reasons, each newly observed closed PAPER trade with available economics and exit reason, and a balance snapshot only when its values change. Its path is exposed as `diagnostics.events_path` in the snapshot. Strategy counters are explicitly marked as the current interval since the runtime's last log flush; they are not cumulative session totals. The event journal also records observed risk thresholds: three/five consecutive losses, the daily-loss threshold crossing (including log-only diagnostic mode), and equity drawdown at/above its configured limit. These are Guardian observations tagged `guardian_enforcement=log_only`; each record separately captures the actual Piluitus entry-gate status and block reason. Repeated observations are deduplicated until the condition clears or its effective state changes. The daily PnL value is exposed only after the risk manager has calculated it from the closed-trade ledger and available open-position PnL, matching the runtime guard calculation. The event journal is append-only within a run and capped at 10 MiB, retaining one rotated `.1` segment. Event IDs are marked as seen only after a successful append, so transient write failures are retried. Missing trade economics (fees, slippage, gross/net PnL) remain absent/null rather than being reconstructed from incomplete fields. The Piluitus runtime now has a separate opt-in setting, `PILUITUS_PAPER_DIAGNOSTIC_MODE=True` (in the local `.env`). It is valid only when `PAPER_TRADING=True`; invalid boolean text or a non-PAPER combination fails startup/config loading. In this mode, the RiskManager records but does not enforce the three-loss cooldown, five-loss hard-stop threshold, daily-loss limit, or equity-drawdown limit. The actual thresholds and observed values remain available to Guardian telemetry, including daily-loss crossings when the runtime remains ACTIVE. Outside this mode, existing enforcement is unchanged. The setting does not disable position sizing, instrument-level execution circuit breakers, stop/exit management, data-quality gates, startup/state integrity, reconciliation, or fail-closed behavior on risk-check errors. Guardian's `log_only` labels describe its observation/action only; the runtime mode is independently configured and is exposed as `risk.diagnostic_mode` in the telemetry snapshot. Protective-timeout observation/enforcement remains a future Guardian block, not implemented here. The exchange session-open flag remains `null` because no authoritative session-calendar value has yet been connected. Guardian must not infer that the market is open from a connected feed.

Read the latest snapshot with:

```powershell
python -m guardian inspect-telemetry --config guardian.toml
```

A missing, malformed, stale (older than 15 seconds), unsupported, or non-PAPER snapshot is rejected. This command is read-only.

## Requirements

Python 3.11+ (uses the standard-library `tomllib`, `sqlite3`, and `dataclasses`). No Guardian package is added to the trading runtime requirements.

## Usage

From the repository root:

```powershell
python -m guardian validate-config --config guardian.toml
python -m guardian init-store --config guardian.toml
python -m guardian incident --config guardian.toml --reason "describe the incident"
# Add --upload only when the bundle has been reviewed and is ready to send.
```

The SQLite database is created under `guardian_data/` by default. Keep this directory local and do not commit runtime databases.

## Configuration invariants

- Only `paper_diagnostic` mode is accepted.
- LIVE trading is explicitly forbidden.
- The 120-minute no-trade threshold is configured but not evaluated yet.
- Loss-streak and total-loss triggers are constrained to `log_only`.
- Protective timeout enforcement must remain disabled.
- State-integrity checks, process watchdog, and emergency-shutdown policy cannot be disabled.

The configured emergency-shutdown policy is declarative only in this stage; there is no process-control implementation.


## Incident bundles and GitHub handoff

The `incident` command creates a bounded ZIP under `guardian_data/incidents/`. It includes the current telemetry snapshot, eligible text logs listed by telemetry, a manifest with SHA-256 hashes, and a `CHATGPT_REQUEST.md` handoff prompt. Common bearer tokens, API keys, passwords, JWTs and secrets are redacted before packaging.

Only files that resolve inside the project directory are eligible. Individual logs are capped at 15 MiB and the total archive at 30 MiB. SQLite databases, Redis/AOF data, environment files, and arbitrary external paths are deliberately excluded in this first implementation. Local diagnostic originals are never moved or deleted.

Uploading is explicit, not automatic:

```powershell
$env:PILUITUS_GITHUB_TOKEN = "<fine-grained token with Contents: read/write>"
python -m guardian incident --config guardian.toml --reason "Finam feed stopped" --upload
```

The uploader is hard-restricted to `Fedor-Sumkin/Piluitus`, branch `refactor/project-structure`, and `test-logs/guardian/incidents/`. The token is read only from the process environment and is never written to the archive. Pushes that modify only `test-logs/**` are excluded from the stock code CI workflow. ChatGPT submission remains a separate authenticated handoff step; the bundle contains the exact request text but Guardian does not automate a browser session yet.


## Identity-checked graceful PAPER stop (opt-in)

The stop path is disabled by default. It never uses PID-only termination, OS terminate/kill calls, or forceful signals.

To enable the local control channel, set a strong random `PILUITUS_GUARDIAN_CONTROL_TOKEN` in the local environment used by Piluitus and Guardian, then explicitly set `safety.process_control_enabled = true` in `guardian.toml`. Keep `[control].base_url` pointed at the local loopback address and actual Piluitus port. The endpoint rejects non-loopback clients, missing/invalid tokens, LIVE mode, and any mismatch in PID, run ID, or PAPER session ID.

Run:

```powershell
python -m guardian stop-paper --config guardian.toml
```

The runtime first persists a PAPER maintenance lock and discards queued non-emergency market candidates. If any PAPER position, unresolved position, or in-flight execution remains, it reports `draining` and leaves the process running so the existing PAPER exit monitor can finish its work. Repeat the command after positions are closed. Only when positions and tracked operations are clear does the app request Uvicorn graceful shutdown. This requires starting the app with `python main.py`; externally managed Uvicorn servers are not stopped.

This is an explicit operator command in this stage. Automatic trigger-to-stop orchestration, forced termination, and automatic restart are not enabled. If the endpoint is unavailable or identity cannot be verified, Guardian fails closed and does not signal the process.


## Automatic incident response (configurable)

The watchdog now evaluates a bounded automatic response cycle. A persistent loss of the market stream is treated as a stop-level technical incident only after the configured grace period; transient disconnects do not immediately trigger a stop. A stale or missing telemetry heartbeat is recorded and packaged when possible, but it is never used to send a process-control request because the process identity is no longer fresh.

Configuration:

```toml
[automation]
incident_bundles_enabled = true
upload_incidents_enabled = false
market_disconnect_grace_seconds = 30
```

Local incident bundles are enabled by default. GitHub upload remains separately opt-in and requires `PILUITUS_GITHUB_TOKEN`. Graceful PAPER stop is separately controlled by `safety.process_control_enabled` and `PILUITUS_GUARDIAN_CONTROL_TOKEN`; it is attempted only with a fresh PAPER snapshot and the existing PID/run/session identity checks. If the runtime reports `draining`, Guardian retries the authenticated request on subsequent cycles while the snapshot remains fresh. It does not force-kill Piluitus and never restarts it. No-trade timers are intentionally not promoted to stop triggers while authoritative market-session and eligible-opportunity signals are unavailable.
