# Piluitus Guardian (foundation stage)

Guardian is a separate local Python process for observing a user-started Piluitus PAPER run. It is not imported by the trading application and has no access to strategy decisions or order routing.

## Stage 1 scope

Implemented:
- validated TOML configuration restricted to `paper_diagnostic`;
- Guardian-owned SQLite event journal and key/value state;
- explicit lifecycle state machine with fail-closed transitions;
- read-only PID existence observation;
- command-line configuration validation and local store initialization.

Intentionally not implemented or enabled:
- stopping, starting, signaling, or attaching control handles to Piluitus;
- market/trade collectors or trigger evaluation;
- changes to trading protections or enforcement;
- GitHub upload/cleanup, CI polling, ChatGPT browser automation, or automatic code recovery.

These omissions are deliberate safety boundaries. Stage 1 cannot affect a running trading process.

## Requirements

Python 3.11+ (uses the standard-library `tomllib`, `sqlite3`, and `dataclasses`). No Guardian package is added to the trading runtime requirements.

## Usage

From the repository root:

```powershell
python -m guardian validate-config --config guardian.toml
python -m guardian init-store --config guardian.toml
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
