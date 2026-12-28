# Guardian stage 5.3 — read-only process watchdog

## Delivered

- Independent `python -m guardian watch` command.
- Polls the existing atomic PAPER telemetry snapshot at the configured interval.
- Rejects missing, malformed, stale, unsupported, or non-PAPER telemetry.
- Checks the reported PID using read-only process existence observation.
- Persists healthy/incident status and deduplicates unchanged observations in Guardian-owned SQLite.
- `--once` supports a deterministic one-cycle smoke check.

## Safety boundary

This stage does **not** start, stop, signal, attach to, or restart Piluitus. It does not submit orders, change strategy state, or modify Piluitus databases. A `safe_halt` result is Guardian's monitoring state only; it is not a command to terminate the trading process. All automatic process control remains disabled pending separate design, dry-run, and state-preservation gates.

## Local validation

From the repository root:

```powershell
python -m guardian validate-config --config guardian.toml
python -m guardian watch --config guardian.toml --once
python -m guardian watch --config guardian.toml
```

The one-shot command returns exit code 0 only when a fresh PAPER heartbeat and running PID are both observed. Missing/stale telemetry or a missing process returns exit code 1 and records the incident. The continuous command polls until interrupted with Ctrl+C.

A one-shot failure is useful diagnostic output; it is not evidence that the stock trading application itself failed to start. Guardian expects a running PAPER process that already emits the configured snapshot.
