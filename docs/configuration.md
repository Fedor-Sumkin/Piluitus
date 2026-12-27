# Piluitus configuration

## Sources of configuration

- `settings.toml` is the single source of truth for all non-secret operational settings: PAPER/LIVE mode, diagnostic mode, strategy and execution thresholds, risk limits, market-data timing, fees/slippage assumptions, logging, Redis connection address, and web-server binding.
- Local `.env` is reserved for credentials and secrets only: Finam token/account credentials, Telegram bot token, Redis password, and the optional `PILUITUS_GITHUB_TOKEN` used by Guardian incident uploads. The Telegram destination ID (`TG_USER_ID`) is an operational identifier and belongs in `settings.toml`.
- Environment variables no longer override values in `settings.toml`. This is intentional: changing an operational parameter requires editing the TOML file and restarting Piluitus.

## PAPER safety defaults

The committed defaults are `PAPER_TRADING = true` and `PAPER_DIAGNOSTIC_MODE = false`. Diagnostic mode is opt-in and valid only when PAPER mode is enabled. LIVE routing remains prohibited by the current project safeguards.

## Migrating an existing local .env

Before deleting or cleaning old non-secret entries from an existing local `.env`, copy any operator-specific values into the matching key in `settings.toml` under `[parameters]`. In particular, preserve custom deposit, fees/slippage, risk limits, cutoff times, market-data timeouts, worker counts, and strategy thresholds. The repository cannot read a developer's untracked local `.env`; therefore custom local values must be transferred on that machine.

## Editing

Use TOML types: booleans as `true/false`, numeric values without quotes, and strings in double quotes. Keep hard safety ceilings in code; configuration values are validated/clamped where required. Do not put tokens, passwords, or account credentials into `settings.toml`.

## Signal and market-data parameters

Signal-evidence, screener-funnel, trade-flow, and M1-pattern thresholds are also
read from `settings.toml` through `config.get_parameter()`. Examples include
`FUNNEL_*`, `PATTERN_*`, `M1_*`, `TRADE_FLOW_*`, and
`PAPER_BUY_*` / `PAPER_SELL_*`. Environment variables with legacy
`PILUITUS_*` names no longer override these settings. Change the corresponding
TOML value instead; defaults preserve the prior in-code fallback values.


## Deterministic stock signal engine

The stock runtime evaluates candidates locally through the deterministic Signal Engine. Candidate prechecks run before signal scoring and are named `PRE_SIGNAL_*`; their analytical ceilings do not authorize execution. Final PAPER entry checks, fees/slippage validation, risk, sizing, session and execution gates remain separate and stricter. There are no `PRE_LLM_*` settings and no model-server configuration.
