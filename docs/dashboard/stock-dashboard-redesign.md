# Stock PAPER dashboard redesign

## Goal

Replace the obsolete AI/VLLM verdict-centric presentation with a readable, information-dense operational dashboard for the deterministic stock scalper. The desired visual direction is a compact dark terminal with clear status colors, legible metrics, live session duration and useful diagnostics. The Futures branch must not be accessed; use the user's description of that UI as design guidance only.

## Current runtime clarification

The backend stock runtime is deterministic. The former RSS news parser, external model server and RAG service are retired and must not be presented as running or required dashboard services. Historical verdict/shadow records may still contain compatibility fields, but those fields do not indicate live model inference. Do not design new dashboard status cards for retired services.

## Current frontend findings

- Main page: `interface/templates/index.html` (single HTML/CSS/JavaScript template, approximately 35 KB).
- Maintenance page: `interface/templates/maintenance.html`.
- Frontend transport: `/ws/frontend`.
- Current initial WebSocket packet includes balance, news, `verdicts_history`, active positions, closed trades and trading status.
- Live events include `MARKET_UPDATE` with signal-verdict-shaped payload, `EXECUTION_UPDATE`, `TABLES_UPDATE`, `TRADING_STATUS` and `NEWS_UPDATE`.
- The UI labels its main panel as AI/consilium verdicts and renders `verdicts_history`; this should be removed from the primary experience. Do not remove deterministic signal diagnostics or their persisted data from the backend.
- Existing useful data sources include deterministic signal diagnostics, decision diagnostics, signal lifecycle, shadow outcomes, execution/economics audit, PAPER performance, reconciliation and market-feed diagnostics.

## Proposed dashboard information architecture

1. Header: PAPER mode, process state, broker/feed connectivity, current branch/commit, session duration, last update and Guardian state.
2. Capital and performance strip: initial deposit, free cash, deployed capital, realized PnL, open PnL, net PnL, fees and drawdown. Distinguish realized from floating values.
3. Market readiness: feed heartbeat/age, quote freshness, universe/active symbols, session state, queue depth, worker health and data gaps.
4. Strategy activity: signals evaluated, entry candidates, accepted/rejected candidates, rejection reason buckets, shadow/potential opportunities and time since last trade.
5. Risk/protection telemetry: loss streak, daily loss, each triggered protection, configured action and effective mode (`log_only` versus enforced). Make diagnostic mode explicit.
6. Active positions: ticker, side, quantity, entry, mark, unrealized PnL, SL/TP, age and reconciliation status.
7. Closed trades: recent history, gross/net result, fees, slippage, hold time and exit reason.
8. Event timeline: errors, feed reconnects, trigger events, protection would-trigger records, order lifecycle and Guardian incident state.
9. Resource panel: CPU, RAM, process uptime, queue/worker metrics; host/GPU values only when collected reliably.
10. News can remain secondary/collapsible if its data is still operationally relevant.

## Design and implementation constraints

- Russian labels and compact, readable typography.
- Green/amber/red semantics reserved for actual state; neutral metadata stays subdued.
- Responsive desktop and phone layouts; avoid wide tables on narrow screens.
- Remove LLM/consilium verdict panel and obsolete verdict-specific JavaScript rendering from the UI.
- Preserve deterministic signal reasoning as structured candidate diagnostics, not as AI verdicts.
- Extend the WebSocket contract with explicit typed operational events and versioned payloads; do not repurpose arbitrary legacy fields.
- Keep the frontend WebSocket read-only for telemetry; do not introduce unauthenticated control actions.
- Do not display fabricated metrics. If a backend metric is unavailable, show “—” and identify it as not yet instrumented.
- Keep the maintenance/reconciliation page, but align its visual system with the main dashboard.
- Add frontend rendering/contract tests for initial load, reconnect, missing fields, stale data and mobile rendering.
