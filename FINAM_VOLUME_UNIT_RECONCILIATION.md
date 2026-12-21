# Finam Futures market-data volume units and price-value rules

## Confirmed rule for MOEX FUT / RTSX futures

For Finam Trade API market-data subscriptions, the order-book fields
`buy_size` and `sell_size`, and the individual trade field `Trade.size`,
are expressed in instrument lots. For MOEX derivatives on the FUT section /
RTSX board, one lot is one futures contract. Therefore, for an RTSX futures
instrument:

- order-book size: LOTS;
- `Trade.size`: LOTS;
- both streams use the same unit;
- conversion to futures contracts: multiplier `1`.

This documented market-segment rule is applied only to exact Finam futures
symbols ending in `@RTSX`. It must not be generalized to equities, other
sections, other MICs, or unrelated instruments. Equity lot conversion must
use the equity instrument's own lot metadata and its own market-data
semantics.

The generated Piluitus mapping uses separate book and trade evidence fields.
Each must declare the documented Finam evidence identifier and an explicit
multiplier of 1. The runtime only generates that mapping for selected,
tradable RTSX futures whose `GetAsset.lot_size` is exactly 1. The book and
trade conversion factors are both 1; `contract_size` and account
`trade_lot_size` are never used as market-data multipliers.

## Keep Finam metadata fields separate

| Finam field | Meaning | Piluitus field |
| --- | --- | --- |
| `GetAsset.lot_size` | Number of instrument units in one exchange lot | `exchange_lot_size` |
| `GetAssetParams.trade_lot_size` | Account-specific trading-lot / order quantity parameter | `quantity_step` |
| `GetAsset.future_details.contract_size` | Underlying amount represented by one futures contract | `contract_size` |
| `OrderBook.Row.buy_size/sell_size` | Market depth in instrument lots for the supported RTSX futures rule | Raw diagnostic samples + normalized contract quantities |
| `Trade.size` | Executed trade size in instrument lots for the supported RTSX futures rule | Raw diagnostic samples + normalized contract quantities |

The market-data unit comes from the Finam Trade API field semantics for this
market segment, not from inference using `contract_size`. The protobuf field
comments for `buy_size`, `sell_size`, and `Trade.size` themselves do not
spell out the unit; that fact is retained explicitly in the diagnostics.

## Monetary tick value and PnL

Finam `price_cost` is the monetary change in value for one futures contract
when its quote changes by one price point. The money value of the active
minimum price tick is therefore:

`tick_value = active_price_tick * price_cost`

For fixed ticks, `active_price_tick` is derived from `min_step` and
`decimals`. When `min_step` is zero, the adapter uses the applicable
`price_step.step` / `price_step.step_from_threshold` band. For a variable
tick ladder, the value must be calculated using the band that contains the
relevant price; a single low-band tick value must not be reused across bands.

The existing contract model, risk sizing, broker turnover commission, PAPER
fills and exit accounting use the verified `price_cost` and active tick
logic. Do not derive tick value from `contract_size`.

No claim is made here that historical `Bar.volume` uses the same unit as
`Trade.size`; that requires its own field-specific documentation.

## References

- Finam quick start, instrument and trading parameters:
  https://api.finam.ru/getting-started/bystryy-start/nayti-instrument-i-proverit-torgovye-parametry/
- Finam gRPC schema, MarketDataService (field comments):
  https://github.com/FinamWeb/finam-trade-api/blob/main/proto/grpc/tradeapi/v1/marketdata/marketdata_service.proto
- Finam REST API documentation:
  https://api.finam.ru/docs/rest/

The reference implementations using Finam Trade API are part of the evidence
basis for the market-segment interpretation. Keep the official evidence
identifier in each mapping so the dashboard and runtime can explain why the
conversion is 1:1.

## PAPER protections that remain unchanged

The unit change only clears the market-data quantity-unit gate for eligible
RTSX futures. All of the following remain independent and mandatory:

- verified exchange fee schedule for the exact contract;
- verified contract tick / price-cost / margin / expiration metadata;
- fresh and valid per-symbol order book and trade tape;
- complete trading calendar and open session;
- verified execution and exit profiles according to the existing policy;
- all portfolio, risk, soak, ledger and delivery-integrity checks.

Do not set `allow_provisional_market_data_units_for_paper` to true. A verified
unit map is not equivalent to PAPER readiness, and it does not start PAPER by
itself.
