# Finam Futures market-data volume units and price-value rules

## RTSX futures: market-data quantities versus contract metadata

For the supported Finam Trade API market-data mapping on the MOEX FUT / RTSX
board, one market-data lot represents one futures contract. Accordingly,
Finam order-book depth quantities and individual trade sizes are normalized
1:1 to futures contracts for exact, tradable RTSX futures only.

This rule is deliberately separate from three similarly named Finam metadata
fields:

| Finam field | Meaning | Piluitus treatment |
| --- | --- | --- |
| `GetAsset.lot_size` | Number of underlying instrument units in one exchange lot | Preserved as `exchange_lot_size`; it is not a market-data multiplier |
| `GetAssetParams.trade_lot_size` | Account-specific trading-lot / order quantity parameter | Preserved as `quantity_step`; used for order quantity validation only |
| `GetAsset.future_details.contract_size` | Underlying amount represented by one futures contract | Preserved as `contract_size`; never used to scale market-data quantities |
| `OrderBook.Row.buy_size/sell_size` | Market depth size for the supported RTSX futures market-data convention | Multiplier 1 to contracts |
| `Trade.size` | Executed trade size for the supported RTSX futures market-data convention | Multiplier 1 to contracts |

In particular, `GetAsset.lot_size` must **not** be required to equal 1.
For currency futures, the exchange lot can represent 1,000 underlying
currency units, while each market-data lot is still one futures contract.
The exchange-lot field is required to be positive and sourced from
`FINAM_GET_ASSET_LOT_SIZE` as an independent metadata check, but its value
is never applied to the order-book or trade-size multiplier.

The protobuf field comments for `buy_size`, `sell_size`, and `Trade.size`
do not themselves spell out the unit. The RTSX mapping is restricted to the
supported market segment and retains the explicit evidence identifier
`FINAM_OFFICIAL_RTSX_FUTURES_MARKET_DATA_LOTS`. No inference is made from raw
quantity magnitudes or from `contract_size`.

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
- Finam gRPC schema, MarketDataService:
  https://github.com/FinamWeb/finam-trade-api/blob/main/proto/grpc/tradeapi/v1/marketdata/marketdata_service.proto
- Finam REST API documentation:
  https://api.finam.ru/docs/rest/
- MOEX FX futures parameters and contract lots:
  https://www.moex.com/a7235

The field semantics and the RTSX market-segment limitation are kept explicit
because the protobuf field comments alone do not describe the quantity unit.

## PAPER protections that remain unchanged

The unit mapping is not a PAPER bypass. All of the following remain mandatory:

- exact RTSX symbol and positive sourced Finam exchange-lot metadata;
- verified 1:1 Finam RTSX market-data lot-to-contract evidence;
- separate verified client fee schedule for the exact Finam account and contract;
- verified contract tick / price-cost / margin / expiration metadata;
- fresh and valid per-symbol order book and trade tape;
- complete trading calendar and open session;
- verified execution and exit profiles according to the existing policy;
- all portfolio, risk, soak, ledger and delivery-integrity checks.

Do not set `allow_provisional_market_data_units_for_paper` to true.
A verified unit map is not equivalent to PAPER readiness, and it does not
start PAPER by itself.
