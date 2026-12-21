# Finam Futures market-data volume unit reconciliation

## Current conclusion

The Finam API schema does not declare the measurement unit for the market-data
order-book size fields or the per-trade size field consumed by Piluitus.
Therefore the units for ORDER_BOOK.buy_size, ORDER_BOOK.sell_size and
INSTRUMENT_TRADES.Trade.size remain UNVERIFIED. Raw values must not be converted
into contracts, lots or underlying units until the exact field semantics are
confirmed by Finam.

## Keep these Finam metadata fields separate

| Finam field | Meaning | Piluitus field |
| --- | --- | --- |
| GetAsset.lot_size | Number of instrument units in one exchange lot | exchange_lot_size |
| GetAssetParams.trade_lot_size | Account-specific trading-lot parameter | account_trade_lot_size / quantity_step |
| GetAsset.future_details.contract_size | Underlying amount represented by one futures contract | contract_size |
| OrderBook.Row.buy_size/sell_size | Size at a book level; the schema does not state its unit | Raw book observations only |
| Trade.size | Trade size; the schema does not state its unit | Raw trade observations only |

The first three are reference/trading metadata, not proof of the unit of the
last two. In particular, contract_size is never a book or trade volume
multiplier. An exchange-lot value or a trading-lot value must not be copied
blindly into book_lot_size or trade_size_multiplier.

## Official references checked

- Finam quick start, instrument and trading parameters:
  https://api.finam.ru/getting-started/bystryy-start/nayti-instrument-i-proverit-torgovye-parametry/
- Finam gRPC schema, MarketDataService:
  https://github.com/FinamWeb/finam-trade-api/blob/main/proto/grpc/tradeapi/v1/marketdata/marketdata_service.proto
- Finam REST order-book schema:
  https://api.finam.ru/docs/rest/

## Exact confirmation required from Finam

Send Finam support the following request for the RTSX futures market-data
subscription, naming the exact symbols currently selected in Piluitus
(SIH7@RTSX and CRH7@RTSX):

> Please confirm the exact measurement unit and conversion rule for the
> following fields returned by Finam Trade API for futures traded on RTSX:
>
> 1. WebSocket ORDER_BOOK: buy_size and sell_size for each depth level.
> 2. WebSocket INSTRUMENT_TRADES: Trade.size for an individual market trade.
> 3. REST GET /v1/instruments/{symbol}/orderbook: buy_size and sell_size.
>
> For each field, is the value expressed in futures contracts, exchange lots,
> underlying-asset units, or another unit? If it is not already in contracts,
> please provide the exact per-symbol conversion factor to contracts and
> clarify whether it varies by instrument, trading mode or account.
>
> Please also confirm whether the volume in Finam historical/intraday bars
> uses the same unit as Trade.size, and provide one numeric example for
> SIH7@RTSX and CRH7@RTSX.

A general statement that order quantity is expressed in pieces is not enough:
the response must explicitly cover the market-data fields above.

## Evidence required before changing the unit map

Store the written provider response or controlled reconciliation dossier with
the support case/reference, response date, exact field names, exact contract
symbols, declared unit and conversion rule. Review book and trade fields
independently: the order-book multiplier and trade-size multiplier need not
be identical.

Only after this evidence is available may the exact-symbol entries in
FUTURES_ORDER_FLOW_UNITS be configured with explicit multipliers and
CONTROLLED_RECONCILIATION evidence. Keep the existing PAPER gates enabled.
Do not set allow_provisional_market_data_units_for_paper to true.

Until Finam gives a field-specific answer, the dashboard shows the exchange lot
size, account trading-lot parameter and contract size beside raw observations,
while both market-data unit assignments remain UNVERIFIED.
