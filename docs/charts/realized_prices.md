# Realized price

Average price at which the circulating supply last moved, per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_realized_prices` |
| Field | `realised_price` |

Realized price is realized capitalisation divided by total supply, where
realized capitalisation values each account's balance at that account's own
cost basis rather than at the current price.

## Calculation

The job walks the daily account snapshots from the oldest to the newest and
keeps a cost basis, in USD per CCD, for every account:

- An account seen for the first time gets the day's CCD/USD rate as its basis.
- When an account's balance rises, the basis becomes the weighted average of
  the old basis on the old balance and that day's rate on the increase.
- When a balance falls, the basis is left unchanged.

```
realised cap   = sum over accounts of balance x basis
total supply   = sum over accounts of balance
realised price = realised cap / total supply
```

Every increase is treated as a purchase at that day's rate. The method and the
worked steps are described in
[Realized Prices](../projects/timed_services/statistics_realized_prices.md).

The daily rate comes from the stored historical CCD/USD rates. On a day with no
stored rate the job uses a fixed fallback of 0.01703143 / 0.91 USD, a rough
estimate of the price paid in the pre-sale.

## Aggregation

A valuation at an instant. Grouping by week or month uses **the last day in
the period**.

## Distinctions

Not a market price. It moves when balances rise, because each increase is a
purchase at that day's rate, and an account's basis is not touched when its
balance falls or the coins move on to another account. A balance held for years
stays at its old basis. It is an approximate average cost basis of the supply,
not a realised-profit measure.

## Provenance

| | |
|---|---|
| Producer | Dagster `realized_prices` asset, nightrunner |
| Frequency | one document per day |
