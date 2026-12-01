# Network activity

CCD transferred per period, with transactions per second.

## Source

Two collections, joined on the date.

| Series | Collection | Field |
|---|---|---|
| Activity | `statistics`, type `statistics_network_activity` | `network_activity` |
| TPS | `statistics`, type `statistics_mongo_transactions` | `account_transaction` |

A day present in the first but not the second carries no TPS value; the
activity bar is still drawn.

## Calculation

**Activity** is computed nightly from two consecutive daily snapshots of every
account's balance (`total_balance`):

```
movement  = sum over all accounts of | balance today - balance yesterday |
inflation = total CCD in existence today - total CCD in existence yesterday
activity  = max(0, (movement - inflation) / 2)
```

An account that did not exist yesterday counts as having had a balance of zero.
Inflation, the new CCD created by rewards, is taken off because it raises
balances without anything having been moved. The division by two is because
CCD that moves is seen twice, as one account's fall and another's rise. The
result is in CCD.

**TPS** is the account-transaction count divided by the seconds in the period:

```
TPS = account_transaction / (days in the period x 86 400)
```

For a single day that is the count over 86 400 seconds. For weekly and monthly
groupings the divisor grows with the number of days, so the figure is the mean
rate across the period and a week reads on the same scale as a day.

## Aggregation

- **Activity** is CCD moved during the period and is **summed**.
- **TPS** is derived from a summed count divided by the seconds in the period,
  giving the period's mean rate.

## Presentation

Activity is drawn as bars and TPS as a line on a second vertical axis: a rate
below one and an amount in the millions share no useful scale.

## Distinctions

Activity is net, not gross. It compares balances at the end of two days, so CCD
that moves out and back within a day, or through several accounts in turn,
leaves no trace beyond its net effect, and transfers between accounts under one
owner still count. It is a measure of balance change, not of economic value
exchanged or of the number of transfers.

## Provenance

| | |
|---|---|
| Producers | Dagster `network_activity` and `mongo_transactions` assets |
| Frequency | one document per day from each |
