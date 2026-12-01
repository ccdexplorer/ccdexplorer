# Daily limits

CCD required to hold a place in the top 100 and top 250 accounts by balance,
per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_daily_limits` |
| Fields | `amount_to_make_top_100`, `amount_to_make_top_250` |

## Calculation

Each day's snapshot of accounts is sorted by `total_balance`, largest first.
`amount_to_make_top_100` is the balance of the **101st** account in that order,
and `amount_to_make_top_250` that of the **251st**. They are the amounts an
account has to exceed to rank among the top 100 and the top 250. If the
snapshot holds no more accounts than the cut-off, the value is stored as zero.
Amounts are in CCD.

## Aggregation

A threshold in force at an instant. Grouping by week or month uses **the last
day in the period**; the values are not summed or averaged across days.

## Distinctions

A ranking threshold, not a holding. No account necessarily holds exactly this
amount, and the line moves when accounts near the boundary trade places as
well as when balances change.

Accounts are ranked individually. An entity holding several accounts appears
several times.

## Provenance

| | |
|---|---|
| Producer | Dagster `daily_limits` asset, nightrunner |
| Frequency | one document per day |
