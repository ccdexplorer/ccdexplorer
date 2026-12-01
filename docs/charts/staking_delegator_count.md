# Delegator count

Accounts delegating stake to a validator pool, per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_classified_pools` |
| Fields | `delegator_count`, `passive_delegator_count` |

Two lines. **All delegators** is every account that has a delegation target in
that day's snapshot of accounts, which includes accounts delegating to the
passive pool. **Passive (of those)** is how many of them delegate passively,
read from the node at the day's final block. The passive line is part of the
first, not beside it: the delegators in validator pools are the difference.

`passive_delegator_count` is absent from days written before it was recorded,
and those days draw only the first line.

## Aggregation

A snapshot. Grouping by week or month uses **the last day in the period**. The
counts are not summed: an account delegating all week is one delegator, not
seven.

## Provenance

| | |
|---|---|
| Producer | Dagster `classified_pools` asset |
| Frequency | one document per day |
