# Delegators per pool

Mean number of delegators in a validator pool, per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_classified_pools` |
| Field | `delegator_avg_count_per_pool` |

## Calculation

```
delegators per pool = (all delegators - passive delegators)
                      / (open pools + pools closed to new delegators)
```

Passive delegators are taken out because they are in no pool. A pool that is
closed to new delegators still holds the ones it has, so it counts in the
denominator. Pools closed to everyone hold nobody and are left out. The figure
is therefore delegators per pool a delegator can actually be in.

The value is left unset, not zero, for a day on which the passive count is
unknown.

## Aggregation

The stored value is already an average. Grouping by week or month takes the
**mean of the daily values** over the period, rather than the closing day,
which would discard the rest of the period.

The mean of daily averages is not weighted by pool count and so differs
slightly from recomputing the average over the whole period. The difference is
immaterial while the pool count is stable.

## Provenance

| | |
|---|---|
| Producer | Dagster `classified_pools` asset |
| Frequency | one document per day |
