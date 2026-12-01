# Percentage staked

Share of the total CCD supply that is staked, per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_ccd_classified` |
| Fields | `staked`, `total_supply` |

Both figures are in CCD and are taken from the day's snapshot of every account,
at the day's last block.

- `total_supply` is the sum of every account's balance.
- `staked` is the **validators' own stake only**. The job adds up the staked
  amount of every account that has one, validators and delegators alike, and
  subtracts the stake that delegators have delegated. Delegated stake is stored
  separately, as `delegated`, and is **not** in `staked`.

The percentage therefore leaves out CCD that is staked through delegation.

## Calculation

```
percentage = staked / total_supply × 100      staked = validators' own stake
```

The ratio is taken after aggregation, not before: for a weekly point it is the
week's closing staked amount over the week's closing supply, which is the
share actually in force at that moment. Averaging the daily ratios would give
a slightly different number with no corresponding instant.

## Aggregation

Both inputs are snapshots. Grouping by week or month uses **the last day in
the period**.

## Provenance

| | |
|---|---|
| Producer | Dagster `ccd_classified` asset |
| Frequency | one document per day |
