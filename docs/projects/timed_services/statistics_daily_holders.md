## Goal

The goal of this service is to count, for every day, how many accounts hold at least a given balance, and how much CCD those accounts hold together.

## Data used

The day's snapshot of every account, stored as `accounts.csv` in the accounts repo (see [Accounts](accounts.md)). The field read is `total_balance`, in CCD, which includes staked and locked CCD.

## Calculation

For each of 13 thresholds, 0, 100, 10 000, 20 000, 50 000, 100 000, 500 000, 1M, 2.5M, 5M, 10M, 50M and 100M CCD, the service stores:

- `count_>=<threshold>`: the number of accounts with `total_balance` greater than or equal to the threshold.
- `amount_>=<threshold>`: the sum of `total_balance` over those accounts, rounded down to a whole CCD.

The thresholds are nested, so every account counted at 100M is also counted at every lower threshold.

The document is stored in the `statistics` collection, with `_id` `<date>-statistics_daily_holders`.

## Where is this data used?

The [Holders chart](../../charts/holders.md).

## Location

`nightrunner - daily_holders`
