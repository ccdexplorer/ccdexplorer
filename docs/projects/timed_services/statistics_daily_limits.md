## Goal

The goal of this service is to find, for every day, how much CCD an account needs to hold to be among the 100 or the 250 largest accounts.

## Data used

The day's snapshot of every account, stored as `accounts.csv` in the accounts repo (see [Accounts](accounts.md)). The field read is `total_balance`, in CCD.

## Calculation

The accounts are sorted by `total_balance`, largest first, and numbered from zero.

- `amount_to_make_top_100` is the balance of the account at position 100, which is the 101st largest account. An account needs more than this to rank among the top 100.
- `amount_to_make_top_250` is the balance of the account at position 250, which is the 251st largest, with the same meaning for the top 250.

If the snapshot holds no more accounts than the position, the value is stored as `0.0`.

The document is stored in the `statistics` collection, with `_id` `<date>-statistics_daily_limits`.

## Where is this data used?

The [Daily limits chart](../../charts/daily_limits.md).

## Location

`nightrunner - daily_limits`
