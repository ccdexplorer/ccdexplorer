# Active addresses

Distinct addresses that sent or received in a period.

## Source

| | |
|---|---|
| Collection | `statistics` |
| Types | `statistics_unique_addresses_v2_daily`, `..._weekly`, `..._monthly` |
| Fields | `unique_impacted_address_count.address`, `.contract`, `.public_key` |

Three series: native accounts, smart contracts, and CIS-5 public keys. The
`public_key` field appears only in documents from after CIS-5 wallets existed
and is absent earlier.

## Calculation

For each day, week or month the job takes every address impacted by a
transaction in that period's blocks and counts the **distinct** ones. Rewards
paid to accounts are not counted: effects of type "Account Reward" are left out,
so an account that only received staking rewards is not active.

The category is decided by the length of the canonical address: shorter than 29
characters is a smart contract, 29 to 63 is a native account, and exactly 64 is a
CIS-5 public key. Weeks run Monday to Sunday and months are calendar months.

## Aggregation

This chart does not aggregate. A distinct count cannot be derived from
narrower ones — an address active on Monday and Tuesday is one address for the
week, not two — so the daily, weekly and monthly totals are each computed
upstream over their own period, and changing the grouping **selects a
different collection** rather than combining documents.

The pipeline that builds them is described in
[Unique Active Addresses](../projects/timed_services/statistics_unique_addresses.md).

## Distinctions

Counts addresses that appear in a transaction as sender or as an impacted
party. It is not a count of users: one person may hold many accounts, and one
account may be an exchange serving many.

## Provenance

| | |
|---|---|
| Producer | Dagster `unique_addresses` asset, partitioned by date and grouping (daily, weekly, monthly) |
| Frequency | one document per day, per week and per month |
