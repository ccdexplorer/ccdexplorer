# Stake in cooldown

CCD that a validator or delegator has reduced or removed and that is locked
until it is released, per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_cooldowns` |
| Fields | `cooldown_amount`, `pre_cooldown_amount`, `pre_pre_cooldown_amount` |

Stake that leaves a validator or delegation does not become spendable at once.
From protocol version 7 it waits in a queue of three states: it enters
**pre-pre-cooldown**, moves to **pre-cooldown** at the snapshot epoch and to
**cooldown** at the following payday, and is released when its cooldown
expires. Together the three states are what is locked, and none of it is
spendable, so the chart stacks them.

The chart starts on 30 October 2024, when protocol version 7 reached mainnet.
Before it the node's cooldown streams are empty by definition.

## Calculation

A nightly job reads the chain **at the last block of each day**:

1. It asks the node for every account in each of the three streams. The
   streams are not nested, so an account can be in one and not another, and
   the job takes the union.
2. For each of those accounts it reads the account's cooldown entries and adds
   each entry's amount to the total for its state. One account can hold
   several entries at once, in different states.
3. It stores the three amounts, the number of accounts in each state, and the
   sum of the three as `total_amount`.

Amounts are stored in microCCD and shown in CCD.

## Aggregation

A balance at an instant. Grouping by week or month uses **the last day in the
period**; the values are not summed or averaged across days.

## Distinctions

The balance on a day, not a flow. A fall from one day to the next is stake that
came back, but a rise may hide a release made the same day, because new stake
entering cooldown lifts the balance too. When the stake comes back is shown by
[Cooldown schedule](cooldown_schedule.md).

## Provenance

| | |
|---|---|
| Producer | Dagster `cooldowns` asset, nightrunner |
| Frequency | one document per day |
