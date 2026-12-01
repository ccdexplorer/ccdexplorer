# Cooldown schedule

When the stake that is in cooldown now is released, which accounts it belongs
to, and how that compares with what a day usually releases.

## Source

| | |
|---|---|
| Source | the node's current cooldown state, read when the page is opened |
| Reference line | `statistics`, type `statistics_cooldowns`, field `total_amount` |

This chart is live rather than stored. It shows the schedule as it stands, not
a history. How much was locked on a past day is shown by
[Stake in cooldown](cooldowns.md).

## Calculation

**Bars.** The site asks the API for every account the node lists in the cooldown
state, and for each account the end time and amount of every cooldown entry. Each entry
is placed on the day it ends, and the amounts for one account on one day are
added together.

The horizontal axis runs from today to the day of the last release the node
knows about. Days with nothing to release in between are drawn as zero, so a
quiet stretch is not mistaken for the end of the schedule. Entries that have
already expired are left out, because that stake has come back.

**Stacking.** Each bar is divided into one band per account, largest first, so
a bar of several accounts can be told from one made of a single large one. Only
as many accounts as the colour palette has colours get a band of their own. The
rest are added together as **Other accounts**.

**Dashed line, "average day".** Nothing records what was released. What is
recorded is the balance in cooldown at the end of each day, so the line is
built from that balance in the daily statistics. For each pair of consecutive
days, a fall in the balance counts as a release of that size, and a rise counts
as zero. The line is the average of these over every day in the chosen
lookback, including the days on which nothing was released.

## Reading it

The window selects the lookback the dashed average is measured over: 30 days,
90 days, one year or all history. It does not change the bars, which always
cover today to the last release.

The average is an approximation and tends to understate. Stake entering
cooldown raises the balance on the same day, which hides part of any release
made alongside it.

## Aggregation

None. There is no grouping control, because the days on the axis are release
days, not periods to group by.

## Provenance

| | |
|---|---|
| Bars | API endpoint `/v2/{net}/accounts/cooldown`, backed by the node's cooldown query |
| Average | `statistics_cooldowns`, one document per day from the Dagster `cooldowns` asset |
| Frequency | the bars are live, the average is as fresh as the last nightly run |
