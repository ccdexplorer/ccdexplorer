# CCD on exchanges

CCD held in known exchange wallets, by exchange, per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_ccd_classified` |
| Fields | one per exchange: `bitfinex`, `bitglobal`, `mexc`, `ascendex`, `kucoin`, `coinex`, `lcx`, `gate.io`, `bitmart`, `kraken` |

Balances in CCD, summed over the wallets attributed to each exchange. Attribution
is maintained by ccdexplorer; an exchange wallet that has not been identified
is not counted.

## Calculation

The job reads the day's snapshot of every account's balance (`total_balance`,
taken at the last finalized block of the day). An account counts for an exchange
when its address, shortened to the 29 characters that identify the account
whatever alias is used, is in that exchange's list of labelled addresses. The
field for each exchange is the sum of `total_balance` over those accounts.
Balances include staked and locked CCD.

The same document also holds `total_supply`, `staked`, `unstaked` and
`delegated`, which this chart does not draw.

## Aggregation

A balance is a level. Grouping by week or month uses **the last day in the
period**; summing successive days of a balance would invent CCD.

## Presentation

A stacked area: the band heights are the point, and the outline is total CCD
held across all tracked exchanges. Exchanges can be turned off individually,
which changes the total drawn.

## Distinctions

Covers identified wallets of the listed exchanges only. Movement in the total
reflects deposits and withdrawals, and also any change in which wallets are
attributed. A day is computed once, from the labels in force at that time, and
is not recalculated when a label is added, so a newly labelled wallet shows up
as a step rather than as a change in the past.

## Provenance

| | |
|---|---|
| Producer | Dagster `ccd_classified` asset, nightrunner |
| Frequency | one document per day |
