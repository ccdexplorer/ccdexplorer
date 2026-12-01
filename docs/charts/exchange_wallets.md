# Exchange wallets

Count of known wallets per exchange, per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_exchange_wallets` |
| Fields | one per exchange, as for [CCD on exchanges](ccd_on_exchanges.md) |

## Calculation

For each exchange, the job takes the account addresses ccdexplorer has labelled
as that exchange and counts the **distinct address variants of those accounts
that have appeared in a transaction up to and including that date**. An account
has many aliases that all lead to it, and each alias that was ever used counts
once, which is why the numbers are large.

The count is cumulative. An address that has been seen stays in the count on
later days, so the line can only stay level or rise unless the exchange's labels
change. An address that has never been in a transaction is not counted, because
the count is read from the record of addresses impacted by transactions.

## Aggregation

A count in existence, not a count of events. Grouping by week or month uses
**the last day in the period**.

## Presentation

One line per exchange rather than a stack: the counts are independent of each
other and differ by two orders of magnitude, so a total would be dominated by
whichever exchange issues the most deposit addresses.

## Distinctions

Counts addresses, not customers or balances. Which accounts belong to an
exchange is decided by the labels in force on the day the figure was computed.
A day is computed once and is not recalculated when a label is added, so a new
label shows up as a step in the line.

An exchange issuing a fresh
deposit address per customer will show a rising line regardless of how much
CCD it holds; for the amounts, see [CCD on exchanges](ccd_on_exchanges.md).

## Provenance

| | |
|---|---|
| Producer | Dagster `exchange_wallets` asset, nightrunner |
| Frequency | one document per day |
