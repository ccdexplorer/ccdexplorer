# Agent registries

Agents registered on CIS-8004 registry contracts, per day.

## Source

| | |
|---|---|
| Collection | `statistics`, type `statistics_agent_registry` |
| Field | `agents_registered` |

## Calculation

An agent is registered by minting a token on a registry contract. For each day
the job counts the CIS-2 `mint_event` logged events, in that day's blocks, on
contracts that report support for CIS-8004. The set of registry contracts is
found from the contracts themselves, so a new registry is counted from the day
it is deployed. Each document lists the contracts it counted, which keeps a
change in that set visible in the series.

If no registry contract can be identified, the day is stored as zero.

Data begins on 27 May 2026, when the first such contract appeared. Ranges
before that are empty rather than zero.

## Aggregation

Registrations are events occurring during the period, so grouping by week or
month **sums** the daily counts.

A period covering fewer days than the rest holds a smaller total; such periods
are drawn faded and identified on hover.

## Distinctions

Counts registration events, not agents currently registered. An agent
registered and later removed is counted once, on the day it registered.

## Provenance

| | |
|---|---|
| Producer | Dagster `agent_registry_statistics` asset |
| Frequency | one document per day |
