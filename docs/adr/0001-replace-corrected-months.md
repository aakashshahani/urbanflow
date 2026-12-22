# 1. Replacing a month the TLC has corrected

Date: 2026-12-22

## Problem

`fact_trips` merged on `trip_key`. A merge adds and updates rows but never removes any, so a trip
missing from a corrected file stayed in the fact. And only new months plus the newest one were
processed, so a corrected older month was not read at all.

## Options

1. **Delete the month, then insert it again.** Simple, but the two steps are separate commits:
   readers can see the month missing, and a failure in between leaves it missing.
2. **Rebuild the whole fact every time.** Always right, but the cost grows with every month kept.
3. **Delete only the trips silver no longer has, then merge.** Chosen.

## Decision

The build takes the months to reprocess (`--vars '{"months": [...]}'`; Airflow passes the ones it
loaded). A pre-hook deletes the trips of those months that silver no longer has, then the normal
merge runs. A month silver has no rows for is left alone, so losing bronze cannot empty the fact.

## Consequences

- Readers never miss a valid trip. Between the two commits they can only miss a withdrawn one.
- An interrupted run is repaired by running it again.
- Someone who re-ingests an old month by hand must name it. Bronze has no load time to detect it from.
- The delete was tested on Trino only. The Athena branch has the same SQL but has not been run,
  because the AWS stack is torn down.

Checked on January and February 2024 (5,778,263 trips): with 145,240 raw January rows withdrawn, the
old rule left the fact stale and naming January removed them. Restoring January gave the same row
counts, sums and key checksum as before.
