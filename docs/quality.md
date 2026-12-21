# Delivery quality and recovery

Start with `make fixture`. The drill uses only the small, seed 42 synthetic delivery. A new simulation creates an independent lake under `var/incidents/<scenario>/run-*/`. The latest marker selects the most recent completed simulation for that scenario. Keep the same INCIDENT value across commands.

```sh
make simulate INCIDENT=records
make investigate INCIDENT=records
make recover INCIDENT=records
```

The simulator succeeds only when the expected control fires. Investigate reads the attempt journal and, for held deliveries, the check summary and counts by table and rule. Recover verifies the corrected Gold projection against **every original boarding column** using EXCEPT ALL in both directions, including multiplicity. It reruns the delivery and requires the same committed path. These drills leave the normal lake and Iceberg catalog untouched.

## Incident guide

| INCIDENT | Impact and evidence | Recovery |
| --- | --- | --- |
| missing | Absent bookings directory. Bronze cannot assemble the delivery. Check FAILED in attempts.tsv. | Restore the complete fixture and retry. |
| empty | A valid zero-row bookings file would remove all passengers. EMPTY_SOURCE stops publication. | Replace the empty export with the complete fixture. |
| volume | A 5,000-row bookings extract agrees with its manifest but violates the independent 10,000-row baseline. Look for VOLUME_DROP. | Restore all bookings. |
| schema | Missing aircraft seats makes capacity checks impossible. Schema drift fails before conversion. | Restore the contracted integer seats column from the fixture. |
| records | Conflicting status invalidates a flight and its dependants. Extra schedule, booking and boarding rows exercise individual rules. Inspect the HELD quarantine. | Replay the pristine export as a new batch. Keep the rejected snapshot. |
| late | A deliberately strict 1% late budget holds otherwise valid traffic. Look for LATE_LIMIT with no row rejects. | Simulate a policy review by evaluating the same bytes under the default policy in a separate review directory. The original hold remains. |
| interrupt | A controlled exception after staging READY and before the directory rename simulates an interrupted writer. No visible committed batch exists. | Retry the same incoming files, reuse verified Bronze and rebuild from scratch. |

For source failures, preserve available bytes in incoming. Complete deliveries passing the checksum and manifest controls also have a Bronze copy. No synthetic row is fabricated for a missing file. A failed stage can retain a hidden directory for investigation. Readers must only select committed 64-character hex directories with READY status. The journal records UTC time, input path, state, policy and path or error in tab-separated fields. A hard kill may leave START without a terminal entry. This local journal assumes one writer.

## Inspect the evidence

For the records drill, use DuckDB from the repository root. Replace RUN with the folder name printed by the command. Filter by sourceTable to separate primary faults from downstream rejects.

```sql
SELECT sourceTable, rule, reason, sourceFile, batchId, processedUtc, rawRecord
FROM read_parquet('var/incidents/records/RUN/batches/*/*/quarantine/*.parquet')
WHERE rule IN ('CONFLICTING_STATUS', 'CAPACITY', 'INVALID_TIMELINE',
               'MISSING_FLIGHT_ID', 'INVALID_ROUTE', 'UNKNOWN_AIRLINE',
               'ORPHAN_BOOKING', 'INVALID_BOARDING_TIME', 'DUPLICATE')
ORDER BY sourceTable, rule, rawRecord;
```

An invalid airline or airport is checked against validated dimensions. Flight schedules and actual arrivals are compared in UTC, with local timestamps reserved for reporting. An operation over aircraft capacity and a boarding outside its valid time window are rejected. Conflicting same-revision statuses invalidate both rows. Duplicate copies are quarantined, with one eligible row retained. A valid late boarding remains in Silver with a flag. The gate can still hold that whole delivery.

## Configure a pipeline run

| Environment variable | Default | Meaning |
| --- | --- | --- |
| DQ_MIN_PERCENT | 90 | Minimum percentage of the generator size for bookings and passenger events, 1–100 |
| DQ_LATE_HOURS | 24 | Hours after departure before a receipt counts as late, 1–8760 |
| DQ_MAX_LATE_PERCENT | 100 | Maximum late share of accepted events, 0–100 |
| DQ_MAX_DUPLICATES | Long.MaxValue | Maximum discarded DUPLICATE rows across all tables, non-negative |

Exact limits pass. Required feeds must be nonempty. Delays and cancellations can legitimately be empty. The baseline is the expected size of a full synthetic delivery. It would need a separate forecast for partial or seasonal feeds. Structural contracts, reference integrity and reconciliation remain mandatory at all settings.

```sh
LAKE_ROOT=var/strict DQ_MAX_LATE_PERCENT=1 make pipeline  # expected HELD and nonzero exit
make pipeline                                          # ordinary default lake
REPLAY_BATCH="$BATCH_ID" make pipeline                     # use a verified Bronze batch
```

For a Bronze replay, substitute the digest and keep the original DELIVERY, LAKE_ROOT and policy. A committed hold is immutable. Use corrected input bytes or a separate evaluation root for an approved policy change. Older snapshots without a policy file are treated as default outputs. See [Iceberg recovery](iceberg.md) for the independent downstream watermark, rollback and time travel checks.
