# A delivery from Bronze to Gold

The unit of publication is one complete, synthetic generator snapshot. All keys below are scoped to a delivery and batch unless explicitly versioned. A new seed or scenario represents an independent simulated population. Do not combine their traveller IDs.

```mermaid
flowchart TD
  A[11 input tables] --> B[Bronze files and SHA-256 inventory]
  B --> C[Silver contracts and integrity checks]
  C --> D[Quarantine with source evidence]
  C --> E[Seat and operational reconciliation]
  E -->|ready| F[Gold facts and dimensions]
  E -->|held| H[Quality report only]
  C -->|ready batch| P[Four analytical modules]
```

## Operate locally

```sh
make ingest             # creates the default source fixture if missing
make transform          # also works without a separate ingest
make pipeline           # same operation, verifies and reuses the batch
make fault-check        # expects a held delivery
make validate           # checks all local batches with isolated DuckDB
make verify             # all local and Docker tests plus demos
make down
```

For an existing non-default delivery set DELIVERY to its directory name. The CLI prints the batch identifier. Replace BATCH_ID below with that 64-character value. Keep DELIVERY set to the matching scenario. Use a single writer per delivery.

```sh
REPLAY_BATCH=BATCH_ID make pipeline
LAKE_BATCH=BATCH_ID make analyze
var/checks/bin/python scripts/check_lake.py var/lake/batches/*/[0-9a-f]*
```

The optional checker uses Python 3.11+ and DuckDB 1.4.4. The first make validate installs DuckDB into var/checks. Run it after building at least one batch. It recomputes the inventory and hashes, reconciles accepted and rejected rows, and checks the generator's clean or fault scenario. The analysis command projects the five required input schemas from a READY Silver snapshot. Without LAKE_BATCH it reads the generated Parquet delivery directly.

## Bronze

`var/lake/bronze/<delivery>/<batch>/` contains byte-preserved source Parquet files, the input manifest, UTC ingestion instant and files.tsv. One audit row per relative sourceFile stores sourceSystem, ingestedUtc, batchId, UTC processingDate, sha256, schemaVersion and footer rows. The manifest fingerprint and sorted relative filenames and content hashes identify the batch. The loader verifies each copied file and reconciles footer totals with the expected table counts before a same-filesystem atomic rename.

Re-delivery of identical files verifies the Bronze inventory and reuses the completed result. A source repack with different part names is a new physical batch. Integrity here relies on application-enforced append-only writes and checksums. Anyone with write access to the underlying disk can change files. These are local filesystem guarantees.

## Silver and quarantine

`var/lake/batches/<delivery>/<batch>/` contains the status, checks, Silver, quarantine and quality. Read only completed directories, ignoring hidden staging paths. Every accepted row has a sourceFile and batchId. Each schema is checked by field name and Spark type on every part. Missing files, incompatible schemas and manifest count mismatches stop processing. A schema failure after ingestion leaves the Bronze copy available for diagnosis.

| Silver table | Primary key and grain | Links and meaning |
| --- | --- | --- |
| airports | code, one airport | City, country, IANA zone |
| airlines | carrier, one synthetic operator | Operator reference |
| aircraft | aircraft, one equipment type | Positive seats |
| passenger_profiles | traveller, one anonymous member | Tier observed in snapshot |
| flight_schedules | occurrence, one planned leg | carrier, aircraft, origin and destination airport codes, planned UTC and local wall times |
| flight_occurrences | occurrence, one resolved schedule | Highest revision. Carrier, service, route and planned UTC departure must also be unique |
| bookings | booking, one seat reservation | Traveller and operated occurrence, booking precedes departure |
| passenger_flight_events | eventId, one accepted boarding | Booking, traveller, seat, actual departure and full operation key must agree |
| flight_delays | occurrence, one delayed operation | Positive delay minutes reconcile with actual departure |
| cancellations | occurrence, one cancelled leg | Cancellation precedes planned departure |
| operational_events | occurrence and kind, one status event | Timestamp equals the corresponding departure, arrival or cancellation |

All instants are UTC. The local schedule fields use TIMESTAMP_NTZ to retain the wall clock at each airport. Flight duration checks use UTC, so crossing midnight or a time zone cannot invert the interval. Boardings received more than 24 hours after actual departure remain valid with late=true. This snapshot policy counts a late boarding once when present. It does not implement continuous event-time watermarks.

The raw record, relative file, table, reason, rule, processing instant and batch ID accompany every reject. Select valid rows before duplicates using deterministic record and file ordering. Older revisions and duplicates are auditable exclusions. Invalid rows block Gold. Even with zero invalids, mismatched people, distinct seats, load, unresolved schedules, duplicate operation keys, missing disruption details or missing operational transitions prevent publication. An invalid business batch is HELD. It keeps the evidence and has no Gold directory. The normal CLI exits with an error for HELD. The fault exercise explicitly expects it.

## Gold data dictionary

Under a READY batch, `gold/` holds the following Parquet tables. A service day uses scheduled departure in the origin time zone. A boarding represents one passenger-leg, including each leg of a connection.

| Table | Key and grain | References and business definition |
| --- | --- | --- |
| dim_airport | code | Airport, city, country and time zone |
| dim_airline | carrier | Operating airline |
| dim_aircraft | aircraft | Equipment type and seat limit |
| dim_route | route | Ordered origin–destination pair linked to dim_airport twice |
| dim_date | serviceDate | Observed origin-local dates with calendar year, month and weekday (Sunday = 1) |
| dim_passenger | traveller, validFrom | Tier history in observation time with exclusive validTo, null for current |
| fact_flight_operations | occurrence | One scheduled leg with status, local serviceDate, route, carrier, aircraft, seats, actual times and boarded load |
| fact_passenger_journeys | eventId | One boarding linked to occurrence, route, serviceDate and passenger version (traveller, validFrom). booking links to Silver |
| fact_flight_delays | occurrence | One delayed operated leg, its reason and minutes, linked to the operations fact |
| agg_daily_airport_performance | serviceDate, origin | Scheduled, operated and cancelled departures, load and delay minutes |
| agg_route_performance | route | Same measures across the snapshot for one directional route |
| agg_monthly_passenger_demand | month, route | Boardings and distinct travellers per local departure month and route |
| agg_data_quality_metrics | batchId, sourceTable | Input, accepted, excluded, invalid and late row counts. Also available as quality for held batches |

## History and failure boundary

The passenger tier is the mutable attribute tracked with type 2 history. Only a new snapshot of the same delivery can close previous versions. The loader carries unchanged members forward and closes changed or removed versions at the new Bronze observation time. Historical facts remain with their original published snapshots. The input contains no tier effective date, so these versions describe what was known at ingestion. Reference airports and equipment are snapshot dimensions.

New batch processing is incremental at delivery grain. Changed snapshots rebuild their tables. Bronze replay can finish an interrupted transformation without relying on the original delivery. Completed snapshots are reused, so a replay does not reapply later code changes to committed results. Silver, quarantine, quality and eligible Gold are published together using one directory rename. The [downstream Iceberg layer](iceberg.md) provides row merges, catalog transactions, partition evolution and time travel for passenger journeys.
