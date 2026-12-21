# Incremental passenger journeys on Iceberg and MinIO

A READY Gold passenger journey snapshot supplies validated boarding events. Bronze, Silver, the Gold source snapshots and the other dimensions and aggregates remain available for audit. Each generator population has an independent table in the `af.aviation` namespace.

```mermaid
flowchart TD
  A[READY Gold passenger journeys] --> B[Select receipt window or service dates]
  B --> C[Compare event IDs and versions]
  C -->|new or newer| D[MERGE on private branch]
  D --> E[Verify staged events]
  E -->|fast forward| F[Main Iceberg snapshot]
  E -->|failure| G[Discard branch and log failure]
  F --> H[Watermark from published receipts]
  F --> I[Snapshot history and rollback]
  J[H2 JDBC catalog] --> F
  F --> K[MinIO metadata and Parquet objects]
```

## First run

Use JDK 17, Docker Compose and OpenSSL. Run commands sequentially from the repository root. The initial build needs Maven Central, the Java image, and a Go toolchain image and public Go modules if the MinIO image is absent. After setup the only storage endpoints are loopback and the private Docker service.

```sh
make pipeline                       # create or verify the local Gold delivery
make storage                        # dedicated MinIO on 127.0.0.1:19000
make ice-load ARRIVALS=on-time       # bootstrap from on-time records
make ice-evolve                     # add nullable review and change day to month
make ice-load ARRIVALS=late          # include historical late receipts without a cutoff
make ice-load                        # full input comparison, no duplicate rows
make ice-incremental LOOKBACK_HOURS=72
make ice-validate                    # full row comparison to the READY Gold projection
make ice-history
make ice-demo                        # isolated recovery drill on a fresh table
make ice-restart-check               # repeat the drill and reopen in a second JVM
make verify                          # local and two-worker tests plus reference demos
make down                            # stop services, preserve storage
```

Use the first three load steps on an empty table to observe the split. On an existing table they compare IDs and versions against its current state. An on-time replay never removes late rows.

## Select a day or repair a period

```sh
make reprocess DAY=2025-12-31
make backfill FROM_DATE=2025-01-01 UNTIL_DATE=2025-07-01
```

The date filter uses the origin-local scheduled service date. The start is inclusive and the end is exclusive. Both commands bypass the receipt cutoff. Set DELIVERY to the generator directory name and LAKE_BATCH to its SHA-256 identifier when multiple READY batches exist. Only the selected delivery's published facts can feed the production CLI. The recovery drill uses a small synthetic fixture with controlled revisions.

## Time travel and rollback

Run `make ice-history` and choose a numeric snapshot ID. Substitute it for ID below.

```sh
make ice-travel SNAPSHOT=ID
# Only when deliberately restoring an ancestor of the current snapshot
make ice-rollback SNAPSHOT=ID
make ice-history
```

Travel returns the historical row count, latest receipt and late-event count without moving main. Rollback changes main's reference and the visible watermark. It does not revert table schema or partition metadata. The Iceberg snapshots table can include unreferenced staged or rolled-back snapshots. The current snapshot ID printed by the CLI identifies the live version. Verify the intended ID and branch ancestry before rollback. Replaying a corrected input creates a new descendant. Snapshots remain available until expired. There is no automatic expiration or orphan cleanup in this exercise.

## Storage boundary

- [Iceberg 1.10.1 S3FileIO](https://iceberg.apache.org/docs/1.10.1/aws/) writes metadata, manifests and data files to the separate local and test buckets. Spark communicates with MinIO using path-style requests. The host endpoint is 127.0.0.1:19000. Workers use minio:9000.
- The [JDBC catalog](https://iceberg.apache.org/docs/1.10.1/jdbc/) holds the table pointer in H2. This keeps the catalog commit separate from object-store file operations. The host catalog lives under `var/ice/`. The cluster test driver uses `/var/tmp/ice` on the local test volume and a separate bucket. Only one driver should open each embedded catalog at a time. H2 lower-case identifiers preserve Iceberg schema discovery across JVM restarts. WRITE_DELAY=0 requests synchronous catalog writes. The restart check compares the final audited snapshot ID to the head loaded by a fresh process, then reads both the original and corrected records.
- `scripts/store` generates local credentials once in ignored `var/store.env`. Workers receive scoped environment variables. Do not publish that file. MinIO's console is disabled. This development configuration uses local root credentials and HTTP. A shared installation needs TLS, least-privilege identities, a shared transactional catalog and proper credential rotation.
- Keep the local catalog, credentials and the Compose objects volume together. Deleting the volume leaves metadata pointers unusable. Losing the catalog can leave objects without registered tables. Docker Compose down without volume removal preserves the data.

## Commit and recovery contract

The source version is the Bronze batch observation time in epoch milliseconds. The event key is eventId within the selected population. Identical rows collapse. Multiple payloads for one key within a delivery fail validation. Older versions cannot regress published records. An equal version with a different payload is a conflict. A second delivery of the same business state returns NO_CHANGE and preserves the snapshot. The merge is upsert-only. A missing key is not a deletion instruction.

The first valid load appends atomically to the empty table. Later loads prepare a temporary Iceberg branch and issue Spark SQL MERGE INTO. The job checks that the intended changes exist in that snapshot before fast-forwarding main. A controlled failure removes the branch in a finally block. A hard process kill can leave an unused branch. Review refs before cleanup. The tab-separated local audit under `var/ice/audit.tsv` records UTC instant, table, delivery, action and before/after snapshot IDs. The journal is operational evidence. The Iceberg pointer is authoritative if a crash occurs between publication and audit logging.

The watermark is the greatest receivedUtc visible in the current snapshot. There is no separately advanced offset. A failed staged write cannot move it. The optional rolling scan reopens a 72-hour overlap by default. Records outside that window, including retroactive corrections with old receipts, need a date repair or full input comparison. The generator produces snapshots rather than a CDC stream. Filtering and MERGE still incur reads and copy-on-write rewrites. This demonstration makes no incremental speed claim.

The drill evolves the write partition spec from day to month without rewriting prior files, verifies both specs are readable, adds a nullable field and simulates a failure after writing a branch. It checks historical state, successful retry, rollback and reapplication. Iceberg's [snapshot operations](https://iceberg.apache.org/docs/1.10.1/spark-procedures/) apply to one table at a time. No cross-table transaction is assumed.


## Interpreting the audit

The deliberate failure and conflicting version tests produce FAILED audit records. Their before and after IDs should agree. A NO_CHANGE result is a replay with no eligible changes. Confirm the requested snapshot with `make ice-history` and run `make ice-validate` after an intended complete load. An intermediate partial delivery or intentional rollback can legitimately differ from the complete Gold source. Full validation compares all nine business columns in both directions with EXCEPT ALL. It excludes versions, review annotations and load timestamps.

This setup uses a pinned MinIO Go module and an isolated Docker build context. The local launch script reuses the AeroFlow image if it exists. On a fresh machine Docker needs access to the base images and Go dependencies. The test machine used a cached standalone binary image after the registry rejected the base-image pull. The clean image build remains unverified.
