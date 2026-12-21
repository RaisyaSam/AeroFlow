# Contracts and verification

## Read the data at its own grain

```mermaid
flowchart TD
  O[Operation revisions] --> V[Validate and resolve latest]
  V --> M[Monthly flight counts]
  V -->|Operated only| J[Boarding membership]
  B[Synthetic boardings] -->|Distinct| J
  J --> F[Traveller ranking]
  J --> P[Shared flights]
  J --> L[Airport and timing enrichment] --> S[Journey segments]
```

1. **Volume.** One key consists of operating carrier, service number, departure and arrival airports and immutable planned UTC departure. Inputs must already use canonical codes. Exact duplicates collapse. The highest revision wins. A conflict at that revision fails the batch. Scheduled counts include all states. Operated and cancelled are subsets. UTC month retains the year. A retimed key requires an explicit supersession link before it can be merged safely.
2. **Frequency.** Count each nonblank traveller once per operated leg. A semi join keeps unmatched and cancelled memberships out of the ranking. Order equal counts by synthetic ID ascending for a fixed top K. The Silver layer preserves rejects for investigation.
3. **Journey.** Supply one resolved leg per traveller and occurrence with a known departure time. The report joins airport codes to country and coordinate references. Sort time ties by occurrence ID. Trim and uppercase country codes. A missing or excluded arrival ends the run. A broken connection starts a fresh one. Include the first eligible outbound arrival. Compute leg count and distinct arrival countries separately. Travellers without an eligible segment have no segment rows and receive zero in the longest-run summary.
4. **Co-travel.** Apply a UTC date interval with inclusive start and exclusive end. Sort unique IDs per flight and emit each unordered pair once. Select strictly above or at least the threshold explicitly. Three people sharing three flights give three qualifying pairs at ≥3 and zero at >3. Expansion requires n(n−1)/2 pairs per flight and holds a roster in memory. Validate capacity before using this approach on unbounded inputs.

## Reproduce

Run `make setup test demo` from the project root. Success requires all ScalaTest cases and two demo rows with equal event totals but different operation counts. The same suite uses small Spark fixtures in local and distributed modes. Late arrival is simulated by recomputing with additional events. This does not verify durable incremental replay or cluster performance.

## Runtime decisions

[Apache Spark 3.5.7](https://spark.apache.org/docs/3.5.7/) supports the local JDK. Scala 2.12.18 matches the [Spark build](https://repo.maven.apache.org/maven2/org/apache/spark/spark-parent_2.12/3.5.7/spark-parent_2.12-3.5.7.pom). Spark SQL provides typed fixtures, joins, aggregations and ordered windows without a separate analytics engine. sbt 1.10.7 and ScalaTest 3.2.19 pin the build and test runner. The build requires JDK 17. Both modes used Corretto 17.0.21.1.2.

The Iceberg 1.10.1 Spark 3.5 runtime for Scala 2.12 and matching AWS bundle use S3FileIO against local MinIO. The catalog uses H2 2.3.232. The [storage guide](iceberg.md) explains the consistency boundary and how to replay the experiment. Docker Compose and OpenSSL are required for the complete suite.

## Milestones and acceptance gates

- [x] 01 · Review correctness and reproduce key failure modes with synthetic counterexamples.
- [x] 02 · Verify JDK 17, shared runtime configuration and two-worker Docker execution.
- [x] 03 · Expand fixtures into a seeded multi-airport generator with reproducible incident injection.
- [x] 04 · Connect the four analytics to generated feeds and verify end-to-end outputs.
- [x] 05 · Persist immutable Bronze deliveries, validated Silver events and Gold reports.
- [x] 06 · Verify Iceberg merges and idempotent replay against a full recomputation.
- [x] 07 · Quarantine malformed deliveries and verify recovery after interrupted publication.
- [x] 08 · Measure skew, shuffle and spill with equivalent results across optimisations.
- [x] 09 · Exercise optional Airflow backfills against a bounded date interval.
- [x] 10 · Connect dashboard views to measured pipeline outputs.
- [x] 11 · Automate local and distributed suites and verify the CI stages locally.
- [x] 12 · Verify clean installation, privacy, documentation, screenshots and release readiness.

## Phase 2 verification record

The project JDK and Compose driver both reported Corretto 17.0.21.1.2 on arm64. The Apple Silicon installer verified the archive SHA-256. The earlier Java 8 compiler cache warning did not recur. No compiler tuning flags are needed.

| Check | In-process Spark | Standalone Spark on Compose |
| --- | --- | --- |
| Scheduler | local[2] | spark://master:7077 |
| Barrier tasks | One host, Java 17 | worker-a and worker-b, Java 17 |
| ScalaTest | 8 passed | 8 passed |
| Missing Flight A | 200 rows, 2 operated | 200 rows, 2 operated |
| Missing Flight B | 200 rows, 3 operated | 200 rows, 3 operated |

The first cluster launch failed because Spark tried to infer Scala from source directories. Explicitly setting SPARK_SCALA_VERSION to 2.12 resolved executor startup. Hadoop reports a native library fallback in both modes. The JVM implementation completed all checks. See the [cluster guide](cluster.md) for reproduction and scope. No native codec, multi-machine or performance claim follows from this run.

The final master log also reported a late status update for each executor of each completed application. This is consistent with the master removing the application before the workers report executor teardown. Neither driver reported executor loss, retries or failed jobs. Keep this warning visible. If it appears during active work, correlate the application ID with driver and worker logs before treating it as shutdown noise.

## Phase 3 delivery evidence

Seed 42, 2025 synthetic network, KUL hub. Spark exported each dataset to the local filesystem. The [independent DuckDB checker](../data-generator/verify.py) validated all eleven tables in each of the five deliveries. The expected corruptions are part of the fault contract.

| Preset | Scenario | Passenger events | Profiles | Scheduled legs | Cancelled | KUL events |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Small | Normal | 10,000 | 9,741 | 59 | 2 | 4,704 |
| Small | Skewed | 10,000 | 9,741 | 63 | 2 | 8,588 |
| Small | Normal with faults | 10,001 | 9,741 | 59 | 2 | 4,704 |
| Medium | Normal | 1,000,000 | 972,492 | 6,320 | 200 | 447,125 |
| Large | Normal | 10,000,000 | 9,724,606 | 63,063 | 2,000 | 4,515,541 |

In the medium sample 36,623 manifest rows arrived over one day after departure. Mean operated loads were 170.4 passengers on local weekends and 159.8 on weekdays. June and December averaged 177.5 compared with 159.2 in other months. These results describe the simulation. They do not estimate real-world traffic.

The first overlapping clean build removed a running export's temporary classpath. No final directory was published for that interrupted export. The wrapper now rejects concurrent sbt invocations. The retry completed and passed independent validation. If a forced termination leaves an empty lock directory, confirm no build is running before using `rmdir var/sbt.lock`.

All 13 ScalaTest cases passed locally and on two Compose workers. No tests were skipped. The event comparison used two and five Spark partitions with differences checked in both directions, including multiplicity. The Missing Flight demo continued to report two and three operated legs respectively in both modes. The previously documented native Hadoop fallback and late executor shutdown warnings recurred. All three export sizes were exercised on local Spark. Cluster tests used small generated frames.

## Phase 4 analytical verification

The full suite passed 16 tests locally and 16 on the two Compose workers. The staged integration fixture is a read-only copy of the same five Parquet inputs. The integration test deliberately repeats bookings and boardings. Calendar and journey fixtures cover exact annual and monthly offsets, zero denominators, short transfers, stopovers, excluded returns and repeated airports.

The local exporter wrote eight Parquet tables for the normal seed-42 delivery. The [independent SQL checker](../scripts/check_reports.py) matched its projections of all eight tables. The reference self-join and the filtered roster also agreed in each of four Spark benchmark iterations. See [analytics](analytics.md) for timings and limitations.

A second local export used the skewed delivery with EXCLUDE=SG, TOP=25, MIN_SHARED=1 and INCLUSIVE=false. There were 63 scheduled legs, 61 operated, 259 transfers and 7,742 segments. No retained segment contained SG. There were 234 travellers with a two-leg longest run. The intentionally faulty input failed the manifest check and produced no published run. Only small deliveries were exercised for the analytical exports. Large-scale analytics and skew mitigation remain unverified.

## Phase 5 verification record

The default synthetic delivery has 26 Parquet parts across 11 tables. The fault delivery has 27 parts. `make validate` independently checked file digests, counts, quarantine evidence and publication status with DuckDB. The [medallion guide](medallion.md) describes table grains, scope, constraints and replay.

| Input | Raw boardings | Accepted | Quarantined | Accepted late | Result |
| --- | ---: | ---: | ---: | ---: | --- |
| Small clean | 10,000 | 10,000 | 0 | 411 | READY |
| Small with injected defects | 10,001 | 9,998 | 3 | 409 | HELD |

The clean export has 59 operations, 10,000 boarding facts, 23 delay facts, 9,741 current passenger versions and 25 routes. Six dimension tables, three facts and four aggregates were published. The held batch includes one duplicate, one orphan flight and one invalid boarding time. One flight failed load reconciliation. No Gold directory was created for that delivery.

The default four analytics were rerun against Silver. A bidirectional EXCEPT ALL comparison with the earlier generated-source reports found zero differing rows across all columns of all eight tables. The independent SQL report checker also passed.

Replay testing exposed an error in counting identical per-table file counts using a set. Summing an iterator preserved multiplicity. Explicit input schemas also resolved an ambiguous aircraft seat column introduced by enriching Silver. Tests cover both regressions. The synthetic tier transition fixture covers changed, unchanged, removed and added passenger records. No medium or large lake workload was benchmarked.

All 19 ScalaTest cases passed on local Spark and again on the two Docker workers, with no skipped cases. Both modes wrote a complete test lake, reused its batch on replay and detected a modified manifest in a disposable copy. The distributed test used a separate Docker volume. The fault-injected publication gate was exercised on the host, with evidence checked independently using DuckDB.

## Phase 6 verification record

Iceberg 1.10.1, Spark 3.5.7, MinIO and an embedded H2 2.3.232 JDBC catalog were tested on the local machine. All 20 ScalaTest cases passed on local Spark and all 20 on two Docker workers. Both Missing Flight demos still counted two and three operations. The worker test used an isolated bucket and table. No public cloud credentials or paid services were needed.

| Check | Observed result |
| --- | --- |
| First Gold load | 9,589 on-time boarding events |
| Late merge | 411 late events, 10,000 distinct keys in the complete table |
| Full comparison | 0 missing and 0 unexpected projected rows across all nine business fields |
| Partition evolution | 43 older daily files and 2 newer monthly files readable together |
| Recovery drill | 60 initial events, 120 after late merge, 1 historical correction |
| Failure between merge and publish | Main snapshot and watermark unchanged |
| Rollback | Previous watermark and uncorrected state restored. Corrected snapshot still readable |
| Replay | Corrected version restored. Duplicate delivery and stale input left the snapshot unchanged |
| Fresh process | Reopened the last audited head, read the initial snapshot and verified 120 current events with one correction |

A first H2 reopening attempted to recreate an upper-case metadata column. Lower-case database identifiers corrected it. A later process saw the earlier head after a merge had returned success. Full replay restored the late rows. Synchronous H2 writes and a two-JVM regression check were added. The exact cause of that earlier discrepancy was not independently established.

The first distributed run recovered from worker heartbeat interruptions. The repeated run completed without worker loss. Hadoop's optional native library fallback and late Spark executor teardown messages were still visible. No performance conclusions are drawn from these runs. The cached MinIO image was available locally, but a clean Docker build could not be checked because the registry rejected the base-image pull.

The repair CLI initially failed when Spark pushed a date predicate into Parquet under Java 17. Opening the calendar package for the job launcher resolved it. Reprocessing 2025-12-31, replaying [2025-01-01, 2025-07-01) and the 72-hour rolling scan each returned NO_CHANGE at the same 10,000-row head. A final historical query read 9,589 rows with zero late receipts while main remained at 10,000. The subsequent full comparison confirmed 10,000 distinct IDs, 411 late arrivals and zero row differences. These checks cover the small synthetic profile only.

## Phase 7 quality and recovery

Run `make verify` to stage the shared fixture and exercise the local and two-worker suites. [Reproduce individual incidents](quality.md) with the simulator. Tests use separate temporary roots and a synthetic 10,000-event delivery. The interrupted writer throws immediately before the final directory rename. This verifies the publication boundary without simulating machine loss.

Both Spark modes detected missing bookings, an empty export, a 50% volume loss, schema drift, malformed records, a strict late budget and an interrupted publication. All seven recoveries in each mode passed a bidirectional EXCEPT ALL comparison of raw event columns against Gold and reused the committed path on replay. A separate DuckDB scan of each local recovery found 10,000 rows, 10,000 unique event IDs and 411 late arrivals.

The initial drill attached two boarding faults to the same flight whose status was disputed. The flight failed first, so orphan handling took precedence. Moving both boarding faults to a different operated flight exposed the intended duplicate and timeline rules. Both modes held the resulting batch with 320 invalid rows and one extra copy. A local DuckDB query found 12 distinct rule IDs. Of 321 quarantined rows, 154 were orphaned passenger events and 155 were orphaned bookings, including one deliberately injected booking. Reject counts include downstream effects.

The records drill passed via `make simulate investigate recover INCIDENT=records`. Independent `make validate` checks verified 26 files in the ordinary clean delivery and 27 in the original fault delivery. The new drills use isolated directories, so these two baseline counts remain separate.

The local and Compose runs each passed 28 tests with zero failed, canceled, ignored or pending. Both Missing Flight demos produced two and three operations respectively for 200 rows. No compiler warnings or Spark task errors appeared. Hadoop used the built-in Java fallback. The master logged 14 late executor updates across seven applications as sessions ended, one per worker per application. These runtime messages remain visible. Compose services were stopped with volumes retained.

## Phase 8 verification

The local suite and two-worker Docker suite each passed 30 tests with zero failures, cancellations, ignored or pending tests. Both Missing Flight demonstrations passed. The topology probe identified both worker-a and worker-b on JDK 17. Join variants preserved counts and seat totals even when multiple origin keys mapped to one country. The append-only aggregate passed populated and empty delta tests. Iceberg compaction retained all test IDs.

The [performance lab](performance/README.md) ran 13 variants in both modes on a separate million-row skewed dataset. Each mode completed 52 actions including warm-ups. The two Spark UI stage exports contained zero failed tasks. All 13 saved results and both source profiles matched across modes. The Python summary independently recomputed medians and matched sampled stage IDs to completed stages. The small rehearsal was excluded from these measurements.

The rehearsal exposed a Jersey warning about missing JAXB for optional WADL generation. The server provider now disables XML description generation. The JSON stage endpoint passed a second rehearsal and both main runs. No compiler warnings or Spark task errors appeared. Hadoop retained its Java fallback and the standalone master logged late executor status updates during application teardown, one per worker per application. Ordinary Compose shutdown preserved storage.

## Phase 9 orchestration verification

Tested Airflow 3.4.1 on Python 3.12 with local SQLite metadata. The installer pins the Python Graphviz dependency and selects Cadwyn 8.2.1 to match Airflow's execution API. The final environment passed pip check, local discovery listed four DAGs and the six graph and adapter tests passed. The tests use the SDK exception import. The earlier HTTP status, missing Graphviz, deprecated import and Cadwyn changelog warnings did not recur.

One full `make airflow-integration` run exercised a deliberately reversed interval followed by four successful real Airflow DAG runs. Invalid intervals intentionally produce a failed plan and downstream upstream_failed states. There were 18 successful tasks across the valid runs. Tests used local DAG execution without a permanent scheduler. The retry test injects a transient subprocess failure at the adapter boundary. It does not wait for a live scheduler's retry timer.

| Workflow | Evidence |
|---|---|
| Backfill | Seed 909, [2025-01-01, 2026-01-01). Bronze verified 26 files. Silver and Gold published 13 Gold tables. All 10,000 selected journey rows matched. |
| Daily | Replayed 2025-01-08. All 120 selected events matched. The recorded batch digest and Iceberg snapshot stayed unchanged. |
| Maintenance | No eligible small-file groups. Retained 47 files and compared all rows across snapshots with no changes. |
| Benchmark | Ran 52 actions on the small skew fixture. The separate scratch table compacted from four files to one with zero differences. This run was concurrent with the distributed tests and supplies no performance claims. |

A separate `make ice-validate DELIVERY=v1-small-909-normal-KUL-clean` confirmed 10,000 unique IDs, 439 late arrivals, zero missing and zero unexpected records across the whole table. `make validate` checked 79 input files across the original clean, original held and new integration deliveries. See [the Airflow runbook](orchestration.md) for commands and limits.

The existing Spark regression suites each passed 30 tests, locally and on two Docker workers, with no skipped or canceled tests. Both Missing Flight demos passed. The new interval comparison and maintenance entry points ran through the Airflow integration on local Spark. Runtime logs retained Hadoop's native-library fallback and 14 late executor updates at application shutdown. Both worker JVMs reported JDK 17. No compiler warnings or Spark task failures appeared. The containers were stopped with the volumes retained.

## Phase 10 · Interactive aviation dashboard

See the [walkthrough and test commands](dashboard.md) for the local server, data sources and limitations. The dashboard reads committed delivery files directly so that exploration can continue with Docker stopped. The network uses schematic links and the lineage graph uses explicit model dependencies. No live aircraft positions or runtime dependency discovery are implied.

| Check | Observed result |
| --- | --- |
| Seed 42 clean delivery | 59 scheduled flights, 57 operated, 10,000 boardings, 9,741 distinct people, 9 active airports. 37 of 57 flights departed less than 15 minutes late. |
| Dashboard tests | Nine passed, including grain checks, filtering, isolation, measured reports, local request restrictions and failed job cleanup. Ruff and Prettier passed. |
| Headless Chrome | All seven views at 1440 and 390 pixels. Checked batch and month selection, route filtering, zoom, evidence, benchmarks and lineage. No browser errors, warnings or off-device requests. |
| [Browser drill](../screenshots/recovery.png) | Malformed records held Gold with 321 rejects and 9,846 accepted boardings. The same incident recovered with no rejects and 10,000 accepted boardings. Its original evidence remained available. The test waits for visible job completion after an initial early assertion caught Spark still running. |
| Main lake | Catalog unchanged by the drill. All 79 files verified across two READY batches and one HELD batch. All three still served after Compose shutdown. |
| Spark | 30 tests passed locally and the same 30 passed on worker-a and worker-b with JDK 17. No ignored, pending or cancelled cases. Both Missing Flight demos passed. All seven drill scenarios ran in Spark. Only the malformed-records scenario was replayed through Chrome. |
| Airflow | Six tests passed. The reversed interval failed as intended, including downstream scheduling warnings. Four valid runs completed 18 tasks. The 10,000-journey backfill and 120-journey daily replay matched the same snapshot with zero missing or extra rows. Maintenance found zero differences and the small benchmark completed. |

The dashboard tests ran again after benchmark generation. Concurrent workloads make this run unsuitable for new performance claims. Spark used its Java fallback for missing native Hadoop libraries. The master logged 14 late executor status updates during application shutdown. Neither affected test outcomes. Compose volumes were retained.

## Phase 11 · CI and integration checks

The [CI runbook](ci.md) describes the targets and delivery conditions. Verification took place locally on 21 December 2026. No remote was configured, no GitHub runner was used and no artifact was uploaded. Local verification shared one clean build and ran the host suite and the staged distributed suite concurrently. The laptop shortcut sequences them. The hosted definition isolates them on separate runners.

| Area | Observations |
| --- | --- |
| Static checks and packaging | actionlint, Ruff and Prettier passed. Seven CI tests checked workflow policy, source hygiene, failure handling and archive reproducibility. Public action commit references resolved to Node 24 actions. |
| Spark | Clean compilation. 32 ScalaTests passed in local mode and the same 32 passed on the standalone cluster, with zero canceled, ignored or pending. The execution probe reported worker-a and worker-b on JDK 17. Both Missing Flight demos produced the expected two and three operated flights for 200 boarding rows. |
| Synthetic data | Independent checks verified two 10,000-event base deliveries, one with injected faults. All eight analytical outputs matched DuckDB. Three corruption checks passed. After the browser drill, the lake validator verified 79 files across three primary batches. |
| Airflow | Six tests passed. An invalid interval stopped at planning. Four valid DAG runs completed 18 tasks. The 10,000-event backfill and 120-event daily replay retained one snapshot. Maintenance produced zero differences and the small benchmark completed. |
| Iceberg | Full comparison found 10,000 distinct events, 439 late, zero missing and zero unexpected. A separate JVM reopened the recovery fixture with 120 events and one correction. |
| Dashboard | Nine tests passed. Chrome covered seven views at 1440 and 390 pixels and replayed a held incident to READY. Both browser runs completed without console warnings, errors or off-device requests. |

A duplicate Gold quality file initially escaped the one-way comparison. The validator now checks both directions with multiplicity. Its regression test uses a temporary copy. The independent checks also reject altered Bronze bytes and attempted Gold publication from a held batch.

The deliberate reversed-date Airflow test emits a task exception and downstream scheduling warnings. Spark retained the existing Java fallback for unavailable native Hadoop libraries and the master logged 14 late executor updates at application shutdown. No additional compiler or deprecation warnings were found. Compose services were stopped with volumes retained. Hosted execution, remote artifact retention and the optional medium benchmark were outside this local run.

## Phase 12 · Clean installation and release review

On 21 December 2026 a source ZIP was extracted into an empty project directory on macOS arm64. It started without Git metadata, a build directory, local dependencies, generated data or credentials. A distinct Compose project created its own volumes. The host already had Docker, Chrome, Python 3.12, Node and standard build tools. Host dependency caches and existing Docker images were available. The test covers a clean project install on a prepared machine. It does not cover a completely cold machine or an offline first install.

The Apple Silicon installer verified Corretto 17.0.21.1.2. The sbt launcher passed its checksum. The sequential `make setup` and `make ci` commands finished successfully, including automatic Compose teardown. The same Spark application code, tests, orchestration and dashboard runtime are included in the release.

| Stage | Local evidence |
| --- | --- |
| Spark | 32 of 32 ScalaTests passed in each mode. Zero skipped, canceled, ignored or pending. Both workers participated on JDK 17. Both demonstrations reported two and three operated legs from the two sets of 200 boardings. |
| Pipeline | All seven incident scenarios passed in each Spark mode. All eight analytical comparisons matched DuckDB. Three corruption tests passed. The two clean deliveries and one held delivery accounted for 79 verified input files. |
| Airflow | Six tests passed. The reversed date range stopped at planning. The four valid DAG runs completed 18 tasks. The 10,000-event backfill and 120-event single-day replay preserved the same snapshot with zero missing or extra rows. Maintenance returned zero differences. |
| Storage | Full reconciliation found 10,000 distinct IDs, 439 late events, zero missing and zero unexpected. A fresh JVM read the 120-event recovery fixture with one correction. |
| Browser | Nine dashboard tests passed. Chrome exercised seven views at 1440 and 390 pixels and recovered a held delivery without changing the main catalog. No browser errors, warnings or off-device requests appeared. |
| Documentation | Eight Mermaid diagrams rendered in local Chrome. All five PNGs were checked for text and location metadata. The benchmark evidence check recomputed the median timings and verified the corresponding task counters for 13 strategies in each execution mode. |

The first extraction ran seven CI policy and packaging tests. While the long Spark suites ran, the documentation, social card, privacy checks and archive controls were completed. A second extraction ran all 12 final policy and release tests, rebuilt an identical source ZIP and exercised `make clean`, `make demo`, `make simulate-failure`, `make investigate` and `make recover`. The held incident had 320 invalid records and one duplicate. The corrected input restored 10,000 journeys and a replay reused its committed batch.

The [release checks](../ci/test_release.py) cover packaged links, benchmark tables, image metadata, selected sensitive patterns and license notices. The source inventory excluded generated data, local credentials, runtime logs, dependency caches and version-control metadata. Checksums of the review archive were compared with the extracted files. See [provenance](provenance.md) for the source and asset boundaries.

### Interpreting the logs

- The deliberate Airflow planning failure emits an exception and downstream scheduling warnings. Injected Iceberg failures record FAILED with an unchanged snapshot. Both are asserted by the tests.
- Hadoop used its built-in Java fallback. The standalone master logged 14 late executor updates after application shutdown. The master and both workers logged TERM during requested Compose teardown. No Spark test failed. These runtime messages remain visible.
- No new compiler, browser or deprecation warnings appeared. The hosted GitHub workflow, Linux and Intel macOS installation paths, multi-host execution and cloud deployment were not exercised. The performance tables use the earlier isolated medium runs. The clean installation exercised the small benchmark.
