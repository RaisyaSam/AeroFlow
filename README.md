![AeroFlow by Raisya Sam · Distributed aviation data engineering](screenshots/social-preview.png)

# AeroFlow

**200 boardings. Two flights or three? How would your pipeline tell?**

I built AeroFlow to reconcile flight operations with bookings and boarding events using Scala and Apache Spark. On a synthetic flight network, you can trace a late passenger manifest, investigate a slow Spark join at a busy hub and recover a failed Iceberg correction.

[Run locally](#run-locally) · [View the dashboard](#flight-operations-dashboard) · [Architecture](#architecture) · [Spark investigation](#why-one-spark-task-lagged) · [Recovery](#recover-a-held-delivery) · [Test evidence](docs/verification.md)

## The Missing Flight

An airport planning team needs departure counts to allocate gates. A passenger feed can tell the team who boarded. A scheduled flight with no boarding rows might be cancelled, empty or waiting for its manifest.

| Case | Passengers per departure | Boardings | Estimate at 100 per flight | Operated flights |
| --- | --- | ---: | ---: | ---: |
| A | 100 + 100 | 200 | 2 | **2** |
| B | 40 + 70 + 90 | 200 | 2 | **3** |

The estimate misses one of three departures in case B. AeroFlow counts resolved operations and measures passenger demand separately. An arriving manifest can change the known load while the flight count stays fixed.

<details>
<summary>How operation identity survives retries and corrections</summary>

The [Scala implementation](src/main/scala/aeroflow/Analytics.scala) uses operating carrier, service number, origin, destination and immutable scheduled departure in UTC. It resolves revisions before counting operated legs. A tie at the latest revision with incompatible records fails validation. A change to the planned departure needs an explicit link to the service it replaces.

The [tests](src/test/scala/aeroflow/CorrectnessSpec.scala) cover duplicate events, delayed manifests, cancellations, corrected statuses, routes and calendar boundaries.

</details>

## Run locally

Use Make, curl, shasum and JDK 17. On Apple Silicon, `make jdk17` installs a checksum-verified JDK inside the project. On Linux or Intel macOS, set `JAVA_HOME` to JDK 17. The first run downloads public dependencies. No cloud account is needed.

```sh
make setup
make demo          # check both 200-boarding cases on local Spark
```

For the interactive demo, use Python 3.12 with venv. Run one target at a time.

```sh
make pipeline      # build a clean delivery and publish 13 Gold tables
make fault-check   # generate and hold a separate defective delivery
make validate      # independently verify the lake with DuckDB
make dashboard     # start a loopback server
```

Open [the local dashboard](http://127.0.0.1:8765). Choose a month, open a route, then inspect the held batch in Data quality. Use Ctrl+C to stop the server. The Spark performance page fills after a benchmark completes. See [setup and troubleshooting](docs/getting-started.md) for Docker, Airflow, larger profiles and cleanup.

## Flight operations dashboard

[![AeroFlow showing 59 scheduled flights, 57 operated flights, a route map and monthly boarding demand](screenshots/overview.png)](docs/dashboard.md)

[Explore the network](screenshots/network.png) · [Inspect Spark tasks](screenshots/performance.png) · [Compare recovery results](screenshots/recovery.png) · [Dashboard walkthrough](docs/dashboard.md)

## Architecture

```mermaid
flowchart TD
    G[Seeded generator] -->|11 Parquet tables| B[Bronze inventory]
    B --> S[Silver validation]
    S -->|Held| Q[Quarantine and evidence]
    S -->|Ready| F[Gold facts and dimensions]
    S -->|Ready| R[Four Spark analytics modules]
    F -->|Journey upserts| I[Iceberg on MinIO]
    F --> D[DuckDB and dashboard]
    Q --> D
    P[Spark task metrics] --> D
    A[Airflow] -. orchestrates .-> B
    A -. verifies .-> I
```

| Component | Responsibility |
| --- | --- |
| Scala 2.12 · Spark 3.5 · JDK 17 | Generate synthetic traffic and execute the same transformations on local threads or two Docker workers |
| Parquet · Iceberg · MinIO | Preserve source files, publish validated batches and maintain versioned passenger journeys |
| Airflow · Docker Compose | Exercise bounded backfills, replay, maintenance and benchmarks on one machine |
| DuckDB · Python · browser-native SVG | Query committed output and investigate quality, latency, skew and recovery |
| ScalaTest · GitHub Actions workflow | Check correctness and prepare a verified source archive after the validation stages pass |

### What one row means

```mermaid
erDiagram
    DIM_AIRPORT ||--o{ DIM_ROUTE : origin
    DIM_AIRPORT ||--o{ DIM_ROUTE : destination
    DIM_ROUTE ||--o{ FACT_FLIGHT_OPERATIONS : serves
    DIM_DATE ||--o{ FACT_FLIGHT_OPERATIONS : schedules
    DIM_AIRLINE ||--o{ FACT_FLIGHT_OPERATIONS : operates
    DIM_AIRCRAFT ||--o{ FACT_FLIGHT_OPERATIONS : supplies
    FACT_FLIGHT_OPERATIONS ||--o| FACT_FLIGHT_DELAYS : incurs
    FACT_FLIGHT_OPERATIONS ||--o{ FACT_PASSENGER_JOURNEYS : carries
    DIM_PASSENGER ||--o{ FACT_PASSENGER_JOURNEYS : boards
```

Operations use one row per scheduled leg, including cancellations. Journeys use one row per boarding. A traveller with a connection contributes multiple boardings. The [data dictionary](docs/medallion.md) covers all 13 Gold tables, including the four aggregates.

<details>
<summary>Trace the default 2025 delivery through four analytical modules</summary>

Run `make analyze` for the seed-42 [synthetic network](data-generator/README.md). By default the reports read generated Parquet. To use validated Silver, pass `LAKE_BATCH` as the digest of a READY batch. Each export gets a separate run directory.

| Analytical question | Observed result |
| --- | --- |
| How many flights operated? | 57 of 59 scheduled legs. Two were cancelled. |
| How many people travelled? | 9,741 travellers made 10,000 boardings, including 259 connecting boardings. |
| What happens when Malaysia is excluded from journey runs? | 7,966 travellers retain an eligible destination. The remaining 1,775 have zero-length results. |
| Who shared at least two flights? | 3,247 unordered pairs across the full year and 1,638 in January–June. |

See the [eight outputs and SQL checks](docs/analytics.md). Operation trends in the dashboard follow origin-local service dates. Shared-flight windows use UTC dates with an exclusive end.

</details>

## Why one Spark task lagged

Kuala Lumpur accounted for 854,422 of one million synthetic passenger events. Hashing by origin sent those events and one reference row to a single reducer. **Four of eight reducers had zero shuffle records.** More partitions alone would still hash the hot key to one destination.

| Experiment | Local median | Two-worker median |
| --- | ---: | ---: |
| Sort-merge join | 705 ms | 1,258 ms |
| Pre-aggregate by origin | **318 ms** | 844 ms |
| Broadcast nine airports | 421 ms | **682 ms** |
| Full monthly refresh | **169 ms** | **513 ms** |
| Combine stored totals with late events | 291 ms | 681 ms |

Broadcasting the small lookup was fastest on the two workers. The incremental aggregate read fewer bytes but scheduled 19 tasks versus 12 and took longer. This experiment uses additive measures and disjoint deltas. Corrections use the separate Iceberg path.

These are medians from three measured rounds after warm-up on one Apple M1 laptop. Each variant had to produce equivalent results. [See the experiment](docs/performance/README.md), [distributed plans](docs/performance/cluster.md) and [raw timings](docs/performance/cluster.tsv).

## Recover a held delivery

The default fault fixture adds a duplicate, an orphan flight reference and a boarding after departure. Silver retains evidence and blocks Gold. The clean delivery accepts 411 late boardings that still satisfy the business rules.

The following drill introduces a separate set of malformed records and shows how one invalid operation affects related bookings and boardings.

```sh
make simulate-failure INCIDENT=records
make investigate INCIDENT=records
make recover INCIDENT=records
```

In the [recorded drill](screenshots/recovery.png), the original batch had 321 rejected rows across tables and 9,846 accepted boardings. The correction restored all 10,000 boardings with zero rejects. Replaying the correction reused the completed batch. [Explore seven incident scenarios](docs/quality.md).

<details>
<summary>Follow a late correction through Iceberg, rollback and restart</summary>

Bronze identifies a physical delivery by its manifest and file inventory. Changed snapshots rebuild Silver and Gold. Only the downstream journey table merges individual events. Its event ID is scoped to one synthetic population. Identical updates are idempotent, older versions cannot regress current rows, and conflicting updates at one version fail.

After initial loading, Spark stages changes on a temporary Iceberg branch and checks the result before advancing the main reference. The watermark comes from the published snapshot. A rolling scan can miss older receipts beyond its overlap. Use a bounded repair or full comparison for those records.

With Docker Compose running, `make ice-restart-check` exercises late arrival, time travel, a failed correction, rollback and a fresh JVM reading the committed result. Run `make down` afterwards. See the [Iceberg runbook](docs/iceberg.md) and [Airflow DAGs](docs/orchestration.md).

</details>

## Verify the project

| Command | Scope |
| --- | --- |
| `make ci-check` | Workflow lint, formatting, release checks and archive reproducibility |
| `make test` | Local ScalaTest suite with Docker-backed MinIO |
| `make verify` | Clean compile, local and two-worker Spark tests and demos |
| `make ci` | Full local validation with Airflow, browser recovery, restart and source packaging |

Run `make down` after standalone Docker checks. The full CI runner stops its stack automatically. The [CI guide](docs/ci.md) covers dependencies and failure handling. The [verification record](docs/verification.md) distinguishes local tests from hosted execution.

## Limits and next steps

This is a single-machine simulation. The two workers share a Docker VM and local storage. Airflow runs bounded DAG tests. The H2 catalog assumes a coordinated writer. Pair generation can still grow quadratically with manifest size. No production throughput or uptime is implied.

The next experiments would test concurrent commits against a shared catalog, measure shuffle spill under a constrained memory budget, and compare multi-host replay with the local baseline.

[MIT License](LICENSE) · [Contributor guide](CONTRIBUTING.md) · [Data and asset provenance](docs/provenance.md)

---

**[Raisya Sam](https://github.com/RaisyaSam)** · Data Engineer · Malaysia

[Explore SettleTrace](https://github.com/RaisyaSam/SettleTrace) · [Explore Coingecko](https://github.com/RaisyaSam/Coingecko) · [More projects](https://github.com/RaisyaSam?tab=repositories)
