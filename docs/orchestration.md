# Local Airflow orchestration

Airflow is optional. The Spark CLI still works on its own. The four DAGs in [orchestration/dags](../orchestration/dags/aeroflow.py) use the Airflow 3 Task SDK and invoke the same commands as a human operator. No task embeds a Spark query or copies a DataFrame into XCom.

```mermaid
flowchart TD
  A[Validate dates and seed] --> B[Generate or reuse synthetic data]
  B --> C[Ingest 11 feeds into Bronze]
  C -->|Batch digest| D[Replay Bronze and publish Silver and Gold]
  D --> E[Validate pinned batch with DuckDB]
  E --> F[Merge selected service dates into Iceberg]
  F --> G[Compare Gold events with Iceberg]
  H[Manual maintenance] --> I[Compact eligible files and compare snapshots]
  J[Manual benchmark] --> K[Run Spark experiments and check task evidence]
```

## Setup

Use the project JDK 17, Docker Compose, Make, OpenSSL, Python 3.12 including venv and the usual project tools. The first setup needs access to the Python package index and the Apache constraints file. Run from the repository root. These commands assume a local macOS or Linux filesystem.

```sh
make airflow-setup
make airflow-test
sh scripts/airflow dags list --local
make airflow-daily DAY=2025-12-31
make airflow-backfill FROM_DATE=2025-01-01 UNTIL_DATE=2025-07-01
make airflow-integration
make down
```

The [wrapper](../scripts/airflow) creates a dedicated Python environment, an ignored Airflow home with SQLite metadata and a separate DuckDB verifier. It checks the Airflow 3.4.1 constraints file hash. Airflow passes a changelog option removed by Cadwyn 9, so the installer selects compatible Cadwyn 8.2.1 and removes the corresponding Cadwyn 9 core constraint. The Graphviz Python package supports DAG discovery. Rendering an image via the optional external dot executable is outside these jobs.

Local execution uses `airflow dags test` for an actual single DAG run with metadata, task dependencies, XCom and task logs. No persistent scheduler, UI or external notification service is started. SQLite and a single writing process suit these drills. Keep using a shared transactional metadata database and coordinated catalog writers as requirements for a future multi-host deployment. The scheduler definition is paused on creation and catchup is disabled. An always-on deployment must also make the wrapper environment, project path, local tools and storage available to workers.

## Operator controls

| DAG | When and what | Example |
|---|---|---|
| aeroflow_daily | Daily UTC schedule. By default use the logical date as the local service-date label. An explicit day wins. | `make airflow-daily DAY=2025-12-31 SEED=42` |
| aeroflow_backfill | Manual, inclusive start and exclusive end, 1–366 days | `make airflow-backfill FROM_DATE=2025-06-01 UNTIL_DATE=2025-07-01` |
| aeroflow_maintenance | Manual on an initialized journey table. Rewrite eligible files and compare all rows before and after. | `sh scripts/airflow dags test aeroflow_maintenance --conf '{"seed":42}'` |
| aeroflow_benchmark | Manual, small by default. Runs all query variants, compaction and independent summary checks. | `sh scripts/airflow dags test aeroflow_benchmark --conf '{"size":"small"}'` |

Make wrappers require explicit dates to avoid accidentally repairing the wrong period. The generator models 2025 and accepts a nonnegative 32-bit seed. The first run creates a small, clean KUL delivery. Later runs can reuse it. A day with no scheduled traffic is a valid empty selection. Use the 2025 dates above to explore the fixture.

**Scope.** The reference data, schedules, flight occurrences and passenger feeds form one complete manifest. Ingestion validates all eleven together. Silver, quarantine, quality and Gold share the existing atomic publication boundary. Each immutable delivery is built once. Only the downstream Iceberg upsert and its range check operate at service-date grain. The checker compares all nine business fields in both directions for expected event IDs. It cannot classify unrelated target-only IDs by local day because Iceberg has no serviceDate column. After a complete load, use `make ice-validate` for full-population reconciliation.

## Failure handling and recovery

1. Inspect `var/orchestration/attempts.jsonl`. Each task records UTC timestamp, DAG, run ID, step, attempt, status and its small state payload. The Bronze receipt pins the digest for transformation, validation, merge and reconciliation. The journal includes the resulting snapshot and check summary. Spark retains its own evidence in `var/lake/attempts.tsv` and `var/ice/audit.tsv`.
2. A bad date interval fails before generation. Downstream tasks require upstream success. A HELD publication cannot pass the quality gate. Look under `var/lake/batches/<delivery>/<batch>/` for checks and quarantine. See the [quality guide](quality.md) for incident drills.
3. Correct the cause and replay the affected day or interval with the same seed. Existing Bronze checksums are verified on replay. Repeated Iceberg records leave the snapshot unchanged. A changed source produces a new digest. Never overwrite Bronze to repair a hold.
4. Unexpected job failures have two retries with exponential backoff starting at one minute. Planning errors and non-retryable contract errors fail immediately. The single-host lock serializes individual Airflow jobs. Do not run unrelated sbt commands or catalog writers concurrently. A failure after an Iceberg commit is visible in its journal. The reconciliation task detects differences and does not implicitly roll back a published snapshot.
5. Maintenance preserves snapshots and checks complete row multiplicity with EXCEPT ALL. It can finish with no rewrite when no partition has enough small files. Inspect and explicitly roll back an incorrect snapshot using the [Iceberg runbook](iceberg.md). These workflows never expire snapshots or remove volumes.

## Testing boundaries

`make airflow-test` runs graph and adapter tests including a simulated transient subprocess failure and retry. `make airflow-integration` also submits a deliberately invalid range and requires a failure journal with no subsequent tasks. Airflow logs an expected error and may report unrunnable downstream tasks during this negative case. The integration then uses seed 909, verifies a real 2025 backfill, derives a populated date from Gold, replays the day, checks the unchanged snapshot, runs maintenance and executes a separate small benchmark. It writes local test deliveries and reports. Run it without other DAG invocations against the same journal.
