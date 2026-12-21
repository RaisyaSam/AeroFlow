# Continuous integration and delivery

AeroFlow validates synthetic deliveries, exercises two Spark execution modes and packages the reviewed source. The [workflow](../.github/workflows/validate.yml) runs on [GitHub Actions](https://github.com/RaisyaSam/AeroFlow/actions/workflows/validate.yml). Running Make locally does not push code, upload artifacts, deploy services or require GitHub credentials.

```mermaid
flowchart TD
    A[Format and policy checks] --> B[Compile and local Spark]
    A --> C[Two-worker Spark]
    B --> D[DuckDB comparisons and fault injection]
    D --> E[Airflow replay and maintenance]
    E --> F[Browser drill and Iceberg restart]
    C --> G{Both jobs passed?}
    F --> G
    G -->|Main push or manual run| H[Source ZIP and SHA-256]
```

## Local run

Use a project checkout or extracted source ZIP. Install [JDK 17 and Docker Compose](cluster.md), Python 3.12 with venv, Make, bash, tar, curl, OpenSSL, shasum, Node.js with npm and Google Chrome. The JDK wrapper can install a project-local JDK on Apple Silicon. Both `python3` and `python3.12` should point to Python 3.12. The hosted workflow selects Node 24. Dependency installation requires internet access on first use. Spark, DuckDB, Airflow, storage and the dashboard run locally.

```sh
make ci-check       # fast checks without Spark, Docker or a running dashboard
make ci             # complete serial run, including packaging and Compose teardown
(cd var/ci && shasum -a 256 -c AeroFlow.zip.sha256)
```

Use a dedicated AeroFlow working directory. Run without parallel Make flags, other Spark jobs, custom delivery filters or benchmark overrides. The runner performs a clean compilation and owns this project's Compose stack. It stops the services on exit and retains named volumes. Tests write local evidence under ignored storage, including new incident receipts and benchmark runs. No production data or external service account is needed.

## Targeted checks

Use these targets in order on a fresh checkout. For a targeted rerun, keep the inputs from the preceding stages. End a manual sequence with `make down`.

| Target | Evidence required |
| --- | --- |
| `make ci-check` | Checksum-pinned actionlint, Ruff lint and format, Prettier, Scala and shell whitespace, shell parsing, workflow policy, simulated failure cleanup and a reproducible ZIP round trip. |
| `make ci-compile` | Clean sbt compile for production and test code under JDK 17. |
| `make ci-local` | ScalaTest, local MinIO and Iceberg, plus both cases of The Missing Flight. |
| `make ci-data` | Clean and held deliveries, independent manifest validation, three disposable corruption tests and eight Spark report comparisons using DuckDB. A stale report directory cannot satisfy the check. |
| `make ci-airflow` | DAG tests, an intentionally invalid interval followed by recovery, a service-day replay, maintenance, a small measured benchmark and full Iceberg reconciliation. |
| `make ci-browser` | API tests, all seven views on desktop and mobile, a real simulated incident and recovery in Chrome, and final validation of the main lake. An ephemeral loopback server avoids conflicts with the interactive dashboard. |
| `make ice-restart-check` | A second JVM reopens the committed Iceberg table and verifies the historical and corrected records. |
| `make ci-distributed` | Both worker hosts must participate in the Spark barrier probe. The same Scala suite and demo run on the distributed driver. |
| `make ci-package` | Rebuild and verify the source ZIP independently. This target alone does not certify the test results. |

`make ci-integration` groups the data, Airflow and browser checks. Full laptop runs keep one sbt writer at a time. Hosted local and distributed jobs use separate Ubuntu machines. The browser drill starts Spark, so it belongs after other host Spark jobs.

## What fails a build

- Tests cover occurrence identity, passenger ranking and duplicates, journey boundaries, shared-flight dates and thresholds, timezone conversion, malformed schemas, late events, replay, rollback and equivalent optimisation outputs. See [ScalaTest suites](../src/test/scala/aeroflow).
- [Mutation tests](../ci/lake_tests.py) alter copies of real output. They append bytes to a Bronze file, introduce a Gold directory for a held batch and duplicate a published quality partition. DuckDB compares the quality rows in both directions with multiplicity.
- An expected Airflow planning failure passes only if the journal records the correct failed task. Positive runs require the complete task sequence. Read [the orchestration guide](orchestration.md) before diagnosing intentional errors.
- Inspect the first failing target in `var/ci/ci-*.log` or `var/ci/ice-restart-check.log` after a local run. Confirm Docker is available and check the project JDK before retrying. Existing archives from earlier runs do not prove that a failed run passed.

## Delivery boundary

Pull requests run validation. A successful main push or manual dispatch can retain the source ZIP and its SHA-256 file as a seven-day workflow artifact. The workflow grants read-only repository contents access, disables persisted checkout credentials and pins each action to a commit. No deployment or release is configured. The optional million-event cluster benchmark is available only by selecting the manual benchmark input. The default integration benchmark uses 10,000 events and checks equivalence without a timing threshold.

The [packager](../ci/package.py) checks source paths, rejects symlinks and oversized files, scans for selected credential patterns, normalizes archive metadata and verifies every byte after compression. It includes documentation, curated screenshots and dashboard assets. Runtime logs, local credentials, raw Parquet, sbt outputs and Airflow state stay outside the artifact. Review new files before publication since pattern checks cannot detect every secret. When adding a source format, review the allowlist and add a packaging test.
