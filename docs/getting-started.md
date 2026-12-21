# Running AeroFlow from a fresh directory

Start in the directory containing `build.sbt` and `Makefile`. Use a local filesystem that supports atomic renames. Keep one host Spark writer active at a time. Use the project without any personal datasets. The examples create their own synthetic deliveries.

## Pick a path

| Goal | Requirements beyond Make, curl, shasum and JDK 17 | First command after setup |
| --- | --- | --- |
| Compare two manifests | None | `make demo` |
| Explore the dashboard | Python 3.12 with venv and a browser | `make dashboard` |
| Test storage and two-worker execution | Docker Compose v2 or newer, OpenSSL | `make verify` |
| Run every standard check | All of the above, Bash, tar, Node with npm, Google Chrome, Python available as both python3 and python3.12 | `make ci` |

AeroFlow uses a checksum-pinned sbt launcher. The first setup downloads public dependencies. Docker can reuse the local MinIO image or build it from the pinned source revision in the [Dockerfile](../infrastructure/minio/Dockerfile). The initial build requires Go module downloads and additional time. There is no need to install Spark or sbt globally.

## First run

On Apple Silicon use `make jdk17` to download Corretto into ignored local storage. The wrapper prefers that JDK when present. On Linux and Intel macOS, install a JDK 17 for the machine and set `JAVA_HOME` to its home directory. The Apple Silicon installer intentionally refuses other architectures.

```sh
make setup
make demo
```

The first row should have 200 boardings and two operated legs. The second should have 200 boardings and three operated legs. The demo exits with an error if the operation counts differ.

## Build and inspect a delivery

```sh
make pipeline
make fault-check
make validate
make analyze
make dashboard
```

1. On first use, the pipeline generates the default seed-42 input. A normal snapshot reaches READY. The separate fault snapshot is expected to reach HELD. The full batch ID depends on the physical files.
2. The independent validator checks 26 clean and 27 faulty input files on the small reference run. Additional deliveries produce additional lines. Reports publish to a new directory under `var/reports`.
3. Open [the dashboard](http://127.0.0.1:8765) and follow the [walkthrough](dashboard.md). Switch between the two deliveries on the quality page. Stop the server with Ctrl+C.

To populate the performance page with a small measured run, start Docker and run `BENCH_SIZE=small make benchmark`. Refresh the page after completion. To exercise recovery in Chrome, select **Malformed records**, run the simulation, inspect the reject rules, then replay the corrected batch. A drill writes to its own directory. The dashboard uses the browser's loopback connection only.

## Workload profiles

| Profile | Command | Resource boundary |
| --- | --- | --- |
| Reference | `make fixture` | 10,000 base events, local Spark with two threads and four SQL shuffle partitions |
| Skew | `make generate SCENARIO=skewed` | Same event count, concentrated departures |
| Benchmark | `BENCH_SIZE=medium make cluster-benchmark` | One million events on two one-core workers |
| Large generation | `SIZE=large SPARK_PARTITIONS=8 make generate` | Ten million events. Reserve disk and memory headroom before starting. |

The large example generates data only. Its size does not establish the capacity of every report or browser view. The [generator](../data-generator/README.md) describes scenarios and independent validation. The [cluster guide](cluster.md) lists per-process heap limits. The reference Docker VM had three CPUs and about 4 GB of memory. The host needs additional memory for the JVM, IDE and browser.

## Cleanup and retry

- `make clean` runs sbt clean. It retains source data, project-local dependencies, incident receipts and warehouse state under `var/`.
- `make down` stops Compose services and retains the volumes. Stop interactive dashboard processes separately. A full test run owns the project's Compose stack.
- To start an independent run, extract another copy into an empty directory. Stop the first stack to free port 19000. Put a distinct line such as `COMPOSE_PROJECT_NAME=aeroflowtrial` in the second copy's ignored `.env` before starting it. Keep each catalog, MinIO volume and store credential together.
- A committed batch is reused when the input inventory is unchanged. To measure a first build, use a fresh project directory. Avoid editing committed Parquet files in place.

| Symptom | Investigation |
| --- | --- |
| Wrong Java runtime | Check the project-local JDK first, then `JAVA_HOME`. The build requires Java 17. |
| Dashboard port in use | Run `DASHBOARD_PORT=8770 make dashboard` and open the matching loopback URL. |
| Spark build busy | Wait for the sbt command or dashboard drill to finish. After a forced termination, verify that no writer remains before removing only the empty `var/sbt.lock` directory. |
| Docker port or storage error | Inspect `docker compose ps` and `docker compose logs minio`. Check the Compose project name and retained volumes. Keep the credential file private. |
| Empty benchmark page | The viewer reads only reports marked SUCCESS. See [performance methodology](performance/README.md). |
| Airflow intentionally rejects a reversed interval | Check that the integration log subsequently verifies the valid backfill and daily replay. See [orchestration](orchestration.md). |

The reference system is macOS on Apple Silicon. The workflow targets Ubuntu x86-64. Docker on a single laptop does not test multi-host networking, remote catalogs or cloud storage.
