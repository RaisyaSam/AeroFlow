# Local Spark standalone cluster

## Prerequisites

Install Docker with Compose v2 or newer, Make, OpenSSL, curl and shasum. Allocate at least the tested 3 vCPUs and 4 GB of VM memory, with room for the host JVM. Run everything from the project root. Start Docker before the cluster commands.

On Apple Silicon, `make jdk17` downloads a checksum-pinned Corretto release into ignored storage under `var/`. Skip that step if already installed there. Elsewhere set JAVA_HOME to a JDK 17. The wrapper prefers the project JDK and leaves the login shell unchanged. No system-wide Java upgrade is required.

```sh
make setup
make test demo
make cluster-test cluster-demo
docker compose ps
make down
```

For a clean verification use `make verify`. Use `make down` afterwards to free resources. No credentials or cloud services are needed. First setup requires outbound downloads of JDK, Maven dependencies and a public container image. The Spark services use an internal network without published Spark ports. MinIO also joins a bridge to publish its API only on 127.0.0.1:19000. The complete suite needs OpenSSL, Docker Compose and the [local store](iceberg.md).

## Runtime

```mermaid
flowchart LR
  S[sbt on host] -->|stage jars| J[Read-only distribution]
  J -.-> D[Driver]
  J -.-> A[Worker A]
  J -.-> B[Worker B]
  D -->|register| M[Standalone master]
  M -->|launch| A
  M -->|launch| B
  D <-->|tasks and results| A
  D <-->|tasks and results| B
```

The master and workers each have a 256 MiB JVM heap. Each worker offers one CPU slot and 640 MiB to Spark. Each executor requests 512 MiB. The driver uses a 768 MiB heap. These figures exclude native memory. The driver lives inside the same network so executors can connect back by service name without a host firewall exception. No Docker socket, project tree or private inputs are mounted.

The same sbt dependency graph supplies both modes. The stage task packages application and test classes and copies their dependencies to `var/spark/jars`. Workers use SPARK_SCALA_VERSION=2.12 because there is no source checkout in the image. The distribution includes the eleven synthetic seed-42 Parquet tables and generator manifest under /opt/spark/fixture. Both the distribution and launch script are mounted read-only. This test distribution includes ScalaTest. A release image should exclude test dependencies.

Use `SPARK_PARTITIONS=8 make test` to change the local SQL shuffle partition count. The default is four. Keep the local master at local[2] for the two-slot barrier probe. The Compose driver uses spark://master:7077 and advertises itself as driver. The test suite checks simultaneous barrier tasks, JDK versions, host cardinality and the same business expectations in both modes.

## Troubleshooting

- The driver waits for a reachable master, a readable Spark distribution and fixture manifest, and writable shared test storage.
- Check `docker compose logs --tail 40 master worker-a worker-b driver` if a health check times out. Inspect the worker logs first if Spark reports that the master removed the application.
- Run `docker compose exec -T driver bash /opt/cluster test` to repeat a test against the current staged build. Rebuild with `make cluster-test` after source changes. Avoid staging during a running job.
- Hadoop's optional native library is absent from the Maven runtime. The standard Java implementation serves these in-memory jobs. Keep its warning visible and re-evaluate native support before codec or storage benchmarking.
- This single-machine cluster verifies distributed scheduling, serialization and shuffle execution. It does not measure multi-host throughput or provide failure isolation across machines.


### Distributed medallion tests

The driver and both workers see the same Docker volume mounted at /var/tmp. Each suite allocates a new test directory. Only synthetic copies are written, including the intentional checksum-corruption test. The host's actual lake stays outside the cluster. Ordinary `make down` stops the services and retains the Docker test volume. A single Docker VM cannot demonstrate resilience to losing the machine.


### Iceberg test isolation

The driver opens an isolated H2 catalog on the Docker test volume. The workers access the test bucket through the internal MinIO hostname. The host catalog and host bucket use different storage paths. The Iceberg test creates a fresh random table, drops only that table after successful assertions and leaves the production journey table untouched. Run `make storage` before calling Docker Compose directly so the ignored credential file exists.

### Hosted Linux runtime

The distributed Actions job builds one runner-local image from the Linux Corretto 17 installation supplied by setup-java. The [image check](../infrastructure/spark/Dockerfile) runs Java as the same unprivileged user as the services. A bounded retry handles transient base image downloads. All four Spark services share this image through `AEROFLOW_SPARK_IMAGE`. The image stays on the runner. Local Compose retains its pinned multi-architecture Corretto default.
