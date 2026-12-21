# Spark performance lab

Run each command on its own, with the laptop awake and no other Spark applications active. These experiments are deliberately separate from the ordinary test suite. Docker Compose supplies MinIO even in local mode. The distributed run uses two one-core workers. Both runs use only synthetic data.

```sh
make benchmark
make cluster-benchmark
make down
```

For a smaller trial, use `BENCH_SIZE=small make benchmark`. The default medium fixture contains one million passenger events. The small one contains 10,000. Use an odd BENCH_RUNS between 3 and 15 for more repetitions. Large generates ten million rows and requires more disk, memory and time. The reported measurements cover medium only.

Each successful command prints a report directory under `var/benchmarks`. The Docker helper copies the report back from the shared test volume. Preserve the original reports for audit. Generate portable Markdown with Python 3 using the path printed by your run.

```sh
python3 scripts/summarize.py "$REPORT" > summary.md
```

## Reading a run

- `environment.txt`, `inputs.tsv` and `profile.txt` describe the data, execution settings and physical input files. The generator uses eight source partitions, seed 42 and the KUL skew scenario. Preparation persists the common projection for writing equivalent inputs and unpersists it before timing.
- `runs.tsv` has one row per action. Round zero warms every variant. Subsequent rounds alternate reverse and forward order. Time runs from DataFrame query construction through collect, including planning and scheduling. File generation, schema discovery, UI export, plan formatting and verification sit outside the timer. Filesystem caches remain warm. No benchmark promises a speedup.
- `medians.tsv` reports elapsed microseconds. Only bounded summaries reach the driver. Every warm-up and measured action must produce the same sorted list of complete rows as the first variant in its family, preserving multiplicity. Both monthly workloads also cross-check each other.
- Per-action TSV files contain successful task attempts with stage, partition, executor, duration, input, shuffle and spill counters. Job groups isolate each query. The Spark UI is enabled on a dynamic port only during the benchmark. Its local URL is printed. The Compose driver UI stays inside Docker. The runner saves the UI stage API response to `ui-stages.json` before Spark stops. The summary script checks the median run's tasks against completed stages, adds the byte counters again and independently checks medians and saved results.
- Formatted explain plans and result rows come from the first measured round. Inspect PartitionFilters, PushedFilters and ReadSchema for the scan, Exchange for repartitioning, SortMergeJoin versus BroadcastHashJoin and the final adaptive plan. An adaptive plan can leave a skewed partition intact. Check actual split readers before attributing a gain to skew splitting.
- `compaction.txt` records active data files in a new disposable Iceberg table on MinIO. The rewrite uses a two-file minimum and forces a rewrite for the demonstration. It must reduce file count and preserve every projected row in both directions with EXCEPT ALL. Only this unique scratch table is purged. The timing experiments collect result rows and write no output data files. Compaction is a separate maintenance check.
- `SUCCESS` is written last. A failed process may leave its working directory for diagnosis. Only the report needs to travel. Generated data stays in ignored storage or in the local Docker test volume.

## Workload boundaries

| Question | Control | Alternative |
|---|---|---|
| Which month is busiest at each origin? | Count over a window on individual events and deduplicate | Group by month and origin before ranking. Earlier months win ties. |
| How many June passengers used seats above 10? | Read flat Parquet with the same filters | Repartition by month before writing directories. Prune months, push the seat predicate and scan only requested columns. |
| What are monthly counts and seat checksums? | Typed CSV with an explicit schema | Parquet projection of identical events |
| How do late arrivals change monthly totals? | Recompute from all events | Combine the stored on-time summary with a disjoint late-only extract. Both measures are additive. The extract and prior summary are prepared outside the timed action. Corrections, deletes, repeated IDs and non-additive measures require a different strategy. See [Iceberg](../iceberg.md) for the actual idempotent journey merge. |
| Which origin countries carried the most passengers? | Sort-merge join to the airport dimension on origin | Compare AQE, deterministic hot-key salting, pre-aggregation and explicit broadcast. |

The seat sum is an integer checksum to help detect accidental duplication. The synthetic fixture covers a single calendar year. Use a year-month key for multi-year inputs. The isolated experiments override automatic broadcasting, AQE and split size to separate plan choices. These configuration overrides do not change pipeline defaults.

## Why Is One Spark Task Still Running?

The skew generator assigned 854,422 of 1,000,000 passenger events to KUL. SIN, CGK and BKK accounted for 50,559, 49,290 and 45,729. In the distributed sort-merge plan, hashing on origin sent all KUL events and one airport record to the same reducer. Four of eight reducers received no records. Increasing the number of partitions alone would still leave KUL on one reducer.

In the median distributed run, stage 129 processed the following mix. These are shuffle records, including reference rows.

| Partition | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Records | 854,423 | 0 | 45,731 | 49,292 | 0 | 50,560 | 0 | 0 |
| Task ms | 457 | 14 | 96 | 57 | 22 | 48 | 12 | 21 |

**Recommendation for this workload.** Broadcast the nine-row airport reference for row-level enrichment. For additive reporting, also consider reducing by origin before the join. Pre-aggregation was fastest locally. Broadcast was fastest on the two workers. The report path already broadcasts its bounded geographic lookup. Keep large, growing dimensions out of that assumption.

| Country aggregation | Local median ms | Two-worker median ms | Distributed shuffle write bytes |
|---|---:|---:|---:|
| Sort-merge | 705 | 1,258 | 2,102,427 |
| Adaptive sort-merge | 705 | 1,234 | 2,102,667 |
| Salt KUL into 16 keys | 1,069 | 1,224 | 5,340,219 |
| Aggregate before joining | 318 | 844 | 2,123 |
| Broadcast airports | 421 | 682 | 1,256 |

The adaptive plan showed `SortMergeJoin(skew=true)` and skewed shuffle reads. The largest reducer consumed 214,064 records after splitting. Four tasks shared the former hot partition. With only two executor slots the extra tasks still ran in waves. The small timing difference from the baseline falls well within observed run variability.

Salting replicated only the KUL reference and assigned its events by event ID modulo 16. The largest reducer dropped to 209,243 records. Reading event IDs and shuffling wider keys added work. Local latency increased and distributed shuffle writes more than doubled. Prefer this extra complexity only when skew persists and neither broadcasting nor reduction fits the business grain.

## Other measured results

| Workload | Local median ms | Two-worker median ms |
|---|---:|---:|
| Rank raw events → aggregate then rank | 1,468 → 423 | 1,911 → 619 |
| Flat scan → June partition | 276 → 204 | 756 → 422 |
| CSV → Parquet | 1,145 → 273 | 1,312 → 442 |
| Full refresh → prior summary plus late delta | 169 → 291 | 513 → 681 |

Grouping before the ranking window reduced distributed shuffle writes from 245,667 to 6,873 bytes. For June, Spark inferred the month from the directory and read only origin and seat from the files. The distributed input counter fell from 1,787,532 to 149,400 bytes. The Parquet projection also avoided parsing unused CSV fields.

The late extract held 36,623 events. Incremental refresh reduced distributed input from 637,428 to 143,083 bytes but used 19 tasks versus 12, with an extra aggregate to combine the two inputs. Full refresh won at this scale. The Parquet and full-refresh controls deliberately execute the same query at different positions. Their different medians illustrate the noise in short runs. Three measured rounds support a demonstration, not a capacity estimate.

**Environment.** Apple M1, eight logical CPUs, 8 GiB RAM, Spark 3.5.7, Corretto 17.0.21, local[2] and a single Docker VM with three CPUs and 4,094,226,432 bytes of memory. Each of two workers offered one executor core with 512 MiB executor heap. Runs were sequential after the test suites. Each variant ran once to warm up and three more times for measurement. Iceberg compacted four files to one in each mode with zero differences. No measured run spilled to disk or memory. Larger or concurrent deployments need fresh measurements.

Review the [local plans and task summary](local.md), [distributed plans and task summary](cluster.md), [local raw measurements](local.tsv) and [distributed raw measurements](cluster.tsv). Paths in plans are normalized for portability. Spark task input counters can include read-ahead and metadata. They need not match physical file sizes.
