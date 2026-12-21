# From boarding events to eight reports

Run `make analyze` from the project root. The Makefile prepares the seed-42 small fixture on first use. Each successful invocation writes a separate directory under `var/reports/<delivery>/run-*/` with a manifest and eight Parquet datasets. The job writes into a hidden staging directory first. It never replaces another scope. A failed export may leave a hidden directory for investigation.

```sh
make analyze
make analyze TOP=25 EXCLUDE=MY,SG FROM_DATE=2025-03-01 UNTIL_DATE=2025-10-01 MIN_SHARED=1 INCLUSIVE=false
make analyze DELIVERY=v1-small-42-skewed-KUL-clean
make benchmark-pairs
make verify
make down
```

Generate any non-default delivery first. Select one delivery at a time. The exporter uses the host filesystem. The distributed integration suite reads a read-only staged copy of the default Parquet files and exercises the same report functions on two executors. The project does not require an object store at this stage.

## Data contracts

[Reports.scala](../src/main/scala/aeroflow/Reports.scala) reads flight occurrences, bookings, passenger events, aircraft types and airports. Flight occurrences carry both planned and actual times, so schedules need no second join. Aircraft provide the capacity ceiling. Only an event with a matching booking, passenger, seat and occurrence, boarded before actual departure, can enter the manifest. Resolve operation revisions and match departure time and the full operation key. Collapse repeated passenger memberships. An incomplete or over-capacity operated manifest fails validation before publishing reports. Late receipt does not invalidate an otherwise correct boarding. The scope is a complete delivery snapshot.

| Output | Grain and interpretation |
| --- | --- |
| volume | One UTC month and dimension. Filter to network:all for totals. Origin, destination, airline and route are separate views of the same flights. Scheduled includes cancelled services. |
| passengers | One traveller. Distinct operated legs, unique airports and countries across both endpoints, summed great-circle kilometres, connection count and transfer airports. |
| top | TOP frequent travellers, default 100. Read ordered by count descending and traveller ascending. Parquet file ordering is incidental. |
| segments | Ordered destination airports including repeats, distinct arrival countries in first-seen order, airport count and leg count within each run. |
| longest | Independent maxima for consecutive eligible legs and unique arrival countries. Travellers with no qualifying arrival receive zero. |
| pair_cost | Distinct boarded passengers and unfiltered candidate pairs per occupied operation. |
| pairs_all | Shared distinct legs across the whole generated delivery. |
| pairs_window | Shared distinct legs within [FROM_DATE, UNTIL_DATE), based on scheduled UTC dates. Defaults cover January–June 2025. |

For volume, growth equals 100 × (current operated − prior operated) / prior operated. Calendar month offsets of one and twelve avoid bridging gaps. A missing or zero baseline yields null growth. No synthetic prior year is appended to the 2025 delivery. Tests supply a two-year fixture.

Coordinates for all nine airports were checked against the [OurAirports airport download](https://ourairports.com/data/) and embedded as degrees for offline use. Distances use the haversine formula with a 6,371 km spherical radius. Actual flown tracks vary. Countries at both endpoints count in passenger coverage. Segment coverage counts eligible arrival countries only.

## Journey rules

Sort each traveller by actual UTC departure and occurrence ID. Match the previous arrival airport to the next departure airport. A 45-minute to six-hour gap counts as a transfer. A longer stopover preserves the connected path without adding a transfer. A shorter gap or discontinuity starts a fresh run. These cutoffs are simulation policy. Transfer destinations count as arrivals even if the passenger stays airside.

EXCLUDE defaults to MY. An excluded or unknown arrival closes the run and contributes no destination. Leaving an excluded country starts a new run with the first eligible arrival. For example, KUL → SIN → BKK → SIN → KUL yields three eligible legs, destinations SIN, BKK, SIN and two unique arrival countries. A missing airport reference in the generated feed prevents manifest reconciliation. The isolated window tests also cover null country labels and tied timestamps.

## Shared-flight experiment

The default is at least two common flights. MIN_SHARED sets N and INCLUSIVE=false selects strictly more than N. Each eligible person must individually have at least the required number of memberships in the requested scope. Filtering below that threshold cannot discard a qualifying pair. Sort each remaining roster, expand only passengers after the current position, then count by canonical pair. A manifest of n passengers still has n × (n − 1) / 2 possible pairs. The 278-person largest default flight alone has 38,503.

For seed 42, the 57 operated flights give 962,700 raw candidate pairs. The repeat-traveller filter reduces expansion to 6,494 candidates, producing 3,247 qualifying pairs. The first half of the year gives 1,638. The input contains at most two flights per person. Higher thresholds can legitimately return an empty dataset.

| Local Spark method | Warm-up ms | Timed runs ms | Median ms |
| --- | ---: | --- | ---: |
| Ordered self-join | 8,785 | 2,007 / 1,311 / 1,563 | 1,563 |
| Filtered roster | 1,861 | 895 / 1,042 / 559 | 895 |

Measured with `make benchmark-pairs`' underlying PairBenchmark entry point, Spark 3.5.7 local[2], JDK 17, macOS arm64, four shuffle partitions and 10,000 cached distinct memberships. Compose was starting during this experiment. Each sample includes plan construction and collection of a small final result. The order alternates after a warm-up pair. Each iteration checks exact pair IDs and counts against the self-join. Timing is machine- and workload-dependent. The benchmark collects results only for this bounded fixture.

A threshold of one or a population of frequent travellers can eliminate most of the benefit. A roster must fit in executor memory. Large rosters may need blockwise pair expansion. No speed claim is made for multi-machine clusters or million-event reports.

## Independent validation

With DuckDB 1.4.4 available, run `python3 scripts/check_reports.py <run-directory>` on a default small report. It checks selected columns of all eight outputs in both directions with multiplicity, including direct SQL self-joins for both pair scopes. Its journey reference relies on every two-leg itinerary in this particular delivery connecting through the excluded hub. Use the Spark fixtures for more general paths and threshold boundaries.
