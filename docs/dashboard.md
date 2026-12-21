# Aviation dashboard

The dashboard is a local web application with a Python HTTP server, DuckDB and browser-native SVG. The dashboard does not start a second Spark session for chart queries. Its seven views use the committed lake, recovery journals and measured Spark reports on disk. All travellers and flights are synthetic.

## Run locally

Use Python 3.12, Make and the project JDK 17. See [environment setup](cluster.md) for the JDK wrapper. Initial installation requires package downloads. If the local lake already contains the default READY batch, exploring it does not require a running Spark cluster, MinIO, Airflow or Node.

```sh
make dashboard
```

Open [127.0.0.1:8765](http://127.0.0.1:8765). The first start installs the project's pinned DuckDB checker and builds the default synthetic pipeline if needed. Stop the HTTP server with Ctrl+C. Set DASHBOARD_PORT for a different loopback port. Do not expose this single-user server publicly.

### Populate the optional views

From the project directory, run the following one at a time. Wait for the sbt job to finish before starting the next. Use the refresh button after a delivery or report completes.

```sh
make fault-check                   # held batch with inspectable rejects
BENCH_SIZE=small make benchmark     # local timing evidence, needs Docker
make cluster-benchmark             # optional two-worker million-event comparison
make down                          # retain receipts and volumes
```

The performance page shows an empty state until a complete report exists. The integration tests in [the orchestration guide](orchestration.md) generate another delivery and a small benchmark. Generated datasets, Airflow state, credentials, live benchmark directories and incidents remain under ignored storage.

## Suggested walkthrough

1. **Aviation overview.** Select a committed delivery, then choose a service month. Compare the boardings with scheduled and operated flights. Select a point in the full-period trend to filter the cards. Select the same month again to clear the filter. The mini trends are hidden for a single selected month.
2. **Flight network.** Choose a ranked route on the overview and open its map. Filter either endpoint. Zoom, pan or reset the map. Select an airport for its full-period connectivity within the current month selection, or click a path for route-level details. Lines indicate directional connections. They are schematic curves, not aircraft positions or recorded tracks.
3. **Passenger analytics.** Compare distinct people, boardings, legs per person and connecting boardings. Itineraries show the sequence of operated legs in the selected window. They are ordered by departure and occurrence ID. A repeated traveller does not necessarily have a connecting itinerary.
4. **Data quality.** Select a held delivery. Inspect a representative original synthetic record for each rule, including its file name. Review input, accepted and rejected totals. Select another entry in the validation history to switch batches.
5. **Spark performance lab.** Select a completed run and compare sort-merge with broadcast. Check the task distribution, elapsed times and shuffle bytes. Reports remain independent of the overview's seed and month selector.
6. **Incident simulator.** Select one of seven [incident scenarios](quality.md). Run a simulation, review the captured impact, then replay the corrected batch. A real local Spark job runs asynchronously. Reloading the page reads the current run receipt. Failed commands point to ignored job logs under `var/dashboard`. A source-level failure can occur before quarantine exists.
7. **Data lineage.** Switch between Bronze filenames and SHA-256 digests, Silver accounting, Gold row counts and downstream consumers. The dependencies describe the Scala transformations. They are documented mappings, not runtime query-plan discovery. The batch ID and counts come from the selected files.

## Metric definitions

| Display | Source and calculation |
|---|---|
| Scheduled / operated | Count rows in `fact_flight_operations` and filter OPERATED. Counts include zero-passenger cancellations only in the scheduled denominator. |
| Passengers / boardings | Count rows in `fact_passenger_journeys`. The API checks that the total equals the corresponding sum of flight loads. Distinct people use traveller ID. |
| On-time / delay | Operated departures with fewer than 15 minutes of recorded delay divided by operated departures. This is a dashboard reporting choice. Mean delay includes zero-delay operated flights. |
| Cancellation rate | Cancelled divided by scheduled flights. |
| Airport and route activity | Distinct origin and destination codes from operated legs. A neighbour counts once across both directions. Ranking counts each direction separately. |
| Connections | Journey rows with the generator's connecting flag. This differs from applying an arbitrary gap threshold to every traveller's history. |
| Dates | The service month comes from the departure airport's local service date. Trend charts keep the whole selected delivery as context. Receipt times are shown in UTC. |
| Quality | `quality`, `quarantine`, `status` and Bronze ingestion receipts. Broken links include orphan, reference, unknown airline and invalid booking rejects. Ingestion age is elapsed time since the batch write, not the age of the synthetic schedule or an SLA verdict. |
| Benchmarks | Read only directories marked SUCCESS. Exclude warm-ups, calculate median elapsed time per variant and use the corresponding run's task counters. The displayed stage contains the largest individual shuffle input. The longest task card covers all stages. See [methodology](performance/README.md). |

## Local controls and verification

The HTTP service listens on 127.0.0.1. Simulation writes require matching host and origin, a per-start request token, an allowed scenario and one of two fixed Make targets. Recovery requires the current simulation receipt. The server checks the sbt lock, allows one dashboard job at a time and leaves the main lake unchanged. Do not run an independent CLI drill concurrently. An open browser is not required for an already started job to finish.

```sh
make dashboard-test
# With the dashboard running, a held fixture and a completed benchmark available
make dashboard-browser-test
# Optional real simulation and replay through Chrome, with no other sbt jobs
make dashboard-drill-test
```

The Python tests use a temporary second loopback port. The browser tests use installed Google Chrome with a temporary headless profile and install playwright-core in ignored storage if absent. They require Node and npm. The browser captures remain under `var/dashboard/screens`. The drill test creates a new isolated `records` simulation and updates its latest pointer. Earlier run directories remain intact.

## Offline assets

The [World Atlas](https://github.com/topojson/world-atlas) 2.0.2 countries-50m data is derived from [Natural Earth](https://www.naturalearthdata.com/about/terms-of-use/). The dashboard bundles simplified geographic outlines for the synthetic network. The coordinates in airports.json are checked against the [report implementation](../src/main/scala/aeroflow/Reports.scala). Inter and Plus Jakarta Sans are local Latin variable fonts from Fontsource. Icons are a subset of lucide-static 1.94.0. See [third-party notices](../dashboard/licenses/). No remote fonts, analytics or map tile requests are required.
