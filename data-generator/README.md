# Synthetic aviation deliveries · v1

Run these from the AeroFlow root after JDK 17 setup. Use one build at a time.

```sh
make generate
make generate SCENARIO=skewed
make generate FAULTS=true
make generate SIZE=medium SEED=73 HUB=SIN
make generate SIZE=large
```

| Setting | Default | Accepted values |
| --- | --- | --- |
| SIZE | small | small 10,000 · medium 1,000,000 · large 10,000,000 base boarding events |
| SEED | 42 | Signed 64-bit integer. Scala Random uses 48 effective bits. |
| HUB | KUL | KUL, SIN, BKK or CGK |
| SCENARIO | normal | normal or skewed |
| FAULTS | false | true or false, independent of traffic mix |

Each delivery has a directory under `var/generated/` named by version and configuration. One example is `v1-small-42-normal-KUL-clean`. The manifest records actual row counts and origin volumes from the saved Parquet tables. An existing directory is protected against replacement. A failed write can leave an unpublished hidden staging directory. The directory rename is atomic on the tested local filesystem. Never use local filesystem export from a remote executor. Both the local and Docker tests construct the same Spark DataFrames directly.

## How the simulation works

[Network.scala](../src/main/scala/aeroflow/generator/Network.scala) builds blocks of 1,000 boarding events. Each block has its own seeded sequence independent of partition IDs, task retries, clock time and input order. [Generate.scala](../src/main/scala/aeroflow/generator/Generate.scala) uses Spark range and flatMap, then expands seats on executors. The driver collects only small counts and the origin summary. Larger presets extend the logical blocks of smaller ones. Reproducibility means identical logical records under the pinned runtime. File names, partition layout and Parquet bytes may differ.

- Traffic is sampled across 2025. June, December, weekends and morning and evening peaks increase demand. Capacity limits, load variation and a final balancing flight produce exactly the selected passenger count.
- Each block starts with an inbound flight and an onward flight through the selected hub. One fifth of the smaller load transfers after a scheduled buffer of 100–220 minutes from actual arrival. Other passengers fly one leg. Connection bookings have separate booking IDs. A traveller ID links the legs.
- Normal traffic mixes four regional origins. Skewed traffic routes all departures except each block's feeder through the selected hub. A scenario change also changes routes, loads and the number of flights. Compare like-for-like results on the same delivery when evaluating optimisations.
- Long flights use a 290-seat equipment type and regional flights use 180 seats. Equipment is tracked at type level. No fleet rotation, airline timetables or aircraft positioning are modelled.
- The inbound feeder always has a delay to exercise connection handling. Additional delays favour peak hours. Each fifth block adds a cancelled flight with no boardings. Each fourth block delivers the feeder manifest two days late. No late event has an invalid business timestamp.
- Airport codes and countries were cross-checked against [OurAirports](https://ourairports.com/data/). Cities are served markets. Regional departures serve four Southeast Asian airports and five international destinations. Durations are illustrative, and the weights are scenario assumptions. All carriers, aircraft types, services, bookings and traveller IDs are synthetic.

## Data dictionary

| Parquet table | Grain and significant fields |
| --- | --- |
| airports | One code, served city, country and IANA zone |
| airlines | One synthetic carrier code |
| aircraft | One equipment code and seat capacity |
| flight_schedules | One planned leg per occurrence, with route, aircraft and scheduled UTC times |
| flight_occurrences | One revision per occurrence with status, load, delay and nullable actual UTC times |
| passenger_profiles | One anonymous traveller and fictional tier |
| bookings | One booking per occupied seat and leg, with booking time |
| passenger_flight_events | One boarding per eventId with traveller, booking, seat, connection flag, operation key and receipt time |
| flight_delays | One reason and duration per delayed occurrence |
| cancellations | One pre-departure cancellation per affected occurrence |
| operational_events | Departure and arrival per operated flight or one cancellation |

IDs are scoped to a delivery. Compare datasets separately. The service identifier is unique per leg in v1. Use the separate Missing Flight fixtures to test reused numbers and historical corrections. Scheduled timestamps are UTC instants. The source model uses local time for demand.

## Failure exercises and verification

With FAULTS=true, event 0 appears twice, event 1 points to an unknown occurrence, and event 2 boards after departure. Only the passenger event table changes. Expect one additional physical row. Correctness failures are distinct from valid cancellations, skew and late receipts.

Run `make verify` to execute ScalaTest and the reference demo locally and in Compose. The independent on-disk checker requires Python and DuckDB 1.4.4. With that package installed, run

```sh
python3 data-generator/verify.py var/generated/v1-small-*
```

The checker compares the manifest to Parquet, checks seat counts, capacity, relationships, transfer times, operational history and the expected fault counts. Large checks may spill temporary data under `var/`. A check failure exits nonzero. Generated files stay outside version control.
