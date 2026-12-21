"""Check a default small report delivery independently with DuckDB 1.4.4."""

import sys
from pathlib import Path

import duckdb

source = Path("var/generated/v1-small-42-normal-KUL-clean")
if len(sys.argv) != 2:
    sys.exit("Pass one default run directory")
run = Path(sys.argv[1])
db = duckdb.connect(config={"threads": 2})
for directory, names in [
    (source, "flight_occurrences passenger_flight_events"),
    (run, "volume passengers top segments longest pair_cost pairs_all pairs_window"),
]:
    for name in names.split():
        db.read_parquet(str(directory / name / "*.parquet")).create_view("v_" + name)


def compare(name, actual, expected):
    sql = f"""with observed as ({actual}), reference as ({expected})
        select count(*) from ((from observed except all from reference)
        union all (from reference except all from observed))"""
    errors = db.execute(sql).fetchone()[0]
    if errors:
        raise ValueError(f"{name} has {errors} differing rows")
    print(name, "matched")


db.execute("create view e as from v_passenger_flight_events")
compare(
    "monthly network",
    "select month, scheduled, operated, cancelled from v_volume where dimension='network:all'",
    """select date_trunc('month', scheduledUtc), count(*), countif(status='OPERATED'),
           countif(status='CANCELLED') from v_flight_occurrences group by 1""",
)
compare(
    "frequencies",
    "select traveller, flights, connections from v_passengers",
    "select traveller, count(distinct occurrence), countif(connecting) from e group by traveller",
)
compare(
    "ranking",
    "select traveller, count from v_top",
    """select traveller, count(distinct occurrence)
        from e group by traveller order by 2 desc, 1 limit 100""",
)
# In this fixture every multi-leg itinerary connects via KUL. With MY excluded,
# each eligible arrival forms its own segment.
compare(
    "journeys",
    "select traveller, legs, destinations[1] from v_segments",
    "select traveller, 1, destination from e where destination <> 'KUL'",
)
compare(
    "longest",
    "select traveller, longestRun, mostCountries from v_longest",
    """select traveller, max((destination <> 'KUL')::int), max((destination <> 'KUL')::int)
        from e group by traveller""",
)
compare(
    "candidate cost",
    "select occurrence, candidates from v_pair_cost",
    "select occurrence, count(*)*(count(*)-1)//2 from e group by occurrence",
)
for scope, predicate in [
    ("all", "true"),
    ("window", "a.scheduledUtc >= '2025-01-01' and a.scheduledUtc < '2025-07-01'"),
]:
    compare(
        scope,
        f"select first_id, second_id, count from v_pairs_{scope}",
        f"""select a.traveller,b.traveller,count(distinct a.occurrence)
            from e a join e b using(occurrence) where a.traveller < b.traveller and {predicate}
            group by 1,2 having count(distinct a.occurrence) >= 2""",
    )
