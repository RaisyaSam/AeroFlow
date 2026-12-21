"""Independent checks for a local v1 lake batch. Requires DuckDB 1.4.4."""

import csv
import hashlib
import json
import sys
from pathlib import Path

import duckdb


def verify(path):
    with duckdb.connect(config={"threads": 2}) as db:
        verify_batch(path.resolve(), db)


def verify_batch(path, db):
    batch = path.name
    delivery = path.parent.name
    bronze = path.parents[2] / "bronze" / delivery / batch

    def require(condition, message):
        if not condition:
            raise ValueError(f"{delivery}: {message}")

    def scalar(query):
        return db.execute(query).fetchone()[0]

    def view(name, folder):
        db.read_parquet(str(folder / "*.parquet")).create_view(name)

    def digest(file):
        with file.open("rb") as stream:
            return hashlib.file_digest(stream, "sha256").hexdigest()

    by_table = {}
    manifest_hash = hashlib.sha256(digest(bronze / "manifest.txt").encode())
    with (bronze / "files.tsv").open() as audit:
        files = list(csv.DictReader(audit, delimiter="\t"))
    for row in files:
        rel = row["sourceFile"]
        source = bronze / rel
        require(row["batchId"] == batch and digest(source) == row["sha256"], rel)
        manifest_hash.update(f"{rel}\t{row['sha256']}\n".encode())
        count = db.read_parquet(str(source)).count("*").fetchone()[0]
        require(count == int(row["rows"]), f"footer count for {rel}")
        by_table[source.parent.name] = by_table.get(source.parent.name, 0) + count
    require(manifest_hash.hexdigest() == batch, "batch fingerprint")
    require(len(by_table) == 11, "expected eleven raw tables")
    view("rejected", path / "quarantine")
    view("quality", path / "quality")
    audit = db.execute("select sourceTable,inputRows,accepted,rejected from quality").fetchall()
    require(len(audit) == 11, "expected eleven quality summaries")
    for table, raw, accepted, rejected in audit:
        require(table in by_table and by_table[table] == raw == accepted + rejected, table)
        view("s_" + table, path / "silver" / table)
        require(scalar(f"select count(*) from s_{table}") == accepted, f"accepted count {table}")
        actual = db.execute(
            "select count(*) from rejected where sourceTable=?", [table]
        ).fetchone()[0]
        require(actual == rejected, f"reject count {table}")
    state = (path / "status").read_text().strip()
    if delivery.endswith("-faults"):
        require(state == "HELD" and not (path / "gold").exists(), "fault publication gate")
        errors = db.execute("select rule, rawRecord, sourceFile, batchId from rejected").fetchall()
        actual = sorted((rule, json.loads(record)["eventId"]) for rule, record, _, _ in errors)
        require(
            actual == [("DUPLICATE", 0), ("INVALID_BOARDING_TIME", 2), ("ORPHAN_FLIGHT", 1)],
            f"unexpected quarantine {actual}",
        )
        require(
            all((bronze / f).is_file() and b == batch for _, _, f, b in errors), "reject lineage"
        )
    else:
        require(
            state == "READY" and scalar("select count(*) from rejected") == 0, "clean publication"
        )
        for table in (path / "gold").iterdir():
            if table.is_dir():
                view(table.name, table)
        checks = {
            "passenger versions": """select count(*) from fact_passenger_journeys
                anti join dim_passenger using(traveller,validFrom)""",
            "boardings": """select count(*) from (select occurrence,load from fact_flight_operations
                except all select occurrence,count(*) from fact_passenger_journeys group by occurrence)
                where load > 0""",
            "operation references": """select count(*) from fact_flight_operations f
                left join dim_date d using(serviceDate) left join dim_route r using(route)
                left join dim_airport a on a.code=f.origin left join dim_airport b on b.code=f.destination
                left join dim_aircraft c on c.aircraft=f.aircraft left join dim_airline l on l.carrier=f.carrier
                where d.serviceDate is null or r.route is null or a.code is null or b.code is null
                or c.aircraft is null or l.carrier is null""",
            "delay references": """select count(*) from fact_flight_delays
                anti join fact_flight_operations using(occurrence,delayMinutes)""",
            "local departure": """select count(*) from fact_flight_operations
                where localDeparture is distinct from timezone(originZone, timezone('UTC', scheduledUtc))""",
            "quality": """select count(*) from (
                (from quality except all from agg_data_quality_metrics)
                union all
                (from agg_data_quality_metrics except all from quality)
            )""",
        }
        for label, query in checks.items():
            require(scalar(query) == 0, label)
        rows = by_table["passenger_flight_events"]
        for query in [
            "count(*) from fact_passenger_journeys",
            "sum(boardings) from agg_monthly_passenger_demand",
            "sum(passengers) from agg_daily_airport_performance",
            "sum(passengers) from agg_route_performance",
        ]:
            require(scalar("select " + query) == rows, query)
    print(delivery, state, len(files), "files verified")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        sys.exit("Pass batch directories under var/lake/batches/<delivery>/")
    for arg in sys.argv[1:]:
        verify(Path(arg))
