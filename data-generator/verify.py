"""Independent on-disk validation for AeroFlow v1. Requires duckdb 1.4.4."""

import sys
from pathlib import Path

import duckdb


def verify(root):
    manifest = dict(line.split("=", 1) for line in (root / "manifest.txt").read_text().splitlines())
    config = manifest["config"]
    if config != root.name or manifest["synthetic"] != "true":
        raise ValueError("Unexpected manifest")
    faults = int(config.endswith("-faults"))
    rows = {"small": 10000, "medium": 1000000, "large": 10000000}[config.split("-")[1]]
    db = duckdb.connect(config={"threads": 2, "memory_limit": "768MB"})
    db.execute("SET TimeZone='UTC'")
    db.execute("SET preserve_insertion_order=false")
    db.execute("SET temp_directory='var/duck-spill'")

    def check(label, sql, expected=0):
        n = db.execute(sql).fetchone()[0]
        if n != expected:
            raise ValueError(f"{label} expected {expected}, found {n}")

    names = (
        "airports airlines aircraft flight_schedules flight_occurrences passenger_profiles "
        "bookings passenger_flight_events flight_delays cancellations operational_events"
    )
    for table in names.split():
        db.read_parquet(str(root / table / "*.parquet")).create_view(table)
        check(table, f"select count(*) from {table}", int(manifest[table]))
    check("bookings", "select count(*) from bookings", rows)
    check("volume", "select count(*) from passenger_flight_events", rows + faults)
    check(
        "unmatched occurrence",
        """select count(*) from passenger_flight_events
        anti join flight_occurrences using(occurrence)""",
        faults,
    )
    check(
        "wrong time",
        """select count(*) from passenger_flight_events
        where boardedUtc >= departed""",
        faults,
    )
    check(
        "duplicate event",
        """select count(*) - count(distinct eventId)
        from passenger_flight_events""",
        faults,
    )
    # Set aside known corrupt copies only after checking the injected errors.
    db.execute(
        "create view clean as select * from passenger_flight_events"
        + (
            """ where occurrence <> 'UNKNOWN' and boardedUtc < departed
        qualify row_number() over(partition by eventId order by seat)=1"""
            if faults
            else ""
        )
    )
    check(
        "joined events",
        """select count(*) from clean e
        join bookings using(booking,traveller,occurrence,seat)
        join passenger_profiles using(traveller)
        join flight_occurrences f using(occurrence,origin,destination,carrier,service,scheduledUtc,departed)
        where bookedUtc < boardedUtc and receivedUtc >= departed and f.status='OPERATED'
        and seat between 1 and f.load""",
        rows - 2 * faults,
    )
    check(
        "aircraft and schedules",
        """select count(*) from flight_occurrences f
        join aircraft using(aircraft) join airlines using(carrier)
        join flight_schedules using(occurrence,carrier,service,scheduledUtc,origin,destination,aircraft,plannedArrival)
        join airports a on f.origin=a.code join airports b on f.destination=b.code
        where origin<>destination and scheduledUtc < plannedArrival and f.load between 0 and seats
        and ((status='CANCELLED' and f.load=0 and departed is null and arrived is null)
        or (status='OPERATED' and departed>=scheduledUtc and arrived>departed))""",
        int(manifest["flight_occurrences"]),
    )
    check(
        "seat assignments",
        """select count(*) from flight_occurrences f left join
        (select occurrence,count(*) n,count(distinct seat) seats from bookings group by occurrence)
        b using(occurrence) where coalesce(n,0)<>f.load or coalesce(seats,0)<>f.load""",
    )
    check(
        "bad transfers",
        """select count(*) from clean c
        left join (select traveller,destination,arrived from clean join flight_occurrences
        using(occurrence,destination) where not connecting) p using(traveller)
        where c.connecting and (p.arrived is null or p.destination<>c.origin
        or c.departed < p.arrived + interval '100 minutes')"""
        if not faults
        else """select count(*) from bookings b join flight_occurrences f using(occurrence)
        join bookings a using(traveller) join flight_occurrences g on a.occurrence=g.occurrence
        where f.departed>g.departed and (f.origin<>g.destination or
        f.departed < g.arrived + interval '100 minutes')""",
    )
    check(
        "irregular operations",
        """select count(*) from flight_occurrences f
        left join cancellations c using(occurrence) left join flight_delays d using(occurrence)
        where (status='CANCELLED')<>(c.occurrence is not null)
        or f.delayMinutes<>coalesce(d.delayMinutes,0)""",
    )
    check(
        "event history",
        """select count(*) from flight_occurrences f left join
        (select occurrence,count(*) n from operational_events group by occurrence) e using(occurrence)
        where coalesce(n,0)<>case when status='CANCELLED' then 1 else 2 end""",
    )
    print(config, "verified", rows, "base events")
    db.close()


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit("Pass one or more generated delivery directories")
    for path in sys.argv[1:]:
        verify(Path(path))
