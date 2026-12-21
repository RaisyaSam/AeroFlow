"""Read immutable AeroFlow receipts. Only completed benchmark runs and committed batches qualify."""

import csv
import re
from contextlib import closing
from pathlib import Path
from statistics import median

import duckdb

ROOT = Path(__file__).resolve().parents[1]
VAR = ROOT / "var"
DEFAULT = "v1-small-42-normal-KUL-clean"
CASES = ("records", "missing", "empty", "volume", "schema", "late", "interrupt")


def batches(root):
    paths = sorted(root.glob("batches/*/*/status"))
    return [
        p.parent
        for p in paths
        if re.fullmatch("[0-9a-f]{64}", p.parent.name)
        and p.read_text().strip() in {"HELD", "READY"}
    ]


def receipt(path):
    return {
        "id": path.name,
        "delivery": path.parent.name,
        "status": (path / "status").read_text().strip(),
        "ingested": (path / "ingested").read_text().strip(),
    }


def catalog():
    result = [receipt(p) for p in batches(VAR / "lake")]
    result.sort(key=lambda d: d["ingested"], reverse=True)
    return sorted(result, key=lambda d: d["delivery"] != DEFAULT)


def select_batch(digest, ready=True):
    for batch in batches(VAR / "lake"):
        if batch.name == digest and (not ready or receipt(batch)["status"] == "READY"):
            return batch
    raise ValueError("Select a committed batch")


def connect():
    return duckdb.connect(config={"threads": 2, "memory_limit": "512MB"})


def rows(db, query, params=()):
    result = db.execute(query, params)
    keys = [c[0] for c in result.description]
    return [dict(zip(keys, r)) for r in result.fetchall()]


def view(db, name, path):
    db.read_parquet(str(path / "*.parquet")).create_view(name)


def operations(digest, month=""):
    batch = select_batch(digest)
    if month and not re.fullmatch(r"\d{4}-(0[1-9]|1[0-2])", month):
        raise ValueError("Invalid service month")
    with closing(connect()) as db:
        for name, table in (
            ("flights", "fact_flight_operations"),
            ("events", "fact_passenger_journeys"),
            ("ports", "dim_airport"),
        ):
            view(db, name, batch / "gold" / table)
        # Both facts use the departure airport's local service date.
        for name, source in (("f", "flights"), ("e", "events")):
            rel = db.table(source)
            if month:
                rel = rel.filter(f"strftime(serviceDate,'%Y-%m')='{month}'")
            rel.create_view(name)
        totals = """count(*) scheduled, count(*) filter(status='OPERATED') operated,
            count(*) filter(status='CANCELLED') cancelled, sum("load")::BIGINT passengers,
            avg(delayMinutes) filter(status='OPERATED') delay,
            count(*) filter(status='OPERATED' and delayMinutes<15) punctual"""
        summary = rows(db, f"select {totals} from f")[0]
        routes = rows(
            db,
            f"""select origin, destination, {totals} from f group by all
                              order by passengers desc,origin,destination""",
        )
        trend = rows(
            db,
            f"""select strftime(serviceDate,'%Y-%m') period, {totals}
                             from flights group by all order by period""",
        )
        connections = rows(
            db,
            """select strftime(serviceDate,'%Y-%m') period,
            count(*) filter(connecting) transfers, count(*) boardings from events group by all order by period""",
        )
        frequency = rows(
            db,
            """select legs, count(*) people from
            (select traveller,count(*) legs from e group by traveller) group by legs order by legs""",
        )
        journey = rows(
            db,
            """select count(*) boardings,count(distinct traveller) people,
            count(*) filter(connecting) transfers, count(*) filter(late) late from e""",
        )[0]
        if (summary["passengers"] or 0) != journey["boardings"]:
            raise ValueError("The selected operations and journey facts disagree")
        transfers = rows(
            db,
            """select origin,count(*) transfers from e where connecting
            group by origin order by transfers desc,origin""",
        )
        paths = rows(
            db,
            """with ordered as (select traveller, string_agg(origin||' → '||destination,
            '  /  ' order by departed,occurrence) itinerary from e group by traveller having count(*)>1)
            select itinerary,count(*) people from ordered group by all order by people desc,itinerary limit 12""",
        )
        ports = rows(db, "select code,city,country from ports order by code")
    return {
        "batch": receipt(batch),
        "ports": ports,
        "totals": summary,
        "routes": routes,
        "trend": trend,
        "connections": connections,
        "frequency": frequency,
        "journey": journey,
        "transfers": transfers,
        "paths": paths,
    }


def quality(path):
    with closing(connect()) as db:
        view(db, "quality", path / "quality")
        view(db, "rejects", path / "quarantine")
        counts = rows(
            db,
            "select * exclude(batchId) from quality order by rejected desc,sourceTable",
        )
        rejects = rows(
            db,
            """select sourceTable,rule,count(*) n, min(rawRecord) example,
                              arg_min(sourceFile,rawRecord) sourceFile, min(processedUtc) processedUtc
                              from rejects group by all order by n desc,rule""",
        )
    return dict(
        **receipt(path),
        counts=counts,
        rejects=rejects,
        checks=(path / "checks.txt").read_text().strip(),
    )


def tsv(path):
    with path.open() as f:
        return list(csv.DictReader(f, delimiter="\t"))


def lineage(digest):
    batch = select_batch(digest)
    files = tsv(VAR / "lake" / "bronze" / batch.parent.name / digest / "files.tsv")
    gold = sorted(
        p for p in (batch / "gold").iterdir() if p.is_dir() and not p.name.startswith(".")
    )
    with closing(connect()) as db:
        models = {
            p.name: db.read_parquet(str(p / "*.parquet")).count("*").fetchone()[0] for p in gold
        }
    return {
        "sources": [
            {"file": r["sourceFile"], "rows": int(r["rows"]), "hash": r["sha256"]} for r in files
        ],
        "models": models,
        **quality(batch),
    }


def benchmark(report):
    raw = tsv(report / "runs.tsv")
    env = (report / "environment.txt").read_text().splitlines()
    profile = dict(line.split("=") for line in (report / "profile.txt").read_text().splitlines())
    variants = []
    for name in dict.fromkeys(r["variant"] for r in raw):
        measured = [r for r in raw if r["variant"] == name and int(r["round"]) > 0]
        if len(measured) < 3 or len(measured) % 2 != 1:
            raise ValueError("Incomplete benchmark repetitions")
        us = median(int(r["us"]) for r in measured)
        item = next(r for r in measured if int(r["us"]) == us)
        filename = f"{item['family']}-{name}-{item['round']}.tsv"
        if not re.fullmatch(r"[a-z]+-[a-z]+-[0-9]+\.tsv", filename):
            raise ValueError("Invalid task report name")
        tasks = tsv(report / filename)
        if len(tasks) != int(item["tasks"]):
            raise ValueError("Incomplete task evidence")
        stage = max(tasks, key=lambda t: int(t["shuffleRows"]))["stage"]
        partitions = sorted(
            [t for t in tasks if t["stage"] == stage], key=lambda t: int(t["partition"])
        )
        variants.append(dict(item, partitions=partitions, samples=[int(r["us"]) for r in measured]))
    return {
        "run": report.parent.name,
        "environment": env[:3],
        "profile": profile,
        "variants": variants,
    }


def benchmarks():
    measured = []
    for marker in (VAR / "benchmarks").glob("*/report/SUCCESS"):
        measured.append(benchmark(marker.parent))
    return sorted(
        measured,
        key=lambda m: (
            "spark://" not in m["environment"][2],
            -sum(int(v) for k, v in m["profile"].items() if k != "late"),
            m["run"],
        ),
    )


def incident(name):
    if name not in CASES:
        raise ValueError("Invalid incident")
    base = VAR / "incidents" / name
    if not (base / "latest").exists():
        return {}
    run = (base / "latest").read_text().strip()
    if not re.fullmatch(r"run-\d+", run):
        raise ValueError("Invalid run receipt")
    path = base / run
    if (path / "scenario").read_text().strip() != name:
        raise ValueError("Mismatched scenario")
    history = []
    for folder in (path, path / "review"):
        file = folder / "attempts.tsv"
        if file.exists():
            for line in file.read_text().splitlines():
                when, _, status, policy, detail = line.split("\t", 4)
                history.append(
                    {
                        "when": when,
                        "status": status,
                        "policy": policy,
                        "detail": detail.replace(str(ROOT), "."),
                    }
                )
    evidence = [quality(p) for folder in (path, path / "review") for p in batches(folder)]
    return {"run": run, "history": history, "batches": evidence}
