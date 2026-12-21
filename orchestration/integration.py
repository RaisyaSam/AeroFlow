"""Run real local DAGs and verify their journals, including failure and recovery."""

import json
import re
import subprocess

from aeroflow_jobs import ROOT, RUNS, STEPS
from launch import launch


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def run(kind, params, expected_steps, *, failure=False):
    journal = RUNS / "attempts.jsonl"
    offset = journal.stat().st_size if journal.exists() else 0
    code = launch(kind, params)
    check((code != 0) == failure, f"Unexpected exit status for {kind}: {code}")
    with journal.open("rb") as f:
        f.seek(offset)
        rows = [json.loads(line) for line in f if line.strip()]
    terminal = [x for x in rows if x["status"] != "START"]
    check(
        [x["step"] for x in terminal] == list(expected_steps),
        f"Unexpected task sequence: {terminal}",
    )
    check(
        len({x["run"] for x in rows}) == 1 and all(x["dag"] == "aeroflow_" + kind for x in rows),
        "Mixed DAG or run IDs",
    )
    check(
        all(x["status"] == ("FAILED" if failure else "SUCCESS") for x in terminal),
        "Unexpected task outcome",
    )
    print(f"VERIFIED {kind}: {len(terminal)} tasks, expected_failure={failure}", flush=True)
    return terminal[-1]["payload"]


def main():
    # Use a separate synthetic population from the normal seed-42 demonstration.
    seed = 909
    run(
        "backfill",
        {"seed": seed, "from_date": "2025-07-01", "until_date": "2025-01-01"},
        ["plan"],
        failure=True,
    )
    full = run(
        "backfill", {"seed": seed, "from_date": "2025-01-01", "until_date": "2026-01-01"}, STEPS
    )
    check(re.search(r"expected=[1-9]\d* missing=0 extra=0", full["check"]), "Empty recovery")
    # Select a populated local service day without hardcoding synthetic traffic counts.
    source = (
        ROOT
        / "var/lake/batches"
        / full["delivery"]
        / full["batch"]
        / "gold/fact_passenger_journeys"
    )
    query = """import duckdb,sys
rows = duckdb.read_parquet(sys.argv[1]).filter("year(serviceDate)=2025")
print(*rows.aggregate("serviceDate, count(*)").order("serviceDate").fetchone())
"""
    day, count = subprocess.check_output(
        ["var/checks/bin/python", "-c", query, str(source / "*.parquet")], text=True, cwd=ROOT
    ).split()
    daily = run("daily", {"seed": seed, "day": day}, STEPS)
    check(
        daily["batch"] == full["batch"] and daily["snapshot"] == full["snapshot"],
        "Replaying a day changed the batch or snapshot",
    )
    check(f"expected={count} missing=0 extra=0" in daily["check"], "Wrong daily population")
    maintained = run("maintenance", {"seed": seed}, ["plan", "compact"])
    check("differences=0" in maintained["maintenance"], "Maintenance changed records")
    result = run("benchmark", {"size": "small"}, ["plan", "benchmark"])
    check((ROOT / result["report"] / "SUCCESS").exists(), "Incomplete performance report")
    print(f"VERIFIED recovery, daily replay ({day}, {count} journeys), maintenance and benchmark")


if __name__ == "__main__":
    main()
