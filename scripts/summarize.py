"""Check benchmark evidence independently and export a portable report."""

import csv
import json
import re
import sys
from pathlib import Path
from statistics import median


def read_table(path):
    with path.open() as f:
        return list(csv.DictReader(f, delimiter="\t"))


def verify(report):
    if not (report / "SUCCESS").exists():
        raise ValueError(f"Incomplete benchmark in {report}")
    results = read_table(report / "runs.tsv")
    medians = read_table(report / "medians.tsv")
    stages = json.loads((report / "ui-stages.json").read_text())
    done = {s["stageId"] for s in stages if s["status"] == "COMPLETE"}
    reference = {}
    summary = []
    reducers = []
    plans = []
    for row in medians:
        family, name = row["family"], row["variant"]
        rows = [r for r in results if r["variant"] == name and int(r["round"])]
        times = [int(r["us"]) for r in rows]
        if len(times) < 3 or len(times) % 2 == 0 or median(times) != int(row["medianUs"]):
            raise ValueError(f"Invalid median for {name}")
        data = (report / f"{name}-rows.txt").read_text()
        if reference.setdefault(family, data) != data:
            raise ValueError(f"Unequal results in {family}")
        plan = (report / f"{name}.txt").read_text()
        plan = re.sub(r"file:[^\n\]]*?/benchmarks/run-\d+/", "file:RUN/", plan)
        plans.append(f"## {name}\n\n```text\n{plan.rstrip()}\n```\n")
        r = next(x for x in rows if x["us"] == row["medianUs"])
        tasks = read_table(report / f"{family}-{name}-{r['round']}.tsv")
        if len(tasks) != int(r["tasks"]) or any(int(t["stage"]) not in done for t in tasks):
            raise ValueError(f"Task data disagrees with Spark UI for {name}")
        for metric in ("inputBytes", "shuffleRead", "shuffleWrite", "diskSpill", "memorySpill"):
            if sum(int(t[metric]) for t in tasks) != int(r[metric]):
                raise ValueError(f"Task totals disagree for {name} {metric}")
        summary.append(
            f"| {family} | {name} | {median(times) / 1000:,.2f} | {len(tasks)} | "
            f"{int(r['inputBytes']):,} | {int(r['shuffleRead']):,} | {int(r['shuffleWrite']):,} | "
            f"{int(r['diskSpill']):,} | {int(r['memorySpill']):,} | {r['maxTaskMs']} |"
        )
        if family == "join":
            stage = max(tasks, key=lambda t: int(t["shuffleRows"]))["stage"]
            parts = sorted(
                (t for t in tasks if t["stage"] == stage), key=lambda t: int(t["partition"])
            )
            reducers.append(
                f"| {name} | {stage} | "
                + " · ".join(t["shuffleRows"] for t in parts)
                + " | "
                + " · ".join(t["ms"] for t in parts)
                + " |"
            )
    if reference["format"] != reference["refresh"]:
        raise ValueError("Monthly totals differ across workloads")
    text = [
        "# Spark benchmark evidence",
        "",
        (
            "The counters below come from the run with the median elapsed time. "
            "Task times include scheduling overhead. Bytes are Spark task metrics."
        ),
        "",
        "| Workload | Variant | Median ms | Tasks | Input B | Shuffle read B | Shuffle write B | Disk spill B | Memory spill B | Max task ms |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
        *summary,
        "",
        "## Most heavily loaded shuffle stage per join strategy",
        "",
        (
            "The two lists align by task partition. The stage with the largest single shuffle input is shown. "
            "A broadcast join shuffles aggregate results only."
        ),
        "",
        "| Variant | Stage | Shuffle records per task | Duration per task in ms |",
        "|---|---:|---|---|",
        *reducers,
        "",
        "## Run details",
        "",
        "```text",
    ]
    for file in ("environment.txt", "profile.txt", "inputs.tsv", "compaction.txt"):
        text.append((report / file).read_text().strip())
    text.extend(["```", "", "## Formatted plans", "", *plans])
    return "\n".join(text)


if __name__ == "__main__":
    print(verify(Path(sys.argv[1])))
