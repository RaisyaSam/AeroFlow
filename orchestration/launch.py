"""Run a single local DAG without a web server or persistent scheduler."""

import json
import os
import subprocess
import sys

from aeroflow_jobs import ROOT


def launch(kind, params):
    if kind not in {"daily", "backfill", "maintenance", "benchmark"}:
        raise ValueError("Unknown workflow")
    command = [
        "sh",
        "scripts/airflow",
        "dags",
        "test",
        "aeroflow_" + kind,
        "--conf",
        json.dumps(params),
    ]
    return subprocess.run(command, cwd=ROOT, check=False).returncode


if __name__ == "__main__":
    kind = sys.argv[1]
    params = {"seed": int(os.environ.get("SEED", "42"))}
    if kind == "daily":
        params["day"] = os.environ["DAY"]
    elif kind == "backfill":
        params.update(from_date=os.environ["FROM_DATE"], until_date=os.environ["UNTIL_DATE"])
    sys.exit(launch(kind, params))
