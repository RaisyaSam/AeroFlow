"""Local process adapter. All table operations stay in the existing command line jobs."""

import fcntl
import json
import os
import re
import subprocess
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
RUNS = ROOT / "var" / "orchestration"
STEPS = ("plan", "generate", "bronze", "silver_gold", "quality", "merge", "reconcile")


def plan(kind, params, logical_date):
    if kind == "benchmark":
        size = params["size"]
        if size not in ("small", "medium"):
            raise ValueError("Unsupported benchmark size")
        return {"size": size}
    seed = params["seed"]
    if type(seed) is not int or not 0 <= seed <= 2147483647:
        raise ValueError("Invalid seed")
    result = {"seed": seed, "delivery": f"v1-small-{seed}-normal-KUL-clean"}
    if kind == "maintenance":
        return result
    if kind == "daily":
        start = date.fromisoformat(params["day"]) if params.get("day") else logical_date
        if not start:
            raise ValueError("Specify a service day")
        end = start + timedelta(days=1)
    elif kind == "backfill":
        start, end = (date.fromisoformat(params[k]) for k in ("from_date", "until_date"))
    else:
        raise ValueError("Unknown workflow")
    if not 1 <= (end - start).days <= 366:
        raise ValueError("Expected a nonempty interval of at most 366 days")
    return dict(result, start=start.isoformat(), end=end.isoformat())


def invoke(args, **variables):
    # Do not pass scheduler credentials, ambient date filters or MAKEFLAGS to jobs.
    env = {
        k: os.environ[k]
        for k in ("PATH", "HOME", "TMPDIR", "USER", "JAVA_HOME", "DOCKER_HOST", "DOCKER_CONTEXT")
        if k in os.environ
    }
    env.update(variables)
    process = subprocess.run(
        args,
        cwd=ROOT,
        env=env,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        check=False,
    )
    print(process.stdout[-5000:], flush=True)
    process.check_returncode()
    return process.stdout


def execute(step, state):
    state = dict(state)
    if step == "benchmark":
        log = invoke(["make", "benchmark"], BENCH_SIZE=state["size"])
        report = Path(re.findall(r"Verified (.+/report)$", log, re.MULTILINE)[-1])
        invoke(["python3", "scripts/summarize.py", str(report)])
        return dict(state, report=str(report.relative_to(ROOT)))
    delivery = state["delivery"]
    options = {"DELIVERY": delivery}
    if step == "generate":
        if not (ROOT / "var/generated" / delivery / "manifest.txt").is_file():
            invoke(["make", "generate"], SEED=str(state["seed"]))
    elif step == "bronze":
        log = invoke(["make", "ingest"], **options)
        matches = re.findall(rf"Bronze {re.escape(delivery)} ([0-9a-f]{{64}})$", log, re.MULTILINE)
        if len(matches) != 1:
            raise ValueError("No unique Bronze receipt")
        state["batch"] = matches[0]
    elif step == "compact":
        log = invoke(["make", "ice-compact"], **options)
        state["maintenance"] = re.findall(r"Maintenance before=.+$", log, re.MULTILINE)[-1]
    else:
        batch = state["batch"]
        if not re.fullmatch("[0-9a-f]{64}", batch):
            raise ValueError("Invalid batch")
        folder = ROOT / "var/lake/batches" / delivery / batch
        if step == "silver_gold":
            invoke(["make", "pipeline"], REPLAY_BATCH=batch, **options)
        elif step == "quality":
            if (folder / "status").read_text().strip() != "READY":
                raise ValueError("Batch not READY")
            invoke(["var/checks/bin/python", "scripts/check_lake.py", str(folder)])
        elif step in ("merge", "reconcile"):
            options.update(LAKE_BATCH=batch, FROM_DATE=state["start"], UNTIL_DATE=state["end"])
            if step == "merge":
                log = invoke(["make", "backfill"], **options)
                state["snapshot"] = re.findall(r" snapshot=(\d+) rows=", log)[-1]
            else:
                log = invoke(["make", "ice-check-range"], **options)
                state["check"] = re.findall(r"Interval \[.+ missing=0 extra=0$", log, re.MULTILINE)[
                    -1
                ]
        else:
            raise ValueError("Unknown action")
    return state


def dispatch(kind, step, state, context):
    RUNS.mkdir(parents=True, exist_ok=True)
    ti = context["ti"]
    base = {"dag": ti.dag_id, "run": ti.run_id, "step": step, "attempt": ti.try_number}

    def record(status, payload, **extra):
        row = dict(base, utc=datetime.now(UTC).isoformat(), status=status, payload=payload, **extra)
        with (RUNS / "attempts.jsonl").open("a") as log:
            fcntl.flock(log, fcntl.LOCK_EX)
            log.write(json.dumps(row) + "\n")

    record("START", state)
    try:
        if step == "plan":
            logical = context.get("logical_date")
            result = plan(kind, context["params"], logical.date() if logical else None)
        else:
            # Serialize sbt, the H2 catalog and the SQLite-backed local workload across DAGs.
            with (RUNS / "writer.lock").open("a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                result = execute(step, state)
    except Exception as error:
        record("FAILED", state, error=type(error).__name__)
        raise
    record("SUCCESS", result)
    return result
