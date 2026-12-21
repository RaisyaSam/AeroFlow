"""Small local DAGs. Parsing this file never starts Spark or opens the catalog."""

from datetime import timedelta

import pendulum
from aeroflow_jobs import STEPS, dispatch
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException


@task(multiple_outputs=False)
def action(kind, step, state):
    try:
        return dispatch(kind, step, state, get_current_context())
    except ValueError as exc:
        raise AirflowFailException(str(exc)) from exc


def workflow(kind, steps, parameters):
    with DAG(
        dag_id="aeroflow_" + kind,
        schedule="@daily" if kind == "daily" else None,
        start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
        catchup=False,
        max_active_runs=1,
        params=parameters,
        tags=["aeroflow", "synthetic", "local"],
        default_args={
            "owner": "Raisya Sam",
            "retries": 2,
            "retry_delay": timedelta(minutes=1),
            "retry_exponential_backoff": True,
            "execution_timeout": timedelta(hours=2),
        },
    ) as dag:
        state = {}
        for step in steps:
            options = {"task_id": step}
            if step == "plan":
                options["retries"] = 0
            state = action.override(**options)(kind, step, state)
    return dag


seed = Param(42, type="integer", minimum=0, maximum=2147483647)
daily = workflow(
    "daily",
    STEPS,
    {
        "seed": seed,
        "day": Param(None, type=["null", "string"], format="date"),
    },
)
backfill = workflow(
    "backfill",
    STEPS,
    {
        "seed": seed,
        "from_date": Param("2025-01-01", type="string", format="date"),
        "until_date": Param("2025-07-01", type="string", format="date"),
    },
)
maintenance = workflow("maintenance", ("plan", "compact"), {"seed": seed})
benchmark = workflow(
    "benchmark",
    ("plan", "benchmark"),
    {
        "size": Param("small", enum=["small", "medium"]),
    },
)
