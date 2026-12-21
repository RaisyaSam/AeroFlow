import json
import subprocess
import tempfile
import unittest
from datetime import date
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import aeroflow_jobs as jobs
from dags.aeroflow import backfill, benchmark, daily, maintenance


class WorkflowTests(unittest.TestCase):
    def test_edges_and_retry_guards(self):
        for dag, names in (
            (daily, jobs.STEPS),
            (backfill, jobs.STEPS),
            (maintenance, ("plan", "compact")),
            (benchmark, ("plan", "benchmark")),
        ):
            self.assertFalse(dag.catchup)
            self.assertEqual(dag.max_active_runs, 1)
            self.assertEqual(set(dag.task_ids), set(names))
            for i, name in enumerate(names):
                task = dag.get_task(name)
                self.assertEqual(task.upstream_task_ids, set(names[i - 1 : i]) if i else set())
                self.assertEqual(task.retries, 2 if i else 0)
                self.assertTrue(task.retry_exponential_backoff)
                self.assertEqual(task.trigger_rule, "all_success")

    def test_daily_logical_date_and_override(self):
        logical = date(2024, 2, 29)
        self.assertEqual(jobs.plan("daily", {"seed": 1}, logical)["end"], "2024-03-01")
        state = jobs.plan("daily", {"seed": 1, "day": "2025-12-31"}, logical)
        self.assertEqual(state["end"], "2026-01-01")

    def test_invalid_dates_and_inputs(self):
        for end in ("2025-01-01", "2024-12-31", "2027-01-01", "bad"):
            with self.assertRaises(ValueError):
                jobs.plan(
                    "backfill", {"seed": 1, "from_date": "2025-01-01", "until_date": end}, None
                )
        for seed in (-1, True, "1; echo", 2**31):
            with self.assertRaises(ValueError):
                jobs.plan("maintenance", {"seed": seed}, None)
        with self.assertRaises(ValueError):
            jobs.plan("benchmark", {"size": "bad"}, None)

    def test_exact_batch_replay_and_interval(self):
        state = jobs.plan("daily", {"seed": 42}, date(2025, 7, 1))
        digest = "9" * 64
        with patch.object(
            jobs, "invoke", return_value=f"Bronze {state['delivery']} {digest}"
        ) as call:
            pinned = jobs.execute("bronze", state)
            jobs.execute("silver_gold", pinned)
            self.assertEqual(call.call_args.kwargs["REPLAY_BATCH"], digest)
            call.return_value = "table snapshot=123 rows=100"
            self.assertEqual(jobs.execute("merge", pinned)["snapshot"], "123")
            self.assertEqual(
                call.call_args.kwargs,
                {
                    "LAKE_BATCH": digest,
                    "DELIVERY": state["delivery"],
                    "FROM_DATE": "2025-07-01",
                    "UNTIL_DATE": "2025-07-02",
                },
            )
            call.return_value = "missing receipt"
            with self.assertRaises(ValueError):
                jobs.execute("bronze", state)

    def test_quarantine_stops_validation(self):
        with (
            tempfile.TemporaryDirectory() as temp,
            patch.object(jobs, "ROOT", Path(temp)),
            patch.object(jobs, "invoke") as command,
        ):
            state = dict(jobs.plan("daily", {"seed": 42}, date.today()), batch="a" * 64)
            path = jobs.ROOT / "var/lake/batches" / state["delivery"] / state["batch"]
            path.mkdir(parents=True)
            (path / "status").write_text("HELD")
            with self.assertRaises(ValueError):
                jobs.execute("quality", state)
            command.assert_not_called()

    def test_failure_audit_and_retry_same_batch(self):
        ti = SimpleNamespace(dag_id="daily", run_id="example", try_number=1)
        state = {"delivery": "v1-small-42-normal-KUL-clean", "batch": "b" * 64}
        with (
            tempfile.TemporaryDirectory() as temp,
            patch.object(jobs, "RUNS", Path(temp)),
            patch.object(
                jobs, "invoke", side_effect=[subprocess.CalledProcessError(1, "make"), "ok"]
            ),
        ):
            with self.assertRaises(subprocess.CalledProcessError):
                jobs.dispatch("daily", "silver_gold", state, {"ti": ti})
            ti.try_number = 2
            jobs.dispatch("daily", "silver_gold", state, {"ti": ti})
            events = [
                json.loads(x) for x in (jobs.RUNS / "attempts.jsonl").read_text().splitlines()
            ]
            self.assertEqual(
                [(x["status"], x["attempt"]) for x in events],
                [("START", 1), ("FAILED", 1), ("START", 2), ("SUCCESS", 2)],
            )
            self.assertTrue(all(x["payload"] == state for x in events))
