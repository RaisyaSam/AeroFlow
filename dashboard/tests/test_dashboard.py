"""End-to-end checks against the actual small clean and held deliveries."""

import json
import re
import subprocess
import threading
import unittest
from http.client import HTTPConnection
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import data
import server


class Facts(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.clean = next(b["id"] for b in data.catalog() if b["delivery"] == data.DEFAULT)
        cls.result = data.operations(cls.clean)

    def test_operations_and_boarding_grains(self):
        result = self.result
        totals = result["totals"]
        self.assertEqual(
            (totals["scheduled"], totals["operated"], totals["cancelled"]), (59, 57, 2)
        )
        self.assertEqual(totals["passengers"], 10000)
        self.assertEqual(
            result["journey"],
            {"boardings": 10000, "people": 9741, "transfers": 259, "late": 411},
        )
        self.assertEqual(sum(f["people"] * f["legs"] for f in result["frequency"]), 10000)
        self.assertEqual(sum(r["passengers"] for r in result["routes"]), totals["passengers"])
        self.assertEqual(sum(r["punctual"] for r in result["routes"]), totals["punctual"])

    def test_filter_uses_service_month(self):
        for t in self.result["trend"]:
            selected = data.operations(self.clean, t["period"])
            self.assertEqual(selected["journey"]["boardings"], t["passengers"])
            self.assertEqual(selected["totals"]["scheduled"], t["scheduled"])
        self.assertEqual(data.operations(self.clean, "1999-01")["routes"], [])
        with self.assertRaises(ValueError):
            data.operations(self.clean, "2025-13")

    def test_held_data_is_not_gold(self):
        held = next(
            b["id"]
            for b in data.catalog()
            if b["delivery"] == data.DEFAULT.replace("clean", "faults")
        )
        with self.assertRaises(ValueError):
            data.operations(held)
        proof = data.quality(data.select_batch(held, False))
        self.assertEqual(sum(r["n"] for r in proof["rejects"]), 3)
        self.assertEqual({json.loads(r["example"])["eventId"] for r in proof["rejects"]}, {0, 1, 2})
        self.assertTrue(all(r["sourceFile"] for r in proof["rejects"]))

    def test_lineage_and_coordinates(self):
        d = data.lineage(self.clean)
        self.assertEqual(len(d["counts"]), 11)
        self.assertEqual(len(d["models"]), 13)
        self.assertEqual(
            d["models"]["fact_passenger_journeys"], self.result["journey"]["boardings"]
        )
        self.assertEqual(
            sum(x["rows"] for x in d["sources"]),
            sum(x["inputRows"] for x in d["counts"]),
        )
        ports = json.loads((server.STATIC / "airports.json").read_text())
        code = (data.ROOT / "src/main/scala/aeroflow/Reports.scala").read_text()
        coords = {
            k: [float(lon), float(lat)]
            for k, lat, lon in re.findall(r'\("([A-Z]{3})",(-?[\d.]+),(-?[\d.]+)\)', code)
        }
        self.assertEqual(ports, coords)
        self.assertEqual(set(ports), {p["code"] for p in self.result["ports"]})

    def test_measured_benchmarks_only(self):
        for report in data.benchmarks():
            medians = data.tsv(data.VAR / "benchmarks" / report["run"] / "report" / "medians.tsv")
            self.assertEqual(
                {v["variant"]: v["us"] for v in report["variants"]},
                {v["variant"]: v["medianUs"] for v in medians},
            )
            for v in report["variants"]:
                self.assertEqual(
                    max(int(t["shuffleRows"]) for t in v["partitions"]),
                    int(v["maxShuffleRows"]),
                )
        with TemporaryDirectory() as name, patch.object(data, "VAR", Path(name)):
            (Path(name) / "benchmarks/run-1/report").mkdir(parents=True)
            self.assertEqual(data.benchmarks(), [])
            self.assertEqual(data.catalog(), [])

    def test_failed_drill_releases_writer_and_is_never_reported_as_completed(self):
        with (
            TemporaryDirectory() as name,
            patch.object(data, "ROOT", Path(name)),
            patch.object(data, "VAR", Path(name) / "var"),
            patch.object(
                server.subprocess,
                "run",
                side_effect=subprocess.CalledProcessError(2, "make"),
            ) as run,
        ):
            jobs = server.Jobs()
            jobs.current = "missing"
            jobs.execute("missing", "simulate")
            self.assertEqual(run.call_args.args[0], ["make", "simulate", "INCIDENT=missing"])
            record = jobs.state("missing")
            self.assertFalse(record["busy"])
            self.assertEqual(record["job"]["status"], "failed")
            self.assertEqual(record["job"]["exit_code"], 2)

    def test_receipts_and_job_guards(self):
        jobs = server.Jobs()
        with TemporaryDirectory() as name, patch.object(data, "VAR", Path(name)):
            self.assertEqual(data.incident("missing"), {})
            with self.assertRaises(ValueError):
                jobs.start("unknown", "simulate", "")
            with self.assertRaises(server.Conflict):
                jobs.start("missing", "recover", "run-1")
            (Path(name) / "sbt.lock").mkdir()
            with self.assertRaises(server.Conflict):
                jobs.start("missing", "simulate", "")


class Api(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.app = server.create(0)
        cls.worker = threading.Thread(target=cls.app.serve_forever, daemon=True)
        cls.worker.start()

    @classmethod
    def tearDownClass(cls):
        cls.app.shutdown()
        cls.app.server_close()
        cls.worker.join()

    def request(self, method, path, body="", headers=None):
        conn = HTTPConnection("127.0.0.1", self.app.server_port, timeout=30)
        try:
            conn.request(method, path, body=body, headers=headers or {})
            r = conn.getresponse()
            return r.status, json.loads(r.read())
        finally:
            conn.close()

    def test_read_scope(self):
        self.assertEqual(self.request("GET", "/api/catalog")[0], 200)
        self.assertEqual(self.request("GET", "/api/operations?id=unknown")[0], 400)
        self.assertEqual(self.request("GET", "/../var/store.env")[0], 404)
        self.assertEqual(
            self.request("GET", "/api/catalog", headers={"Host": "external.invalid"})[0],
            403,
        )

    def test_only_explicit_local_actions(self):
        token = self.request("GET", "/api/catalog")[1]["token"]
        body = json.dumps({"name": "records", "action": "simulate"})
        path = "/api/incident"
        self.assertEqual(self.request("POST", path, body)[0], 403)
        headers = {
            "Origin": f"http://127.0.0.1:{self.app.server_port}",
            "X-AeroFlow": token,
        }
        self.assertEqual(
            self.request("POST", path, body.replace("simulate", "delete"), headers)[0],
            400,
        )
        with patch.object(self.app.jobs, "start") as start:
            self.assertEqual(self.request("POST", path, body, headers)[0], 202)
            start.assert_called_once_with("records", "simulate", None)
