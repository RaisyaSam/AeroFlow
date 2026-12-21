"""Exercise CI policy, source hygiene and delivery failure paths."""

import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

import package
import yaml


class Workflow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.workflow = yaml.load(
            Path(".github/workflows/validate.yml").read_text(), Loader=yaml.BaseLoader
        )
        cls.jobs = cls.workflow["jobs"]

    def test_read_only_and_pinned(self):
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertEqual(set(self.workflow["on"]), {"pull_request", "push", "workflow_dispatch"})
        for job in self.jobs.values():
            self.assertNotIn("permissions", job)
            self.assertGreater(int(job["timeout-minutes"]), 0)
            for step in job["steps"]:
                if "uses" in step:
                    self.assertRegex(step["uses"], r"^actions/[-a-z]+@[a-f0-9]{40}$")
                    if "checkout@" in step["uses"]:
                        self.assertEqual(step["with"]["persist-credentials"], "false")
                self.assertNotIn("continue-on-error", step)

    def test_delivery_requires_both_suites(self):
        delivery = self.jobs["delivery"]
        self.assertEqual(set(delivery["needs"]), {"local", "distributed"})
        self.assertEqual(delivery["if"], "github.event_name != 'pull_request'")
        for job in delivery["needs"]:
            self.assertEqual(self.jobs[job]["needs"], "checks")
            self.assertIn("always()", self.jobs[job]["steps"][-1]["if"])
        upload = delivery["steps"][-1]["with"]
        self.assertEqual(
            upload["path"].split(), ["var/ci/AeroFlow.zip", "var/ci/AeroFlow.zip.sha256"]
        )

    def test_optional_benchmark_and_valid_targets(self):
        self.assertEqual(
            self.workflow["on"]["workflow_dispatch"]["inputs"]["benchmark"]["default"], "false"
        )
        steps = [step for job in self.jobs.values() for step in job["steps"] if "run" in step]
        (benchmark,) = [step for step in steps if "cluster-benchmark" in step["run"]]
        self.assertEqual(
            benchmark["if"], "github.event_name == 'workflow_dispatch' && inputs.benchmark"
        )
        targets = {step["run"].split()[-1] for step in steps}
        self.assertTrue(
            {"ci-local", "ci-distributed", "ci-data", "ci-airflow", "ci-browser"} <= targets
        )
        makefile = Path("Makefile").read_text().splitlines()
        for name in targets:
            self.assertTrue(any(line.startswith(name + ":") for line in makefile), name)

    def test_source_format_and_shell_syntax(self):
        for path in package.paths():
            content = package.read(path)
            if (
                path.suffix in {".scala", ".sbt", ".py", ".sh", ".yml"}
                or path.name == "Makefile"
                or content.startswith(b"#!")
            ):
                self.assertTrue(content.endswith(b"\n"), path)
                self.assertNotIn(b"\r", content, path)
                self.assertTrue(all(line.rstrip() == line for line in content.splitlines()), path)
            if content.startswith(b"#!") and b"sh" in content.splitlines()[0]:
                subprocess.run(
                    ["bash" if b"bash" in content.splitlines()[0] else "sh", "-n", path], check=True
                )


class Delivery(unittest.TestCase):
    def test_denies_generated_files_links_and_credentials(self):
        with (
            tempfile.TemporaryDirectory() as temp,
            patch.object(package, "ROOT", Path(temp).resolve()),
        ):
            root = package.ROOT
            (root / "docs").mkdir()
            for name in ["store.env", "docs/raw.parquet", "docs/local.jar", "docs/log.zip"]:
                (root / name).write_text("example")
                with self.assertRaises(ValueError):
                    package.read(Path(name))
            (root / "docs/test.md").symlink_to(root / "store.env")
            with self.assertRaises(ValueError):
                package.read(Path("docs/test.md"))
            (root / "README.md").write_text("MINIO_ROOT_PASSWORD=" + "0" * 48)
            with self.assertRaises(ValueError):
                package.read(Path("README.md"))

    def test_repeatable_and_runnable_without_git(self):
        with tempfile.TemporaryDirectory() as temp:
            target = Path(temp).resolve() / "first.zip"
            package.build(target)
            with ZipFile(target) as archive:
                archive.extractall(target.parent)
            with patch.object(package, "ROOT", target.parent / "AeroFlow"):
                other = target.with_name("second.zip")
                package.build(other)
            self.assertEqual(target.read_bytes(), other.read_bytes())


class Pipeline(unittest.TestCase):
    def test_stop_on_failure_and_always_clean_up(self):
        # Test the shell runner itself with a temporary Makefile, without recursion.
        script = Path("ci/run.sh").read_text()
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            (root / "ci").mkdir()
            (root / "ci/run.sh").write_text(script)
            (root / "var").mkdir()
            (root / "var/store.env").touch()
            (root / "Makefile").write_text(
                '%:\n\t@echo $@ >> calls\n\t@test "$@" != "ci-integration"\n'
            )
            result = subprocess.run(
                ["bash", "ci/run.sh"], cwd=root, capture_output=True, check=False
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(
                (root / "calls").read_text().splitlines(),
                ["ci-check", "ci-compile", "ci-local", "ci-integration", "down"],
            )
