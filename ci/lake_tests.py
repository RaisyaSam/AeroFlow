"""Mutation checks use disposable copies of the published synthetic batches."""

import shutil
import tempfile
import unittest
from pathlib import Path

from check_lake import verify


class Corruption(unittest.TestCase):
    def copy(self, kind):
        lake = Path("var/lake")
        name = "v1-small-42-normal-KUL-" + kind
        source = next(p for p in (lake / "batches" / name).iterdir() if (p / "status").exists())
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        for layer in ("bronze", "batches"):
            relative = Path(layer) / name / source.name
            shutil.copytree(lake / relative, Path(temp.name) / relative)
        return Path(temp.name) / relative

    def test_changed_source_bytes(self):
        batch = self.copy("clean")
        bronze = batch.parents[2] / "bronze" / batch.parent.name / batch.name
        source = next((bronze / "aircraft").glob("*.parquet"))
        with source.open("ab") as stream:
            stream.write(b"corrupt")
        with self.assertRaisesRegex(ValueError, "aircraft/"):
            verify(batch)

    def test_held_batch_cannot_publish(self):
        batch = self.copy("faults")
        (batch / "gold").mkdir()
        with self.assertRaisesRegex(ValueError, "fault publication gate"):
            verify(batch)

    def test_extra_quality_rows_fail_reconciliation(self):
        folder = self.copy("clean") / "gold" / "agg_data_quality_metrics"
        part = max(folder.glob("*.parquet"), key=lambda file: file.stat().st_size)
        shutil.copyfile(part, folder / "extra.parquet")
        with self.assertRaisesRegex(ValueError, "quality"):
            verify(folder.parents[1])


if __name__ == "__main__":
    unittest.main(verbosity=2)
