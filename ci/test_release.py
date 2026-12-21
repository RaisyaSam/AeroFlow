"""Check the contents of a portable release, without network or Spark."""

import csv
import re
import struct
import unittest
from collections import defaultdict
from pathlib import Path
from statistics import median
from urllib.parse import unquote, urlsplit

import package


class Release(unittest.TestCase):
    def test_local_markdown_targets_are_packaged(self):
        files = set(package.paths())
        for path in files:
            if path.suffix != ".md":
                continue
            body = re.sub(r"```.*?```", "", path.read_text(), flags=re.DOTALL)
            for raw in re.findall(r"\]\(([^)]+)\)", body):
                url = urlsplit(raw)
                if url.scheme:
                    continue
                target = path.parent / unquote(url.path) if url.path else path
                relative = target.resolve().relative_to(package.ROOT)
                if target.is_dir():
                    self.assertTrue(any(p.is_relative_to(relative) for p in files), raw)
                else:
                    self.assertIn(relative, files, f"{path} -> {raw}")
                if url.fragment:
                    headings = re.findall(r"^#+ (.+)$", target.read_text(), re.MULTILINE)
                    slugs = {re.sub(r"[^\w -]", "", h.lower()).replace(" ", "-") for h in headings}
                    self.assertIn(url.fragment, slugs, f"{path} -> {raw}")

    def test_images_have_no_embedded_text_or_location_metadata(self):
        files = set(Path("screenshots").glob("*.png"))
        preview = Path("screenshots/social-preview.png")
        self.assertIn(preview, files)
        for path in files:
            with path.open("rb") as stream:
                self.assertEqual(stream.read(8), bytes.fromhex("89504e470d0a1a0a"))
                while True:
                    length, kind = struct.unpack(">I4s", stream.read(8))
                    self.assertNotIn(kind, {b"eXIf", b"tEXt", b"iTXt", b"zTXt"}, path)
                    payload = stream.read(length)
                    if kind == b"IHDR" and path == preview:
                        self.assertEqual(struct.unpack(">II", payload[:8]), (1280, 640))
                    stream.read(4)
                    if kind == b"IEND":
                        self.assertEqual(stream.read(), b"")
                        break

    def test_published_benchmark_tables_match_raw_rounds(self):
        for mode in ("local", "cluster"):
            base = Path("docs/performance") / mode
            samples = defaultdict(dict)
            with base.with_suffix(".tsv").open() as f:
                for row in csv.DictReader(f, delimiter="\t"):
                    key = row["family"], row["variant"]
                    index = int(row["round"])
                    self.assertNotIn(index, samples[key])
                    samples[key][index] = row
            self.assertEqual(len(samples), 13)
            report = base.with_suffix(".md").read_text().splitlines()
            for (family, variant), records in samples.items():
                self.assertEqual(set(records), {0, 1, 2, 3})
                us = median(int(records[i]["us"]) for i in range(1, 4))
                measured = next(records[i] for i in range(1, 4) if int(records[i]["us"]) == us)
                fields = (
                    "tasks",
                    "inputBytes",
                    "shuffleRead",
                    "shuffleWrite",
                    "diskSpill",
                    "memorySpill",
                    "maxTaskMs",
                )
                values = " | ".join(f"{int(measured[f]):,}" for f in fields)
                self.assertIn(f"| {family} | {variant} | {us / 1000:,.2f} | {values} |", report)

    def test_sensitive_patterns_are_rejected(self):
        for value in [
            b"/home" + b"/example/files",
            b"/Users" + b"/test/Downloads",
            b"AKIA" + b"A" * 16,
            b"github_pat_" + b"z" * 45,
        ]:
            self.assertIsNotNone(package.SECRET.search(value))

    def test_license_and_notices_survive_packaging(self):
        files = set(package.paths())
        self.assertIn(Path("LICENSE"), files)
        self.assertTrue(Path("LICENSE").read_text().startswith("MIT License"))
        for asset in ("inter", "plus-jakarta-sans", "lucide-static", "world-atlas"):
            notice = Path("dashboard/licenses") / (asset + ".txt")
            self.assertIn(notice, files)
            self.assertIn("copyright", notice.read_text().lower())
