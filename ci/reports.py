"""Require the report created by this run, even if earlier reports exist."""

import subprocess
import sys
from pathlib import Path

ROOT = Path("var/reports/v1-small-42-normal-KUL-clean")


def main():
    previous = set(ROOT.glob("run-*"))
    subprocess.run(["make", "analyze"], check=True)
    new = set(ROOT.glob("run-*")) - previous
    if len(new) != 1:
        raise RuntimeError(f"Expected one new default report, found {len(new)}")
    subprocess.run([sys.executable, "scripts/check_reports.py", new.pop()], check=True)


if __name__ == "__main__":
    main()
