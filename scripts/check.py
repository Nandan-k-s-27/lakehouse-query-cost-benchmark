"""Every check that CI runs, side by side: `uv run python scripts/check.py`.

--fix   first repair what ruff can repair
--fast  leave out the tests, for a check before each commit
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FAST = {
    "lint": ["ruff", "check", "."],
    "format": ["ruff", "format", "--check", "."],
    "published results": ["harness.cli", "report", "--check"],
}
TESTS = {"tests": ["pytest", "-n", "auto", "--maxprocesses", "4", "--dist", "loadfile"]}
FIXES = (["ruff", "check", "--fix", "."], ["ruff", "format", "."])


def command(arguments: list[str]) -> list[str]:
    return [sys.executable, "-m", *arguments]


def run_all(checks: dict[str, list[str]]) -> list[str]:
    """Start every check at once, print the output of those that fail, and return their names."""
    failed = []
    with tempfile.TemporaryDirectory() as folder:
        running = {}
        for name, arguments in checks.items():
            log = Path(folder) / f"{name}.log"  # a file, because a full pipe would block the check
            with log.open("wb") as output:
                started = time.monotonic()
                process = subprocess.Popen(command(arguments), cwd=ROOT, stdout=output, stderr=subprocess.STDOUT)
            running[name] = (process, log, started)
        for name, (process, log, started) in running.items():
            passed = process.wait() == 0
            print(f"{'ok    ' if passed else 'FAILED'} {name} ({time.monotonic() - started:.0f} s)", flush=True)
            if not passed:
                failed.append(name)
                print(log.read_text("utf-8", errors="replace"), flush=True)
    return failed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--fix", action="store_true")
    parser.add_argument("--fast", action="store_true")
    options = parser.parse_args()
    sys.stdout.reconfigure(errors="backslashreplace")
    if options.fix:
        for arguments in FIXES:
            subprocess.run(command(arguments), cwd=ROOT, check=False)
    failed = run_all(FAST if options.fast else FAST | TESTS)
    if failed:
        raise SystemExit(f"failed: {', '.join(failed)}")


if __name__ == "__main__":
    main()
