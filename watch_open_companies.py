"""Restart the company search when its process dies before the list is finished.

A clean finish writes logs/open_companies.done. Anything else — a crash, a
killed interpreter — leaves that file absent, and this watcher starts the
search again. Finished companies are skipped by the search itself.
"""

from __future__ import annotations

import os
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PYTHON = ROOT / ".venv" / "Scripts" / "python.exe"
LOG = ROOT / "logs" / "open_companies.log"
DONE = ROOT / "logs" / "open_companies.done"
SCRIPT = "collect_open_companies.py"


def note(line: str) -> None:
    print(line, flush=True)


def collector_running() -> bool:
    try:
        out = subprocess.check_output(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "Get-CimInstance Win32_Process -Filter \"Name = 'python.exe'\" | "
                "Where-Object { $_.CommandLine -match 'collect_open_companies\\.py' } | "
                "Select-Object -ExpandProperty ProcessId",
            ],
            text=True,
            errors="replace",
        )
    except (subprocess.CalledProcessError, OSError):
        return True
    return bool(out.strip())


def run_once() -> int:
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["PYTHONIOENCODING"] = "utf-8"
    with LOG.open("a", encoding="utf-8") as handle:
        proc = subprocess.Popen(
            [str(PYTHON), "-u", str(ROOT / SCRIPT)],
            cwd=str(ROOT),
            stdout=handle,
            stderr=subprocess.STDOUT,
            env=env,
        )
        return proc.wait()


def main() -> int:
    note(
        "Paused: open-company watcher stays off until descriptions can be fetched."
    )
    return 0
    note("watcher started")
    while True:
        if DONE.exists():
            note("company search finished; watcher stopping")
            return 0
        if collector_running():
            time.sleep(30)
            continue
        note("company search is not running; resuming")
        code = run_once()
        if DONE.exists():
            note(f"company search finished with code {code}; watcher stopping")
            return 0
        note(f"company search stopped with code {code}; resuming in 30s")
        time.sleep(30)


if __name__ == "__main__":
    raise SystemExit(main())
