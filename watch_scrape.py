"""Keep Indeed scraping while the machine is on. Restart a collector that dies.

City searches run first. When that queue is finished, company-city searches
for companies that already hit the result cap take over. Glassdoor,
ZipRecruiter, LinkedIn, and the JobSpy ATS collectors stay off.
"""

from __future__ import annotations

import subprocess
import time
from pathlib import Path

from keep_collecting import PYTHON, ROOT, log, pids_matching

LOG = ROOT / "logs" / "watch_scrape.log"
CREATE_NEW_PROCESS_GROUP = getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0)
CREATE_NO_WINDOW = 0x08000000
CREATE_BREAKAWAY_FROM_JOB = 0x01000000


def note(line: str) -> None:
    LOG.parent.mkdir(exist_ok=True)
    with LOG.open("a", encoding="utf-8") as handle:
        handle.write(line + "\n")
    log(line)


def running(script: str) -> bool:
    return bool(pids_matching(script))


def tail(path: Path) -> str:
    try:
        data = path.read_bytes()[-4000:]
    except OSError:
        return ""
    return data.decode("utf-8", errors="replace")


def run_once(script: str, workers: int) -> int:
    log_path = ROOT / "logs" / f"{Path(script).stem}.log"
    handle = log_path.open("a", encoding="utf-8")
    flags = CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW | CREATE_BREAKAWAY_FROM_JOB
    argv = [str(PYTHON), "-u", str(ROOT / script), "--workers", str(workers)]
    note(f"starting {script} workers={workers}")
    try:
        proc = subprocess.Popen(
            argv,
            cwd=str(ROOT),
            stdout=handle,
            stderr=subprocess.STDOUT,
            creationflags=flags,
        )
    except OSError:
        proc = subprocess.Popen(
            argv,
            cwd=str(ROOT),
            stdout=handle,
            stderr=subprocess.STDOUT,
            creationflags=CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW,
        )
    code = proc.wait()
    note(f"{script} exited {code}")
    return code


def watch(script: str, workers: int, idle_marker: str) -> None:
    while True:
        if running(script):
            time.sleep(30)
            continue
        code = run_once(script, workers)
        if code == 0 and idle_marker in tail(ROOT / "logs" / f"{Path(script).stem}.log"):
            note(f"{script} has nothing left")
            return
        note(f"{script} stopped; resuming in 20s")
        time.sleep(20)


def main() -> int:
    note("watcher started")
    watch("collect_city_splits.py", 3, "0 city searches to run")
    watch("collect_org_city_splits.py", 3, "Nothing to do.")
    note("both queues finished; watcher staying up")
    while True:
        time.sleep(300)
        if not running("collect_org_city_splits.py"):
            note("company city queue still idle")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
