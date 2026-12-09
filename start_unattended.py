"""Start keep_collecting.py outside Cursor's process tree.

Cursor background shells live in a Windows job object. When the agent
session goes idle, that job is torn down and every collector started
from chat dies. Win32_Process.Create is owned by WMI, so the supervisor
survives Cursor and keeps spawning resume-safe collectors.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys

from keep_collecting import PYTHON, ROOT, log


def wmi_create(command_line: str, cwd: str) -> int:
    script = (
        "$r = Invoke-CimMethod -ClassName Win32_Process -MethodName Create "
        "-Arguments @{CommandLine = $env:JOBSPY_CMD; CurrentDirectory = $env:JOBSPY_CWD}; "
        "if ($r.ReturnValue -ne 0) { Write-Error \"WMI Create failed: $($r.ReturnValue)\"; exit 1 }; "
        "$r.ProcessId"
    )
    env = os.environ.copy()
    env["JOBSPY_CMD"] = command_line
    env["JOBSPY_CWD"] = cwd
    out = subprocess.check_output(
        ["powershell", "-NoProfile", "-Command", script],
        text=True,
        errors="replace",
        env=env,
    )
    return int(out.strip())


def supervisor_pids() -> list[int]:
    try:
        out = subprocess.check_output(
            [
                "powershell",
                "-NoProfile",
                "-File",
                str(ROOT / "list_python_jobs.ps1"),
            ],
            text=True,
            errors="replace",
            stderr=subprocess.DEVNULL,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        return []
    text = out.strip()
    if not text:
        return []
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return []
    if isinstance(payload, dict):
        payload = [payload]
    pids: list[int] = []
    for row in payload:
        command = str(row.get("CommandLine") or "")
        pid = row.get("ProcessId")
        if pid and "keep_collecting.py" in command.lower():
            pids.append(int(pid))
    return pids


def main() -> int:
    existing = supervisor_pids()
    if existing:
        print(f"keep_collecting.py already running pids={existing}", flush=True)
        return 0
    command = f'"{PYTHON}" "{ROOT / "keep_collecting.py"}"'
    pid = wmi_create(command, str(ROOT))
    log(f"detached supervisor pid={pid}")
    print(f"started detached keep_collecting.py pid={pid}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
