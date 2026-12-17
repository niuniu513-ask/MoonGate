#!/usr/bin/env pythonw
"""MoonGate windowless supervisor, launched by the Windows scheduled task.

This process is started with pythonw.exe (GUI subsystem), so neither the
supervisor nor the gateway it spawns owns a console / terminal window.
It discovers the physical-direct path only inside moonbit365_proxy.py; this
file only keeps the gateway process alive and owns a machine-local mutex.
"""

from __future__ import annotations

import ctypes
import json
import os
import subprocess
import sys
import time
import urllib.request
from ctypes import wintypes
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
GATEWAY_SCRIPT = ROOT / "moonbit365_proxy.py"
LOG_DIR = ROOT / "logs"
SUPERVISOR_LOG = LOG_DIR / "supervisor.log"
RUNTIME_LOG = LOG_DIR / "gateway-runtime.log"

HOST = "127.0.0.1"
PORT = 18080
HEALTH_URL = f"http://{HOST}:{PORT}/health"
MUTEX_NAME = r"Local\MoonGateGateway"
ERROR_ALREADY_EXISTS = 183
CREATE_NO_WINDOW = 0x08000000
JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x2000
JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9

kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
kernel32.CreateMutexW.argtypes = [wintypes.LPVOID, wintypes.BOOL, wintypes.LPCWSTR]
kernel32.CreateMutexW.restype = wintypes.HANDLE
kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
kernel32.CloseHandle.restype = wintypes.BOOL


class JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("PerProcessUserTimeLimit", ctypes.c_longlong),
        ("PerJobUserTimeLimit", ctypes.c_longlong),
        ("LimitFlags", wintypes.DWORD),
        ("MinimumWorkingSetSize", ctypes.c_size_t),
        ("MaximumWorkingSetSize", ctypes.c_size_t),
        ("ActiveProcessLimit", wintypes.DWORD),
        ("Affinity", ctypes.c_size_t),
        ("PriorityClass", wintypes.DWORD),
        ("SchedulingClass", wintypes.DWORD),
    ]


class IOCounters(ctypes.Structure):
    _fields_ = [
        ("ReadOperationCount", ctypes.c_ulonglong),
        ("WriteOperationCount", ctypes.c_ulonglong),
        ("OtherOperationCount", ctypes.c_ulonglong),
        ("ReadTransferCount", ctypes.c_ulonglong),
        ("WriteTransferCount", ctypes.c_ulonglong),
        ("OtherTransferCount", ctypes.c_ulonglong),
    ]


class JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
    _fields_ = [
        ("BasicLimitInformation", JOBOBJECT_BASIC_LIMIT_INFORMATION),
        ("IoInfo", IOCounters),
        ("ProcessMemoryLimit", ctypes.c_size_t),
        ("JobMemoryLimit", ctypes.c_size_t),
        ("PeakProcessMemoryUsed", ctypes.c_size_t),
        ("PeakJobMemoryUsed", ctypes.c_size_t),
    ]


kernel32.CreateJobObjectW.argtypes = [wintypes.LPVOID, wintypes.LPCWSTR]
kernel32.CreateJobObjectW.restype = wintypes.HANDLE
kernel32.SetInformationJobObject.argtypes = [
    wintypes.HANDLE,
    ctypes.c_int,
    wintypes.LPVOID,
    wintypes.DWORD,
]
kernel32.SetInformationJobObject.restype = wintypes.BOOL
kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
kernel32.AssignProcessToJobObject.restype = wintypes.BOOL


def log(message: str) -> None:
    try:
        LOG_DIR.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        with SUPERVISOR_LOG.open("a", encoding="utf-8", newline="\n") as handle:
            handle.write(f"[{stamp}] {message}\n")
    except OSError:
        pass


def create_kill_on_close_job():
    """Ensure the gateway is also terminated if this supervisor dies."""
    job = kernel32.CreateJobObjectW(None, None)
    if not job:
        log(f"CreateJobObjectW failed: winerror={ctypes.get_last_error()}")
        return None
    info = JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
    if not kernel32.SetInformationJobObject(
        job,
        JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
        ctypes.byref(info),
        ctypes.sizeof(info),
    ):
        log(f"SetInformationJobObject failed: winerror={ctypes.get_last_error()}")
        kernel32.CloseHandle(job)
        return None
    return job


def health_ok() -> bool:
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(HEALTH_URL, timeout=2) as response:
            if response.status != 200:
                return False
            payload = json.loads(response.read(65536).decode("utf-8"))
            return bool(
                payload.get("ok") is True
                and payload.get("service") == "moonbit365-openai-proxy"
            )
    except Exception:
        return False


def dsh_running() -> bool:
    """Check for the DSH desktop process without opening a console."""
    try:
        result = subprocess.run(
            ["tasklist", "/FI", "IMAGENAME eq DeepSeek Harness.exe", "/NH"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            errors="replace",
            timeout=5,
            creationflags=CREATE_NO_WINDOW,
            check=False,
        )
        return "DeepSeek Harness.exe" in result.stdout
    except Exception as exc:
        log(f"tasklist probe failed: {exc!r}")
        return False


def launch_gateway(job):
    command = [
        sys.executable,
        str(GATEWAY_SCRIPT),
        "--host",
        HOST,
        "--port",
        str(PORT),
        "--data-dir",
        str(DATA_DIR),
    ]
    env = os.environ.copy()
    env.setdefault("PYTHONUTF8", "1")
    env.setdefault("PYTHONIOENCODING", "utf-8")
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    with RUNTIME_LOG.open("ab", buffering=0) as runtime:
        log(f"starting MoonGate: python={sys.executable}")
        proc = subprocess.Popen(
            command,
            cwd=str(ROOT),
            stdin=subprocess.DEVNULL,
            stdout=runtime,
            stderr=subprocess.STDOUT,
            env=env,
            creationflags=CREATE_NO_WINDOW,
            close_fds=True,
        )
        log(f"MoonGate started: pid={proc.pid}")
        if job:
            assigned = kernel32.AssignProcessToJobObject(
                job, wintypes.HANDLE(int(proc._handle))
            )
            if not assigned:
                log(
                    "AssignProcessToJobObject failed: "
                    f"winerror={ctypes.get_last_error()}"
                )
        return proc.wait()


def main() -> int:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    ctypes.set_last_error(0)
    mutex = kernel32.CreateMutexW(None, False, MUTEX_NAME)
    if not mutex:
        log(f"CreateMutexW failed: winerror={ctypes.get_last_error()}")
        return 1
    if ctypes.get_last_error() == ERROR_ALREADY_EXISTS:
        log("supervisor already running; exiting this duplicate")
        kernel32.CloseHandle(mutex)
        return 0

    job = create_kill_on_close_job()
    log(f"windowless supervisor starting: pid={os.getpid()} exe={sys.executable}")
    last_state = None
    try:
        if "--wait-for-dsh" in sys.argv[1:]:
            log("waiting for DeepSeek Harness Desktop to start")
            while not dsh_running():
                time.sleep(2)
            log("DeepSeek Harness detected; starting MoonGate")
        elif not dsh_running():
            log("warning: DeepSeek Harness is not running yet")

        while True:
            if health_ok():
                if last_state != "healthy":
                    log("gateway health OK; supervisor is monitoring (no window)")
                    last_state = "healthy"
                time.sleep(5)
                continue

            last_state = "starting"
            try:
                exit_code = launch_gateway(job)
                log(f"MoonGate exited with code {exit_code}; restarting in 3 seconds")
            except Exception as exc:
                log(f"failed to launch MoonGate: {exc!r}; retrying in 3 seconds")
            time.sleep(3)
    finally:
        if job:
            kernel32.CloseHandle(job)
        kernel32.CloseHandle(mutex)


if __name__ == "__main__":
    raise SystemExit(main())
