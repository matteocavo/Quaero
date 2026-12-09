"""Operating-system process identity: is the process that owned a run still the same, running process? (#33)

A PID alone does not identify a process: the system reuses PIDs. A process is identified by its PID *and* its
start time. Only the standard library is used:

* Windows: ``OpenProcess`` + ``GetExitCodeProcess`` + ``GetProcessTimes`` through :mod:`ctypes`.
* Linux: ``/proc/<pid>/stat`` (state and start time) and the boot time in ``/proc/stat``.
* Other POSIX systems: ``os.kill(pid, 0)`` tells only whether the PID exists. The start time is unknown there,
  so a PID that exists can never be proven to be the owner, nor a different process.

Every answer that cannot be proven is ``unknown``: callers must never change a run on an ``unknown``.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal

#: Two start times this close are the same process. Windows reports the creation time to the microsecond.
#: Linux derives it from clock ticks plus the boot time in /proc/stat, an integer that the kernel recomputes from
#: the wall clock and that can move by about a second after clock adjustments: the margin absorbs that. A reused
#: PID belongs to a process started after the owner died, normally minutes or hours later.
START_TIME_TOLERANCE = timedelta(seconds=2)

ProcessState = Literal["running", "absent", "unknown"]
OwnerStatus = Literal["alive", "dead", "unknown"]


@dataclass(frozen=True)
class ProcessProbe:
    """What the system says about a PID right now."""

    state: ProcessState
    started_at: datetime | None = None


# ----------------------------------------------------------------------------------------------- Windows
if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    _PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
    _STILL_ACTIVE = 259
    _ERROR_INVALID_PARAMETER = 87  # OpenProcess on a PID that names no process
    _FILETIME_EPOCH = datetime(1601, 1, 1, tzinfo=timezone.utc)

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    _kernel32.OpenProcess.restype = wintypes.HANDLE
    _kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
    _kernel32.GetExitCodeProcess.restype = wintypes.BOOL
    _kernel32.GetProcessTimes.argtypes = [wintypes.HANDLE] + [ctypes.POINTER(wintypes.FILETIME)] * 4
    _kernel32.GetProcessTimes.restype = wintypes.BOOL
    _kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    _kernel32.CloseHandle.restype = wintypes.BOOL

    def _filetime_to_datetime(ft: wintypes.FILETIME) -> datetime:
        ticks = (ft.dwHighDateTime << 32) | ft.dwLowDateTime  # 100 ns units since 1601-01-01 UTC
        return _FILETIME_EPOCH + timedelta(microseconds=ticks // 10)

    def probe_process(pid: int) -> ProcessProbe:
        handle = _kernel32.OpenProcess(_PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            if ctypes.get_last_error() == _ERROR_INVALID_PARAMETER:
                return ProcessProbe("absent")
            return ProcessProbe("unknown")  # access denied or another refusal: nothing is proven
        try:
            code = wintypes.DWORD()
            if not _kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return ProcessProbe("unknown")
            if code.value != _STILL_ACTIVE:
                # The process has exited; only an open handle somewhere keeps its object around.
                return ProcessProbe("absent")
            creation, exited, kernel, user = (wintypes.FILETIME() for _ in range(4))
            if not _kernel32.GetProcessTimes(
                handle,
                ctypes.byref(creation),
                ctypes.byref(exited),
                ctypes.byref(kernel),
                ctypes.byref(user),
            ):
                return ProcessProbe("running")
            return ProcessProbe("running", _filetime_to_datetime(creation))
        finally:
            _kernel32.CloseHandle(handle)


# ------------------------------------------------------------------------------------------------- POSIX
else:

    def _pid_exists(pid: int) -> ProcessState:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return "absent"
        except PermissionError:
            return "running"  # it exists, owned by another user
        except OSError:
            return "unknown"
        return "running"

    def _linux_boot_time() -> float | None:
        try:
            with open("/proc/stat", encoding="ascii") as fh:
                for line in fh:
                    if line.startswith("btime "):
                        return float(line.split()[1])
        except OSError:
            return None
        return None

    def _linux_stat(pid: int) -> tuple[str, datetime | None] | None:
        """(state letter, start time) from /proc, or None when /proc cannot say."""
        try:
            with open(f"/proc/{pid}/stat", encoding="ascii", errors="replace") as fh:
                raw = fh.read()
        except FileNotFoundError:
            return ("X", None)  # no such process
        except OSError:
            return None
        # The command name (field 2) may contain spaces and parentheses: split after the last ')'.
        fields = raw[raw.rfind(")") + 2 :].split()
        if len(fields) < 20:
            return None
        state, start_ticks = fields[0], fields[19]  # fields 3 and 22 of proc(5)
        boot = _linux_boot_time()
        try:
            hz = os.sysconf("SC_CLK_TCK")
            started = (
                datetime.fromtimestamp(boot + int(start_ticks) / hz, tz=timezone.utc)
                if boot is not None and hz > 0
                else None
            )
        except (ValueError, OSError):
            started = None
        return (state, started)

    def probe_process(pid: int) -> ProcessProbe:
        if sys.platform.startswith("linux"):
            stat = _linux_stat(pid)
            if stat is not None:
                state, started = stat
                if state in ("X", "Z"):  # gone, or a zombie that can no longer run anything
                    return ProcessProbe("absent")
                return ProcessProbe("running", started)
        return ProcessProbe(_pid_exists(pid))


# ------------------------------------------------------------------------------------------------ public
def process_started_at(pid: int) -> datetime | None:
    """Start time of a running process (UTC), or None when it is not running or cannot be read."""
    probe = probe_process(pid)
    return probe.started_at if probe.state == "running" else None


def parse_started_at(value: object) -> datetime | None:
    """An ISO-8601 start time as recorded in a run, or None if missing or malformed."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def owner_status(pid: object, started_at: object) -> OwnerStatus:
    """Is the process recorded as (*pid*, *started_at*) still alive?

    * ``dead``: no process has that PID, or the process with that PID started at another time (PID reused);
    * ``alive``: a running process has that PID and that start time;
    * ``unknown``: anything that cannot be proven (missing or malformed metadata, access refused, start time
      unreadable on this system).
    """
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return "unknown"
    recorded = parse_started_at(started_at)
    if recorded is None:
        return "unknown"
    probe = probe_process(pid)
    if probe.state == "absent":
        return "dead"
    if probe.state != "running" or probe.started_at is None:
        return "unknown"
    if abs(probe.started_at - recorded) <= START_TIME_TOLERANCE:
        return "alive"
    return "dead"
