"""Operating-system process identity: is the process that owned a run still the same, running process? (#33)

A PID alone does not identify a process: the system reuses PIDs. Each platform is compared on the identity it can
read reliably, never on a value recomputed from the wall clock:

* **Windows**: the creation time returned by ``GetProcessTimes``. The kernel stores it once, when the process is
  created; later clock changes do not alter the stored value, so the same process always reads the same value.
  A different value on the same PID is another process (PID reused).
* **Linux**: the boot ID (``/proc/sys/kernel/random/boot_id``, random per boot) and the start time in clock
  ticks since boot (field 22 of ``/proc/<pid>/stat``, monotonic, unaffected by clock changes). Another boot ID
  means the owner belonged to an earlier boot and cannot be alive; the same boot with other start ticks is a
  reused PID. The ISO start time derived from ``btime`` is recorded for information only: ``btime`` is
  recomputed from the wall clock and moves when the clock is adjusted, so it is never compared.
* **Other POSIX systems**: only whether the PID exists (``os.kill(pid, 0)``). A PID that exists can never be
  proven to be the owner or another process: ``unknown``.

A PID with no process is ``dead`` on every platform. Every answer that cannot be proven is ``unknown``: callers
must never change a run on an ``unknown``.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Literal

#: Windows only: the recorded creation time is the kernel value rounded to the microsecond (ISO-8601). A
#: reused PID belongs to a process created after the owner died, normally minutes or hours later.
WINDOWS_START_TOLERANCE = timedelta(milliseconds=1)

ProcessState = Literal["running", "absent", "unknown"]
OwnerStatus = Literal["alive", "dead", "unknown"]


@dataclass(frozen=True)
class ProcessProbe:
    """What the system says about a PID right now.

    ``started_at`` is informational (wall clock). Identity is ``exact_started_at`` (Windows) or
    ``boot_id`` + ``start_ticks`` (Linux).
    """

    state: ProcessState
    started_at: datetime | None = None
    exact_started_at: datetime | None = None
    boot_id: str | None = None
    start_ticks: int | None = None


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
            created = _filetime_to_datetime(creation)
            return ProcessProbe("running", started_at=created, exact_started_at=created)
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

    def _linux_boot_id() -> str | None:
        try:
            with open("/proc/sys/kernel/random/boot_id", encoding="ascii") as fh:
                value = fh.read().strip()
        except OSError:
            return None
        return value or None

    def _linux_boot_time() -> float | None:
        """``btime`` from /proc/stat: wall-clock based, informational only."""
        try:
            with open("/proc/stat", encoding="ascii") as fh:
                for line in fh:
                    if line.startswith("btime "):
                        return float(line.split()[1])
        except OSError:
            return None
        return None

    def _linux_probe(pid: int) -> ProcessProbe | None:
        """The probe from /proc, or None when /proc cannot say."""
        try:
            with open(f"/proc/{pid}/stat", encoding="ascii", errors="replace") as fh:
                raw = fh.read()
        except FileNotFoundError:
            return ProcessProbe("absent")
        except OSError:
            return None
        # The command name (field 2) may contain spaces and parentheses: split after the last ')'.
        fields = raw[raw.rfind(")") + 2 :].split()
        if len(fields) < 20:
            return None
        state = fields[0]  # field 3 of proc(5)
        if state in ("X", "Z"):  # gone, or a zombie that can no longer run anything
            return ProcessProbe("absent")
        try:
            start_ticks = int(fields[19])  # field 22: start time in clock ticks since boot
        except ValueError:
            return ProcessProbe("running")
        started_at = None
        boot = _linux_boot_time()
        try:
            hz = os.sysconf("SC_CLK_TCK")
            if boot is not None and hz > 0:
                started_at = datetime.fromtimestamp(boot + start_ticks / hz, tz=timezone.utc)
        except (ValueError, OSError):
            started_at = None
        return ProcessProbe(
            "running",
            started_at=started_at,
            boot_id=_linux_boot_id(),
            start_ticks=start_ticks,
        )

    def probe_process(pid: int) -> ProcessProbe:
        if sys.platform.startswith("linux"):
            probe = _linux_probe(pid)
            if probe is not None:
                return probe
        return ProcessProbe(_pid_exists(pid))


# ------------------------------------------------------------------------------------------------ public
def process_identity(pid: int) -> ProcessProbe | None:
    """The identity of a running process, or None when it is not running or cannot be read."""
    probe = probe_process(pid)
    return probe if probe.state == "running" else None


def process_started_at(pid: int) -> datetime | None:
    """Start time of a running process (UTC, informational), or None."""
    probe = process_identity(pid)
    return probe.started_at if probe else None


def parse_started_at(value: object) -> datetime | None:
    """An ISO-8601 start time as recorded in a run, or None if missing or malformed."""
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def owner_status(
    pid: object,
    started_at: object,
    *,
    boot_id: object = None,
    start_ticks: object = None,
) -> OwnerStatus:
    """Is the process recorded as the owner of a run still alive?

    * ``dead``: no process has that PID; or, with a reliable identity, the process with that PID is another one
      (Windows: another creation time; Linux: another boot, or the same boot with other start ticks);
    * ``alive``: the process with that PID has the recorded identity;
    * ``unknown``: anything that cannot be proven (missing or malformed metadata, access refused, identity
      unreadable, or a platform without a reliable identity).
    """
    if not _is_int(pid) or pid <= 0:
        return "unknown"
    recorded = parse_started_at(started_at)
    if recorded is None:
        return "unknown"  # malformed owner record: not trusted even for an absent PID
    probe = probe_process(pid)
    if probe.state == "absent":
        return "dead"
    if probe.state != "running":
        return "unknown"

    if probe.start_ticks is not None:  # Linux: boot ID + monotonic start ticks
        if probe.boot_id is None or not isinstance(boot_id, str) or not _is_int(start_ticks):
            return "unknown"
        if boot_id != probe.boot_id:
            return "dead"  # the owner ran in an earlier boot: every process of that boot is gone
        return "alive" if start_ticks == probe.start_ticks else "dead"

    if probe.exact_started_at is not None:  # Windows: kernel creation time
        if abs(probe.exact_started_at - recorded) <= WINDOWS_START_TOLERANCE:
            return "alive"
        return "dead"

    return "unknown"
