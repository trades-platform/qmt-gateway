"""Windows Job Object wrapper (``JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE``, R§2.2, B8).

Pure stdlib ``ctypes``; all ``ctypes.windll`` / ``wintypes`` access is guarded strictly under
``if sys.platform == "win32":`` so BOTH ``mypy src`` (Linux) and ``mypy --platform win32 src`` pass.

Each managed child run receives its own non-inheritable Job Object handle (``CreateJobObjectW(NULL, NULL)``).
Combined with ``Popen(..., close_fds=True)``, the child process never inherits the Job handle, guaranteeing
that closing the Job handle (or Gateway exit/crash) terminates the entire child process tree.
"""

from __future__ import annotations

import logging
import sys

log = logging.getLogger("qmt_gateway.core.winjob")


class WinJobError(OSError):
    """Raised when creating, configuring, or assigning a Windows Job Object fails."""


if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
    _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
    _PROCESS_SET_QUOTA = 0x0100
    _PROCESS_TERMINATE = 0x0001

    class _IO_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("ReadOperationCount", ctypes.c_uint64),
            ("WriteOperationCount", ctypes.c_uint64),
            ("OtherOperationCount", ctypes.c_uint64),
            ("ReadTransferCount", ctypes.c_uint64),
            ("WriteTransferCount", ctypes.c_uint64),
            ("OtherTransferCount", ctypes.c_uint64),
        ]

    class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("PerProcessUserTimeLimit", ctypes.c_int64),
            ("PerJobUserTimeLimit", ctypes.c_int64),
            ("LimitFlags", wintypes.DWORD),
            ("MinimumWorkingSetSize", ctypes.c_size_t),
            ("MaximumWorkingSetSize", ctypes.c_size_t),
            ("ActiveProcessLimit", wintypes.DWORD),
            ("Affinity", ctypes.c_size_t),
            ("PriorityClass", wintypes.DWORD),
            ("SchedulingClass", wintypes.DWORD),
        ]

    class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = [
            ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
            ("IoInfo", _IO_COUNTERS),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        ]

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

    _kernel32.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    _kernel32.CreateJobObjectW.restype = wintypes.HANDLE

    _kernel32.SetInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
    ]
    _kernel32.SetInformationJobObject.restype = wintypes.BOOL

    _kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    _kernel32.OpenProcess.restype = wintypes.HANDLE

    _kernel32.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    _kernel32.AssignProcessToJobObject.restype = wintypes.BOOL

    _kernel32.TerminateJobObject.argtypes = [wintypes.HANDLE, wintypes.UINT]
    _kernel32.TerminateJobObject.restype = wintypes.BOOL

    _kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    _kernel32.CloseHandle.restype = wintypes.BOOL

    _ES_CONTINUOUS = 0x80000000
    _ES_SYSTEM_REQUIRED = 0x00000001
    _kernel32.SetThreadExecutionState.argtypes = [wintypes.DWORD]
    _kernel32.SetThreadExecutionState.restype = wintypes.DWORD


def set_windows_anti_sleep(enable: bool) -> bool:
    """Prevent Windows idle sleep while Gateway is running via ``SetThreadExecutionState`` (§5.4, B11a)."""
    if sys.platform == "win32":
        flags = (_ES_CONTINUOUS | _ES_SYSTEM_REQUIRED) if enable else _ES_CONTINUOUS
        res = _kernel32.SetThreadExecutionState(flags)
        return bool(res)
    return False


class WindowsProcessJob:
    """Per-run Windows Job Object configured with ``JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE``.

    On non-Windows platforms this is a lightweight no-op wrapper (``active == False``).
    """

    def __init__(self) -> None:
        self._handle: int | None = None

    @property
    def active(self) -> bool:
        return self._handle is not None

    def create_and_assign(self, pid: int) -> bool:
        """Create a non-inheritable Job Object with KILL_ON_JOB_CLOSE and assign ``pid`` to it.

        Returns ``True`` when assigned on Windows, ``False`` on non-Windows. Raises ``WinJobError`` on Win32 failure.
        """
        if sys.platform == "win32":
            h_job = _kernel32.CreateJobObjectW(None, None)
            if not h_job:
                err = ctypes.get_last_error()
                raise WinJobError(err, f"CreateJobObjectW failed (winerror={err})")

            try:
                info = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
                info.BasicLimitInformation.LimitFlags = _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
                ok = _kernel32.SetInformationJobObject(
                    h_job,
                    _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
                    ctypes.byref(info),
                    ctypes.sizeof(info),
                )
                if not ok:
                    err = ctypes.get_last_error()
                    raise WinJobError(err, f"SetInformationJobObject failed (winerror={err})")

                h_proc = _kernel32.OpenProcess(_PROCESS_SET_QUOTA | _PROCESS_TERMINATE, False, pid)
                if not h_proc:
                    err = ctypes.get_last_error()
                    raise WinJobError(err, f"OpenProcess(pid={pid}) failed (winerror={err})")
                try:
                    ok_assign = _kernel32.AssignProcessToJobObject(h_job, h_proc)
                    if not ok_assign:
                        err = ctypes.get_last_error()
                        raise WinJobError(err, f"AssignProcessToJobObject(pid={pid}) failed (winerror={err})")
                finally:
                    _kernel32.CloseHandle(h_proc)
            except BaseException:
                _kernel32.CloseHandle(h_job)
                raise

            self._handle = int(h_job)
            return True
        return False

    def terminate(self, exit_code: int = 1) -> None:
        """Terminate all processes in the Job Object (Windows only; idempotent)."""
        if sys.platform == "win32" and self._handle is not None:
            _kernel32.TerminateJobObject(self._handle, exit_code)

    def close(self) -> None:
        """Close the Job handle cleanly (idempotent)."""
        if sys.platform == "win32" and self._handle is not None:
            h = self._handle
            self._handle = None
            _kernel32.CloseHandle(h)
        else:
            self._handle = None


__all__ = ["WinJobError", "WindowsProcessJob", "set_windows_anti_sleep"]
