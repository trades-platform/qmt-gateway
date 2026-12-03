"""Windows IOCP named pipe backend (``_overlapped`` + private ctypes bindings) for the npipe:// reactor (§3.10).

Everything Win32 lives inside ``if sys.platform == "win32":`` so the module imports on Linux (T-STA-06/T-STA-11)
and the Windows branch is type-checked by ``mypy --platform win32 src``. ctypes uses private
``WinDLL(..., use_last_error=True)`` instances with explicit prototypes (no shared ``windll`` state, no 64-bit HANDLE
truncation, no clobbered GetLastError).
"""

from __future__ import annotations

import sys

from qmt_gateway.transport.npipe_backend import (
    ERROR_NOT_FOUND,
    PIPE_UNLIMITED_INSTANCES,
    WAKE_COOKIE,
    PipeError,
)

GENERIC_READ = 0x80000000
FILE_WRITE_DATA = 0x0002
OPEN_EXISTING = 3
FILE_FLAG_OVERLAPPED = 0x40000000
FILE_FLAG_FIRST_PIPE_INSTANCE = 0x00080000
SECURITY_SQOS_PRESENT = 0x00100000
SECURITY_IDENTIFICATION = 0x00010000
PIPE_ACCESS_DUPLEX = 0x00000003
PIPE_TYPE_BYTE = 0x00000000
PIPE_READMODE_BYTE = 0x00000000
PIPE_WAIT = 0x00000000
PIPE_REJECT_REMOTE_CLIENTS = 0x00000008
PIPE_DEFAULT_TIMEOUT_MS = 50
SDDL_REVISION_1 = 1
TOKEN_QUERY = 0x0008
TOKEN_USER_CLASS = 1
ERROR_INSUFFICIENT_BUFFER = 122
WAKE_KEY = 0  # completion key 0: a stray packet can never be mistaken for a handle to close


def build_default_sddl(user_sid: str) -> str:
    """Deny network logons; allow SYSTEM, Administrators and the gateway run-as user; Medium integrity label.

    The ME label keeps the result independent of whether the gateway runs elevated (owner would be BA then, so the
    run-as user SID is used instead of OW). FILE_CREATE_PIPE_INSTANCE equals FILE_APPEND_DATA and is part of
    GENERIC_WRITE: grant third parties 0x12008b (FILE_GENERIC_READ|FILE_WRITE_DATA) via agent_listen.npipe.sddl.
    """
    return f"D:P(D;;GA;;;NU)(A;;GA;;;SY)(A;;GA;;;BA)(A;;GA;;;{user_sid})S:(ML;;NW;;;ME)"


if sys.platform == "win32":
    import _overlapped
    import _winapi
    import ctypes
    from ctypes import wintypes

    INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value

    class _SECURITY_ATTRIBUTES(ctypes.Structure):
        _fields_ = [
            ("nLength", wintypes.DWORD),
            ("lpSecurityDescriptor", ctypes.c_void_p),
            ("bInheritHandle", wintypes.BOOL),
        ]

    class _Win32Api:
        """Private prototypes; never touch the process-global ctypes.windll function objects."""

        def __init__(self) -> None:
            k32 = ctypes.WinDLL("kernel32", use_last_error=True)
            adv = ctypes.WinDLL("advapi32", use_last_error=True)
            HANDLE = wintypes.HANDLE
            DWORD = wintypes.DWORD
            BOOL = wintypes.BOOL

            self.CreateNamedPipeW = k32.CreateNamedPipeW
            self.CreateNamedPipeW.argtypes = [
                wintypes.LPCWSTR,
                DWORD,
                DWORD,
                DWORD,
                DWORD,
                DWORD,
                DWORD,
                ctypes.POINTER(_SECURITY_ATTRIBUTES),
            ]
            self.CreateNamedPipeW.restype = HANDLE

            self.GetNamedPipeClientProcessId = k32.GetNamedPipeClientProcessId
            self.GetNamedPipeClientProcessId.argtypes = [HANDLE, ctypes.POINTER(wintypes.ULONG)]
            self.GetNamedPipeClientProcessId.restype = BOOL

            self.DisconnectNamedPipe = k32.DisconnectNamedPipe
            self.DisconnectNamedPipe.argtypes = [HANDLE]
            self.DisconnectNamedPipe.restype = BOOL

            self.CancelIoEx = k32.CancelIoEx
            self.CancelIoEx.argtypes = [HANDLE, ctypes.c_void_p]
            self.CancelIoEx.restype = BOOL

            self.CloseHandle = k32.CloseHandle
            self.CloseHandle.argtypes = [HANDLE]
            self.CloseHandle.restype = BOOL

            self.LocalFree = k32.LocalFree
            self.LocalFree.argtypes = [ctypes.c_void_p]
            self.LocalFree.restype = ctypes.c_void_p

            self.GetCurrentProcess = k32.GetCurrentProcess
            self.GetCurrentProcess.argtypes = []
            self.GetCurrentProcess.restype = HANDLE

            self.ConvertStringSecurityDescriptorToSecurityDescriptorW = (
                adv.ConvertStringSecurityDescriptorToSecurityDescriptorW
            )
            self.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [
                wintypes.LPCWSTR,
                DWORD,
                ctypes.POINTER(ctypes.c_void_p),
                ctypes.POINTER(wintypes.ULONG),
            ]
            self.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = BOOL

            self.OpenProcessToken = adv.OpenProcessToken
            self.OpenProcessToken.argtypes = [HANDLE, DWORD, ctypes.POINTER(HANDLE)]
            self.OpenProcessToken.restype = BOOL

            self.GetTokenInformation = adv.GetTokenInformation
            self.GetTokenInformation.argtypes = [HANDLE, ctypes.c_int, ctypes.c_void_p, DWORD, ctypes.POINTER(DWORD)]
            self.GetTokenInformation.restype = BOOL

            self.ConvertSidToStringSidW = adv.ConvertSidToStringSidW
            self.ConvertSidToStringSidW.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p)]
            self.ConvertSidToStringSidW.restype = BOOL

    _API: _Win32Api | None = None

    def _api() -> _Win32Api:
        global _API
        if _API is None:
            _API = _Win32Api()
        return _API

    def _last_error() -> int:
        return int(ctypes.get_last_error())

    def _os_winerror(exc: OSError) -> int:
        err = getattr(exc, "winerror", None)
        return int(err) if isinstance(err, int) else -1

    def current_user_sid() -> str:
        """String SID of the process token user (OpenProcessToken/GetTokenInformation(TokenUser))."""
        api = _api()
        token = wintypes.HANDLE()
        if not api.OpenProcessToken(api.GetCurrentProcess(), TOKEN_QUERY, ctypes.byref(token)):
            raise PipeError(_last_error(), "OpenProcessToken failed")
        try:
            size = wintypes.DWORD(0)
            api.GetTokenInformation(token, TOKEN_USER_CLASS, None, 0, ctypes.byref(size))
            if size.value <= 0:
                raise PipeError(_last_error(), "GetTokenInformation size query failed")
            buf = ctypes.create_string_buffer(size.value)
            if not api.GetTokenInformation(token, TOKEN_USER_CLASS, buf, size, ctypes.byref(size)):
                raise PipeError(_last_error(), "GetTokenInformation failed")
            # TOKEN_USER { SID_AND_ATTRIBUTES User { PSID Sid; DWORD Attributes; } }: Sid is the first pointer.
            psid = ctypes.cast(buf, ctypes.POINTER(ctypes.c_void_p))[0]
            out = ctypes.c_void_p()
            if not api.ConvertSidToStringSidW(psid, ctypes.byref(out)):
                raise PipeError(_last_error(), "ConvertSidToStringSidW failed")
            try:
                return str(ctypes.wstring_at(int(out.value or 0)))
            finally:
                api.LocalFree(out)
        finally:
            api.CloseHandle(token)

    class _WinIoOp:
        __slots__ = ("_ov",)

        def __init__(self, ov: _overlapped.Overlapped) -> None:
            self._ov = ov

        @property
        def address(self) -> int:
            return int(self._ov.address)

        def result(self) -> tuple[int, bytes | int]:
            ov = self._ov
            try:
                value = ov.getresult()
            except OSError as exc:
                return _os_winerror(exc), 0
            err = int(ov.error)
            if isinstance(value, bytes):
                # 109 on a read is folded into getresult() (returns the partial/empty buffer): keep it as EOF.
                return err, value
            return err, int(value)

    class WinIocpBackend:
        """PipeServerBackend over one IO completion port; all calls on the reactor thread except post_wake."""

        def __init__(self) -> None:
            self._port: int | None = None
            self._sd: ctypes.c_void_p | None = None
            self._sa: _SECURITY_ATTRIBUTES | None = None
            self._sddl_text: str | None = None
            self._auto_sddl: str | None = None

        def open_port(self) -> None:
            self._port = int(_overlapped.CreateIoCompletionPort(_overlapped.INVALID_HANDLE_VALUE, 0, 0, 1))

        def _security_attributes(self, sddl: str) -> _SECURITY_ATTRIBUTES:
            if not sddl and self._auto_sddl is None:
                self._auto_sddl = build_default_sddl(current_user_sid())
            text = sddl or self._auto_sddl or ""
            if self._sa is not None and self._sddl_text == text:
                return self._sa
            api = _api()
            psd = ctypes.c_void_p()
            if not api.ConvertStringSecurityDescriptorToSecurityDescriptorW(
                text, SDDL_REVISION_1, ctypes.byref(psd), None
            ):
                raise PipeError(_last_error(), f"invalid npipe SDDL: {text!r}")
            self._free_sd()
            self._sd = psd
            sa = _SECURITY_ATTRIBUTES()
            sa.nLength = ctypes.sizeof(_SECURITY_ATTRIBUTES)
            sa.lpSecurityDescriptor = psd.value
            sa.bInheritHandle = False
            self._sa = sa
            self._sddl_text = text
            return sa

        def _free_sd(self) -> None:
            if self._sd is not None and self._sd.value:
                _api().LocalFree(self._sd)
            self._sd = None
            self._sa = None
            self._sddl_text = None

        def create_instance(self, name: str, *, first: bool, buffer_bytes: int, sddl: str) -> int:
            api = _api()
            sa = self._security_attributes(sddl)
            open_mode = PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED
            if first:
                open_mode |= FILE_FLAG_FIRST_PIPE_INSTANCE
            pipe_mode = PIPE_TYPE_BYTE | PIPE_READMODE_BYTE | PIPE_WAIT | PIPE_REJECT_REMOTE_CLIENTS
            h = api.CreateNamedPipeW(
                "\\\\.\\pipe\\" + name,
                open_mode,
                pipe_mode,
                PIPE_UNLIMITED_INSTANCES,
                buffer_bytes,
                buffer_bytes,
                PIPE_DEFAULT_TIMEOUT_MS,
                ctypes.byref(sa),
            )
            if h is None or h == INVALID_HANDLE_VALUE:
                raise PipeError(_last_error(), f"CreateNamedPipeW failed for {name!r}")
            return int(h)

        def associate(self, h: int) -> None:
            if self._port is None:
                raise PipeError(6, "completion port not open")
            try:
                _overlapped.CreateIoCompletionPort(h, self._port, 0, 0)
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc

        def start_connect(self, h: int) -> _WinIoOp | None:
            ov = _overlapped.Overlapped(0)
            try:
                connected = ov.ConnectNamedPipe(h)
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc
            if connected:
                return None
            return _WinIoOp(ov)

        def start_read(self, h: int, size: int) -> _WinIoOp:
            ov = _overlapped.Overlapped(0)
            try:
                ov.ReadFile(h, size)
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc
            return _WinIoOp(ov)

        def start_write(self, h: int, data: memoryview) -> _WinIoOp:
            ov = _overlapped.Overlapped(0)
            try:
                ov.WriteFile(h, data)
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc
            return _WinIoOp(ov)

        def cancel_op(self, h: int, op: object) -> None:
            if not isinstance(op, _WinIoOp):
                return
            try:
                op._ov.cancel()
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc

        def cancel_all(self, h: int) -> None:
            if not _api().CancelIoEx(h, None):
                err = _last_error()
                if err != ERROR_NOT_FOUND:
                    raise PipeError(err, "CancelIoEx failed")

        def disconnect(self, h: int) -> None:
            if not _api().DisconnectNamedPipe(h):
                raise PipeError(_last_error(), "DisconnectNamedPipe failed")

        def close_handle(self, h: int) -> None:
            try:
                _winapi.CloseHandle(h)
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc

        def client_pid(self, h: int) -> int | None:
            pid = wintypes.ULONG(0)
            if not _api().GetNamedPipeClientProcessId(h, ctypes.byref(pid)):
                return None
            return int(pid.value)

        def open_client(self, path: str) -> int:
            try:
                return int(
                    _winapi.CreateFile(
                        path,
                        GENERIC_READ | FILE_WRITE_DATA,
                        0,
                        _winapi.NULL,
                        OPEN_EXISTING,
                        FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
                        _winapi.NULL,
                    )
                )
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc

        def wait(self, timeout_ms: int) -> int | None:
            if self._port is None:
                raise PipeError(6, "completion port not open")
            try:
                status = _overlapped.GetQueuedCompletionStatus(self._port, max(0, int(timeout_ms)))
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc
            if status is None:
                return None
            _err, _transferred, _key, address = status
            return int(address)

        def post_wake(self) -> None:
            if self._port is None:
                raise PipeError(6, "completion port not open")
            try:
                _overlapped.PostQueuedCompletionStatus(self._port, 0, WAKE_KEY, WAKE_COOKIE)
            except OSError as exc:
                raise PipeError(_os_winerror(exc), str(exc)) from exc

        def close_port(self) -> None:
            port = self._port
            self._port = None
            self._free_sd()
            if port is not None:
                try:
                    _winapi.CloseHandle(port)
                except OSError as exc:
                    raise PipeError(_os_winerror(exc), str(exc)) from exc
