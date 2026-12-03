"""Platform-neutral Windows named pipe backend protocol for the npipe:// server reactor (§3.10).

The reactor (transport/npipe.py) only talks to a ``PipeServerBackend``: the Windows IOCP implementation lives in
transport/npipe_win.py, tests inject tests/agent/fake_npfs.FakeServerBackend. Every backend method is called from
the single reactor thread, except ``post_wake`` (any thread) and the pre-start ``open_port``/``create_instance``.
"""

from __future__ import annotations

import sys
from typing import Protocol

from qmt_gateway.errors import ConfigError

ERROR_FILE_NOT_FOUND = 2
ERROR_ACCESS_DENIED = 5
ERROR_NETNAME_DELETED = 64
ERROR_BROKEN_PIPE = 109
ERROR_SEM_TIMEOUT = 121
ERROR_PIPE_BUSY = 231
ERROR_NO_DATA = 232
ERROR_PIPE_NOT_CONNECTED = 233
ERROR_MORE_DATA = 234
ERROR_PIPE_CONNECTED = 535
ERROR_OPERATION_ABORTED = 995
ERROR_NOT_FOUND = 1168
ERROR_NO_SYSTEM_RESOURCES = 1450
ERROR_NOT_ENOUGH_QUOTA = 1816
EOF_ERRORS = frozenset((ERROR_BROKEN_PIPE, ERROR_NO_DATA, ERROR_PIPE_NOT_CONNECTED, ERROR_NETNAME_DELETED))

PIPE_UNLIMITED_INSTANCES = 255
# Completion "address" of the reactor wake packet; must be non-zero (_overlapped's GQCS raises on a NULL overlapped).
WAKE_COOKIE = 1
IO_CHUNK = 64 << 10


class PipeError(Exception):
    """Win32 pipe failure with ``winerror`` (Linux OSError has no such attribute)."""

    def __init__(self, winerror: int, msg: str = "") -> None:
        super().__init__(winerror, msg or f"winerror {winerror}")
        self.winerror = winerror


class IoOp(Protocol):
    """One issued overlapped operation; stays referenced until its completion packet is dequeued (R1)."""

    @property
    def address(self) -> int: ...

    def result(self) -> tuple[int, bytes | int]:
        """(winerror, data for reads | bytes transferred otherwise); never raises."""
        ...


class PipeServerBackend(Protocol):
    def open_port(self) -> None: ...

    def create_instance(self, name: str, *, first: bool, buffer_bytes: int, sddl: str) -> int:
        """CreateNamedPipeW (byte mode, overlapped, reject remote); raises PipeError (5 = squatted name)."""
        ...

    def associate(self, h: int) -> None: ...

    def start_connect(self, h: int) -> IoOp | None:
        """None = ERROR_PIPE_CONNECTED (client already attached, no completion packet); raises PipeError."""
        ...

    def start_read(self, h: int, size: int) -> IoOp:
        """Raises PipeError when the read fails at issue (e.g. 109): no completion packet then (R2)."""
        ...

    def start_write(self, h: int, data: memoryview) -> IoOp: ...

    def cancel_op(self, h: int, op: IoOp) -> None: ...

    def cancel_all(self, h: int) -> None: ...

    def disconnect(self, h: int) -> None: ...

    def close_handle(self, h: int) -> None: ...

    def client_pid(self, h: int) -> int | None: ...

    def open_client(self, path: str) -> int:
        """Overlapped client CreateFile (GENERIC_READ|FILE_WRITE_DATA, SQOS identification); raises PipeError."""
        ...

    def wait(self, timeout_ms: int) -> int | None:
        """Dequeue one completion: an op address, WAKE_COOKIE, or None on timeout."""
        ...

    def post_wake(self) -> None: ...

    def close_port(self) -> None: ...


def default_backend() -> PipeServerBackend:
    """The Windows IOCP backend; npipe:// listeners are Windows-only in production."""
    if sys.platform == "win32":
        from qmt_gateway.transport.npipe_win import WinIocpBackend

        return WinIocpBackend()
    raise ConfigError("npipe:// endpoints require Windows")
