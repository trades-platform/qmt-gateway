"""Shared fixtures-free helpers for northbound transport component tests."""

from __future__ import annotations

import asyncio
import socket
import struct
import time
from collections.abc import Callable
from typing import Any

from qmt_gateway.transport.spi import PeerSession, Prio

_LEN = struct.Struct(">I")


async def assert_closed_by_server(s: socket.socket, timeout: float = 2.0) -> None:
    """Assert the peer closed ``s`` without sending any byte, awaiting EOF/reset on the running loop.

    Transports close their underlying socket in a later loop turn (``_call_connection_lost``), which a
    blocking ``s.recv(...)`` on the event-loop thread would never allow to run.
    """
    s.setblocking(False)
    try:
        data = await asyncio.wait_for(asyncio.get_running_loop().sock_recv(s, 1), timeout)
    except (ConnectionResetError, ConnectionAbortedError):
        return
    assert data == b"", f"expected server close with 0 bytes, got {data!r}"


async def wait_until(pred: Callable[[], Any], timeout: float = 5.0, interval: float = 0.005) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def lp(payload: bytes) -> bytes:
    """uint32_be length-prefixed frame."""
    return _LEN.pack(len(payload)) + payload


def port_of(bound: str) -> int:
    return int(bound.rsplit(":", 1)[1].split("/", 1)[0])


class RecordingServerHandler:
    """Records on_connect/on_frame/on_disconnect; optional echo and per-frame hook."""

    def __init__(self, *, echo: bool = False, authenticate: bool = False) -> None:
        self.echo = echo
        self.authenticate = authenticate
        self.connected: list[PeerSession] = []
        self.frames: list[tuple[PeerSession, bytes]] = []
        self.disconnected: list[tuple[PeerSession, str]] = []
        self.on_frame_hook: Callable[[PeerSession, bytes], None] | None = None
        self.on_connect_hook: Callable[[PeerSession], None] | None = None

    def on_connect(self, s: PeerSession) -> None:
        self.connected.append(s)
        if self.authenticate:
            s.mark_authenticated()
        if self.on_connect_hook is not None:
            self.on_connect_hook(s)

    def on_frame(self, s: PeerSession, frame: bytes) -> None:
        self.frames.append((s, frame))
        if self.on_frame_hook is not None:
            self.on_frame_hook(s, frame)
        if self.echo:
            s.send(frame, prio=Prio.HI)

    def on_disconnect(self, s: PeerSession, reason: str) -> None:
        self.disconnected.append((s, reason))

    def frames_of(self, s: PeerSession) -> list[bytes]:
        return [f for sess, f in self.frames if sess is s]


class RecordingClientHandler:
    def __init__(self) -> None:
        self.frames: list[bytes] = []
        self.disconnected: list[str] = []
        self.on_frame_hook: Callable[[bytes], None] | None = None

    def on_frame(self, frame: bytes) -> None:
        self.frames.append(frame)
        if self.on_frame_hook is not None:
            self.on_frame_hook(frame)

    def on_disconnect(self, reason: str) -> None:
        self.disconnected.append(reason)


class LoopTurns:
    """Counts event-loop turns (one ``sleep(0)`` hop per turn) to observe per-turn work budgets."""

    def __init__(self) -> None:
        self.turn = 0
        self._task: asyncio.Task[None] | None = None

    async def _run(self) -> None:
        while True:
            self.turn += 1
            await asyncio.sleep(0)

    def __enter__(self) -> LoopTurns:
        self._task = asyncio.get_running_loop().create_task(self._run())
        return self

    def __exit__(self, *exc: object) -> None:
        if self._task is not None:
            self._task.cancel()
