"""The pipes and threads around one background worker process, and how such a process is started.

Reports to :class:`ProcEvents` on the event loop. What a message means and what follows an exit is decided in
``worker_manager``, which only knows the :class:`Launcher` and :class:`WorkerLink` interfaces.
"""

from __future__ import annotations

import _thread
import asyncio
import contextlib
import logging
import os
import queue
import subprocess
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Protocol

from qmt_gateway.core.childproc import (
    kill_process_tree,
    open_exclusive_stderr,
    reap_process_group,
    spawn_process,
)
from qmt_gateway.core.winjob import WindowsProcessJob

log = logging.getLogger("qmt_gateway.core.worker_pipe")

MAX_DOWN_BYTES = 256 * 1024
MAX_UP_BYTES = 64 * 1024
MAX_DOWN_QUEUE = 64
_MAX_UP_QUEUE = 256
_READ_BYTES = 8 * 1024
_LINES_PER_TURN = 100
_READER_DRAIN_S = 2.0


class LineFramer:
    """Split a byte stream into lines without ever buffering more than ``limit`` bytes.

    A longer line is dropped whole, including the rest that arrives later, so its tail is never taken for a message.
    """

    def __init__(self, limit: int) -> None:
        self._limit = limit
        self._buf = bytearray()
        self._skipping = False
        self.dropped = 0

    def feed(self, data: bytes) -> list[bytes]:
        out: list[bytes] = []
        *complete, rest = data.split(b"\n")
        for part in complete:
            if self._skipping or len(self._buf) + len(part) > self._limit:
                self.dropped += 1
            else:
                out.append(bytes(self._buf) + part)
            self._buf.clear()
            self._skipping = False
        if not self._skipping:
            if len(self._buf) + len(rest) > self._limit:
                self._skipping = True
                self._buf.clear()
            else:
                self._buf += rest
        return out


@dataclass(frozen=True, slots=True)
class LaunchSpec:
    worker_id: str
    argv: list[str]
    env: dict[str, str]
    log_root: Path


@dataclass(frozen=True, slots=True)
class ProcEvents:
    """Called on the event loop: ``spawned`` or ``failed`` first, then ``line`` and finally ``exited``."""

    spawned: Callable[[WorkerLink], None]
    failed: Callable[[str], None]
    line: Callable[[bytes], None]
    exited: Callable[[int], None]


class WorkerLink(Protocol):
    """A running process as the manager sees it. No method blocks."""

    @property
    def pid(self) -> int: ...
    @property
    def dropped(self) -> int: ...
    def send(self, line: bytes) -> bool:
        """Queue a message; False if the service stopped reading and the queue is full."""
        ...

    def kill(self) -> None:
        """End the process and all its descendants."""
        ...

    def abandon(self) -> None:
        """Report nothing any more."""
        ...

    def stderr_bytes(self) -> int: ...


class Launcher(Protocol):
    def launch(self, spec: LaunchSpec, events: ProcEvents) -> None: ...
    def close(self) -> None: ...


class PipeProcess:
    """Owns the threads around one process: read, write and wait.

    They are plain ``_thread`` threads because the interpreter waits for ``ThreadPoolExecutor`` threads at exit, and
    a grandchild that escaped may hold the pipe open forever.
    """

    def __init__(
        self,
        proc: subprocess.Popen[bytes],
        job: WindowsProcessJob,
        stderr_path: Path,
        *,
        loop: asyncio.AbstractEventLoop,
        events: ProcEvents,
        executor: ThreadPoolExecutor,
    ) -> None:
        self._proc = proc
        self._job = job
        self._stderr_path = stderr_path
        self._loop = loop
        self._events = events
        self._executor = executor
        self._framer = LineFramer(MAX_UP_BYTES)
        self._down: queue.Queue[bytes | None] = queue.Queue(MAX_DOWN_QUEUE)
        self._up: queue.Queue[bytes | int] = queue.Queue(_MAX_UP_QUEUE)
        self._closed = False
        self._reading = _thread.allocate_lock()
        self._reading.acquire()

    def start_threads(self) -> None:
        for target in (self._read, self._write, self._wait):
            _thread.start_new_thread(target, ())

    @property
    def pid(self) -> int:
        return self._proc.pid

    @property
    def dropped(self) -> int:
        return self._framer.dropped

    def send(self, line: bytes) -> bool:
        try:
            self._down.put_nowait(line)
        except queue.Full:
            return False
        return True

    def kill(self) -> None:
        # Kills first and only then closes stdin, which would block behind a stuck write.
        try:
            self._executor.submit(kill_process_tree, self._proc, self._job)
        except RuntimeError:
            kill_process_tree(self._proc, self._job)

    def abandon(self) -> None:
        self._closed = True

    def stderr_bytes(self) -> int:
        try:
            return self._stderr_path.stat().st_size
        except OSError:
            return 0

    # -- threads

    def _read(self) -> None:
        assert self._proc.stdout is not None
        try:
            with self._proc.stdout as pipe:
                while data := os.read(pipe.fileno(), _READ_BYTES):
                    for line in self._framer.feed(data):
                        self._post(line)
        except (OSError, ValueError):
            pass
        finally:
            self._reading.release()

    def _write(self) -> None:
        assert self._proc.stdin is not None
        with contextlib.suppress(OSError, ValueError):
            with self._proc.stdin as pipe:
                while (line := self._down.get()) is not None:
                    pipe.write(line)
                    pipe.flush()

    def _wait(self) -> None:
        code = self._proc.wait()
        reap_process_group(self._proc.pid)
        self._job.close()
        self._reading.acquire(timeout=_READER_DRAIN_S)
        while True:  # Make room for the end mark; nobody reads the rest.
            try:
                self._down.put_nowait(None)
                break
            except queue.Full:
                with contextlib.suppress(queue.Empty):
                    self._down.get_nowait()
        self._post(code)

    def _post(self, item: bytes | int) -> None:
        """Hand ``item`` to the loop. Waits while the loop is behind, which in turn slows down a chatty service."""
        while not self._closed:
            try:
                self._up.put(item, timeout=1.0)
                self._loop.call_soon_threadsafe(self._drain)
                return
            except queue.Full:
                self._closed = self._closed or self._loop.is_closed()
            except RuntimeError:  # The loop is closed.
                self._closed = True

    def _drain(self) -> None:
        for _ in range(_LINES_PER_TURN):
            try:
                item = self._up.get_nowait()
            except queue.Empty:
                return
            if self._closed:
                continue
            if isinstance(item, int):
                self._closed = True
                self._events.exited(item)
            else:
                self._events.line(item)
        self._loop.call_soon(self._drain)


class PipeLauncher:
    """Starts real processes in a small executor of its own."""

    def __init__(self, *, job_required: bool) -> None:
        self._job_required = job_required
        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="qgw-worker-proc")

    def launch(self, spec: LaunchSpec, events: ProcEvents) -> None:
        loop = asyncio.get_running_loop()
        future = loop.run_in_executor(self._executor, self._spawn, spec)
        future.add_done_callback(partial(self._spawned, loop, events))

    def _spawn(self, spec: LaunchSpec) -> tuple[subprocess.Popen[bytes], WindowsProcessJob, Path]:
        stderr_fd, stderr_path = open_exclusive_stderr(spec.log_root, spec.worker_id, label="worker log")
        proc, job = spawn_process(
            spec.argv,
            env=spec.env,
            stderr_fd=stderr_fd,
            stdout_pipe=True,
            job_required=self._job_required,
            name=spec.worker_id,
            logger=log,
        )
        return proc, job, stderr_path

    def _spawned(
        self,
        loop: asyncio.AbstractEventLoop,
        events: ProcEvents,
        future: asyncio.Future[tuple[subprocess.Popen[bytes], WindowsProcessJob, Path]],
    ) -> None:
        if future.cancelled():
            return
        exc = future.exception()
        if exc is not None:
            events.failed(f"{type(exc).__name__}: {exc}")
            return
        proc, job, stderr_path = future.result()
        link = PipeProcess(proc, job, stderr_path, loop=loop, events=events, executor=self._executor)
        link.start_threads()
        events.spawned(link)

    def close(self) -> None:
        self._executor.shutdown(wait=False)


__all__ = [
    "MAX_DOWN_BYTES",
    "MAX_DOWN_QUEUE",
    "MAX_UP_BYTES",
    "LaunchSpec",
    "Launcher",
    "LineFramer",
    "PipeLauncher",
    "PipeProcess",
    "ProcEvents",
    "WorkerLink",
]
