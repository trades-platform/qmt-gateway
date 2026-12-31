"""Host process of one background service: control pipe, runs, logs and shutdown.

The gateway starts ``python -m qgw_worker run <worker_id>`` and talks to it over stdin/stdout, one JSON object per
line (down <= 256 KiB, up <= 64 KiB). The first line down is ``config``; ``run``, ``cancel`` and ``stop`` follow.
Up go ``ready``, ``hb``, ``started``, ``progress``, ``finished``, ``expired``, ``health`` and, before an exit the
gateway did not ask for, ``fatal`` with the reason.

The pipe is moved to private descriptors before any service code runs, so nothing a service or its child processes
print can reach the gateway as a message. Closing stdin ends the process, even while the event loop is blocked.
"""

from __future__ import annotations

import _thread
import asyncio
import contextlib
import contextvars
import datetime
import faulthandler
import importlib
import inspect
import io
import json
import os
import queue
import re
import signal
import sys
import threading
import time
import traceback
from collections.abc import Callable, Collection, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import msgspec

from qgw_strategy.logsink import (
    MAX_LINE_BYTES,
    ProcessLock,
    ProcessLockError,
    SecretRedactor,
    SegmentedJsonlSink,
    derived_key_forms,
)
from qgw_worker.api import (
    MAX_PARALLEL,
    SECRET_REF_KEY,
    GatewayLogin,
    Params,
    Result,
    Run,
    RunCancelled,
    TaskSpec,
    Worker,
    WorkerContext,
)
from qgw_worker.gateway import SdkGateway
from qgw_worker.meminfo import rss_bytes

EXIT_OK = 0
EXIT_CRASH = 1
EXIT_CONFIG = 2
EXIT_LOCKED = 4

MAX_DOWN_BYTES = 256 * 1024
MAX_UP_BYTES = 64 * 1024
READ_BYTES = 8 * 1024
MAX_TASKS = 32
MIN_SECRET_CHARS = 8
MAX_SUMMARY_CHARS = 500
MAX_ERROR_CHARS = 2000
MAX_DATA_BYTES = 16 * 1024
MAX_FIELDS_BYTES = 8 * 1024
MAX_PARTIAL_LINE_CHARS = 64 * 1024
PROGRESS_INTERVAL_S = 1.0

ENTRY_RE = re.compile(r"workers\.[a-z][a-z0-9_]*:[A-Za-z][A-Za-z0-9_]*")
ENV_REF_RE = re.compile(r"\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}")
_ERR_PATH_RE = re.compile(r" - at `(?:key` in `)?\$([^`]*)`\Z")
_ERR_FIELD_RE = re.compile(r"\AObject (?:missing required|contains unknown) field `([^`]+)`")

_current_run: contextvars.ContextVar[str | None] = contextvars.ContextVar("qgw_worker_run", default=None)


class ConfigError(ValueError):
    """The service cannot start as configured (exit code 2). The message never contains a secret value."""

    def __init__(self, msg: str, *, field: str | None = None) -> None:
        super().__init__(msg)
        self.field = field


# ---------------------------------------------------------------------- Loading entries and parameters


@dataclass(frozen=True, slots=True)
class WorkerSpec:
    cls: type[Worker]
    tasks: dict[str, TaskSpec]


def params_schema(cls: type[Params]) -> tuple[dict[str, Any], frozenset[str]]:
    """JSON Schema of ``cls`` and the names of its secret fields."""
    schema = msgspec.json.schema(cls)
    defs = schema["$defs"]
    root_name = schema["$ref"].rsplit("/", 1)[-1]
    props = defs[root_name].get("properties", {})
    secret = frozenset(name for name, prop in props.items() if SECRET_REF_KEY in json.dumps(prop))
    if any(SECRET_REF_KEY in json.dumps(d) for name, d in defs.items() if name != root_name):
        raise ConfigError(f"{cls.__name__}: SecretRef is only allowed in top-level fields")
    for name in secret:
        props[name][SECRET_REF_KEY] = True
    return schema, secret


def inspect_worker(cls: type[Worker]) -> WorkerSpec:
    """Collect the tasks of ``cls`` in definition order and check its declarations."""
    if type(cls.max_parallel) is not int or not 1 <= cls.max_parallel <= MAX_PARALLEL:
        raise ConfigError(f"{cls.__name__}: max_parallel must be 1 to {MAX_PARALLEL}")
    if not inspect.iscoroutinefunction(cls.serve):
        raise ConfigError(f"{cls.__name__}: serve must be 'async def'")
    tasks: dict[str, TaskSpec] = {}
    for attr in dict.fromkeys(name for base in reversed(cls.__mro__) for name in vars(base)):
        spec = getattr(getattr(cls, attr, None), "__qgw_task__", None)
        if isinstance(spec, TaskSpec) and spec.name == attr:
            tasks[attr] = spec
    if len(tasks) > MAX_TASKS:
        raise ConfigError(f"{cls.__name__}: more than {MAX_TASKS} tasks")
    for params in (cls.Params, *(t.params for t in tasks.values())):
        if not (isinstance(params, type) and issubclass(params, Params)):
            raise ConfigError(f"{cls.__name__}: Params must subclass qgw_worker.api.Params")
        params_schema(params)
    return WorkerSpec(cls, tasks)


def is_worker_class(obj: object) -> bool:
    return isinstance(obj, type) and issubclass(obj, Worker) and obj is not Worker


def load_worker(entry: str) -> WorkerSpec:
    """Import ``workers.<module>:<Class>``."""
    if ENTRY_RE.fullmatch(entry) is None:
        raise ConfigError("entry must match workers.<module>:<Class>", field="entry")
    mod_name, cls_name = entry.split(":")
    try:
        cls: Any = getattr(importlib.import_module(mod_name), cls_name, None)
        if not is_worker_class(cls):
            raise ConfigError(f"{entry} is not a Worker subclass")
        return inspect_worker(cls)
    except (Exception, SystemExit) as exc:
        raise ConfigError(f"cannot load {entry}: {describe_error(exc)}", field="entry") from exc


def describe_error(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}".strip().removesuffix(":")


def env_ref_names(value: Any) -> set[str]:
    """Names of all ``${ENV:NAME}`` references inside ``value``."""
    if isinstance(value, str):
        m = ENV_REF_RE.fullmatch(value)
        return {m.group(1)} if m is not None else set()
    items = value.values() if isinstance(value, Mapping) else value if isinstance(value, list) else ()
    return {name for item in items for name in env_ref_names(item)}


def resolve_params(
    cls: type[Params],
    raw: Mapping[str, Any],
    *,
    env_names: Collection[str],
    environ: Mapping[str, str] | None,
    prefix: str = "params",
) -> Params:
    """Validate ``raw`` against ``cls`` and replace ``${ENV:NAME}`` with the variable's value.

    With ``environ=None`` the references are checked but left in place, so no secret is needed to validate a form.
    """
    _schema, secret_fields = params_schema(cls)

    def resolve(node: Any, path: str, secret: bool) -> Any:
        if isinstance(node, Mapping):
            return {k: resolve(v, f"{path}.{k}", secret) for k, v in node.items()}
        if isinstance(node, list):
            return [resolve(v, f"{path}[{i}]", secret) for i, v in enumerate(node)]
        if not isinstance(node, str):
            return node
        m = ENV_REF_RE.fullmatch(node)
        if m is None:
            if secret:
                raise ConfigError(f"{path} is a secret and must be written as ${{ENV:NAME}}", field=path)
            return node
        name = m.group(1)
        if name not in env_names:
            raise ConfigError(f"{path} refers to environment variable {name}, which is not passed in", field=path)
        if environ is None:
            return node
        value = environ.get(name)
        if value is None:
            raise ConfigError(f"{path} refers to environment variable {name}, which is not set", field=path)
        if secret and len(value) < MIN_SECRET_CHARS:
            raise ConfigError(
                f"{path}: environment variable {name} must have at least {MIN_SECRET_CHARS} characters", field=path
            )
        return value

    resolved = {k: resolve(v, f"{prefix}.{k}", k in secret_fields) for k, v in raw.items()}
    try:
        return msgspec.convert(resolved, type=cls, strict=True)
    except msgspec.ValidationError as exc:
        msg = str(exc)
        at, named = _ERR_PATH_RE.search(msg), _ERR_FIELD_RE.match(msg)
        path = prefix + (at.group(1) if at else "") + (f".{named.group(1)}" if named else "")
        # The original message may quote the value, which can be a secret once references are resolved.
        detail = msg[: at.start()] if at else msg
        raise ConfigError(
            f"{path}: {detail}" if environ is None or named else f"{path}: invalid value", field=path
        ) from None


# ---------------------------------------------------------------------- Wire format


class ConfigMsg(msgspec.Struct, kw_only=True, tag_field="type", tag="config"):
    proc_id: str
    entry: str
    state_dir: str
    log_dir: str
    params: dict[str, Any] = {}
    env_passthrough: list[str] = []  # every variable the gateway passed in, including those params refer to
    tz: str = "Asia/Shanghai"
    stop_grace_s: float = 15.0
    hb_interval_s: float = 5.0
    log_segment_mb: int = 10
    log_max_segments: int = 20
    gateway: GatewayLogin | None = None


class RunMsg(msgspec.Struct, kw_only=True, tag_field="type", tag="run"):
    run_id: str
    task: str
    start_before_us: int
    source: str = "MANUAL"
    slot_us: int | None = None
    attempt: int = 1
    catch_up: bool = False
    failed_accounts: tuple[str, ...] = ()
    params: dict[str, Any] = {}


class CancelMsg(msgspec.Struct, kw_only=True, tag_field="type", tag="cancel"):
    run_id: str


class StopMsg(msgspec.Struct, kw_only=True, tag_field="type", tag="stop"):
    pass


_DOWN: msgspec.json.Decoder[ConfigMsg | RunMsg | CancelMsg | StopMsg] = msgspec.json.Decoder(
    ConfigMsg | RunMsg | CancelMsg | StopMsg
)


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


def take_stdout() -> int:
    """Return a private copy of stdout; from now on fd 1, also in child processes, leads to stderr."""
    sys.stdout.flush()
    fd = os.dup(1)
    os.dup2(2, 1)
    if sys.platform == "win32":
        import msvcrt

        msvcrt.setmode(fd, os.O_BINARY)
    return fd


def take_stdin() -> int:
    """Return a private copy of stdin and point fd 0 at the null device.

    A child process would otherwise compete for the gateway's messages. On Windows it would even hang while
    starting, because the pending read holds the pipe handle.
    """
    fd = os.dup(0)
    null = os.open(os.devnull, os.O_RDONLY)
    os.dup2(null, 0)
    os.close(null)
    if sys.platform == "win32":
        import msvcrt

        msvcrt.setmode(fd, os.O_BINARY)
    return fd


# ---------------------------------------------------------------------- Logs


def _clean(text: str) -> str:
    return text.encode("utf-8", "replace").decode("utf-8")


class HostLog:
    """``WorkerLogger`` on a segmented JSONL sink; every line carries the current run id, however long it is."""

    def __init__(self, sink: SegmentedJsonlSink, redactor: SecretRedactor) -> None:
        self._sink = sink
        self._redactor = redactor

    def emit(self, level: str, ev: str, msg: str, fields: Mapping[str, Any] | None = None) -> None:
        extra: dict[str, Any] = {}
        if fields:
            try:
                raw = _clean(json.dumps(self._redactor.redact_value(fields), ensure_ascii=False, default=str))
            except (TypeError, ValueError):
                raw = ""
            extra = json.loads(raw) if 0 < len(raw.encode("utf-8")) <= MAX_FIELDS_BYTES else {"fields_dropped": True}
        run_id = _current_run.get()
        if run_id is not None:
            extra["run_id"] = run_id
        # The sink cuts an oversized line down to its message, losing the run id, so split it here. Redact first:
        # a secret must not straddle two lines.
        text = _clean(self._redactor.redact_text(msg))
        room = MAX_LINE_BYTES - 512 - len(json.dumps(extra, ensure_ascii=False).encode("utf-8"))
        step = len(text) if len(json.dumps(text, ensure_ascii=False).encode("utf-8")) <= room else room // 6
        for i in range(0, max(1, len(text)), max(1, step)):
            self._sink.emit(level=level, ev=ev, msg=text[i : i + step], fields=extra)

    def debug(self, msg: str, **fields: Any) -> None:
        self.emit("DEBUG", "worker", msg, fields)

    def info(self, msg: str, **fields: Any) -> None:
        self.emit("INFO", "worker", msg, fields)

    def warning(self, msg: str, **fields: Any) -> None:
        self.emit("WARNING", "worker", msg, fields)

    def error(self, msg: str, **fields: Any) -> None:
        self.emit("ERROR", "worker", msg, fields)


class LogStream(io.TextIOBase):
    """Stand-in for ``sys.stdout``/``sys.stderr`` that logs whole lines under the run that printed them."""

    def __init__(self, log: HostLog, level: str, name: str) -> None:
        self._log = log
        self._level = level
        self._name = name
        self._lock = threading.Lock()
        self._partial: dict[tuple[str | None, int], str] = {}
        # Bytes written directly cannot be attributed; they go to the raw stderr file.
        self.buffer = io.FileIO(2, "wb", closefd=False)

    @property
    def encoding(self) -> str:  # type: ignore[override]
        return "utf-8"

    def writable(self) -> bool:
        return True

    def fileno(self) -> int:
        return 2

    def write(self, text: str) -> int:
        key = (_current_run.get(), _thread.get_ident())
        with self._lock:
            *lines, rest = (self._partial.pop(key, "") + text).split("\n")
            if len(rest) > MAX_PARTIAL_LINE_CHARS:
                lines.append(rest)
                rest = ""
            if rest:
                self._partial[key] = rest
        for line in lines:
            self._emit(line)
        return len(text)

    def _emit(self, line: str) -> None:
        if line.strip():
            self._log.emit(self._level, "print", line, {"stream": self._name})

    def end_run(self) -> None:
        """Log what the current run printed without a final newline."""
        run_id = _current_run.get()
        with self._lock:
            rest = [self._partial.pop(key) for key in list(self._partial) if key[0] == run_id]
        for line in rest:
            self._emit(line)


# ---------------------------------------------------------------------- Host


@dataclass(slots=True)
class _Outcome:
    value: Any = None
    exc: BaseException | None = None


# Neither helper lets an exception escape: SystemExit would stop the event loop, and a StopIteration raised in a
# thread can never be set on an asyncio future, so its run would stay unfinished forever.
def _call_sync(fn: Callable[..., Any], *args: Any) -> _Outcome:
    try:
        return _Outcome(fn(*args))
    except BaseException as exc:
        return _Outcome(exc=exc)


async def _call_async(fn: Callable[..., Any], *args: Any) -> _Outcome:
    try:
        return _Outcome(await fn(*args))
    except BaseException as exc:
        return _Outcome(exc=exc)


@dataclass(eq=False, slots=True)
class _Active:
    run: Run
    context: contextvars.Context
    future: asyncio.Future[_Outcome] | None = None
    next_progress: float = 0.0
    pending_progress: dict[str, Any] | None = None


class WorkerHost:
    def __init__(self, worker_id: str) -> None:
        self.worker_id = worker_id
        self._in_fd = take_stdin()
        self._out_fd = take_stdout()
        self._out_lock = threading.Lock()
        self._redactor = SecretRedactor()
        self._inbox: queue.SimpleQueue[bytes | None] = queue.SimpleQueue()
        self._framer = LineFramer(MAX_DOWN_BYTES)
        self._grace_s = 15.0
        self._loop: asyncio.AbstractEventLoop | None = None
        self._stop: asyncio.Event | None = None
        self._stdin_closed = False
        self._ready = False
        self._active: dict[str, _Active] = {}
        self._progress_lock = threading.Lock()
        self._health_problem: str | None = None
        self._last_loop = time.monotonic()
        self._ping_answered = True

    # ------------------------------------------------------------------ Process lifetime

    def run(self) -> int:
        """Run the service and return the exit code. The caller must leave with :func:`exit_process`."""
        _thread.start_new_thread(self._read_stdin, ())
        lock: ProcessLock | None = None
        sink: SegmentedJsonlSink | None = None
        try:
            first = self._inbox.get()
            if first is None:
                return EXIT_CRASH
            cfg = self._parse_config(first)
            if cfg.gateway is not None:
                self._redactor.add_many([cfg.gateway.secret, *derived_key_forms(cfg.gateway.secret)])
            self._grace_s = cfg.stop_grace_s
            lock = ProcessLock(Path(cfg.state_dir) / "run.lock")
            try:
                lock.acquire()
            except ProcessLockError as exc:
                self._fatal(EXIT_LOCKED, str(exc))
                return EXIT_LOCKED
            names = {*cfg.env_passthrough, *env_ref_names(cfg.params)}
            self._redactor.add_many(v for n in names if len(v := os.environ.get(n, "")) >= MIN_SECRET_CHARS)
            sink = SegmentedJsonlSink(
                Path(cfg.log_dir),
                redactor=self._redactor,
                seg_max_bytes=cfg.log_segment_mb * 1024 * 1024,
                max_segments=cfg.log_max_segments,
            )
            self._log = HostLog(sink, self._redactor)
            self._stdout = LogStream(self._log, "INFO", "stdout")
            self._stderr = LogStream(self._log, "WARNING", "stderr")
            sys.stdout, sys.stderr = self._stdout, self._stderr
            faulthandler.enable(file=2)
            self._log.emit("INFO", "start", f"service {self.worker_id} starting", {"proc_id": cfg.proc_id})
            code = self._run_service(cfg)
            self._log.emit("INFO", "exit", f"service {self.worker_id} exiting", {"code": code})
            return code
        except ConfigError as exc:
            self._fatal(EXIT_CONFIG, str(exc))
            return EXIT_CONFIG
        except BaseException as exc:
            self._fatal(EXIT_CRASH, describe_error(exc), exc)
            return EXIT_CRASH
        finally:
            if sink is not None:
                self._stdout.end_run()
                self._stderr.end_run()
                sink.close()
            if lock is not None:
                lock.release()

    def _parse_config(self, line: bytes) -> ConfigMsg:
        try:
            msg = _DOWN.decode(line)
        except msgspec.MsgspecError as exc:
            raise ConfigError(f"invalid config message: {exc}") from None
        if not isinstance(msg, ConfigMsg):
            raise ConfigError("the first message must be 'config'")
        return msg

    def _run_service(self, cfg: ConfigMsg) -> int:
        self._cfg = cfg
        self._tz = _time_zone(cfg.tz)
        self._spec = load_worker(cfg.entry)
        params = resolve_params(
            self._spec.cls.Params, cfg.params, env_names=cfg.env_passthrough, environ=os.environ
        )
        state_dir = Path(cfg.state_dir)
        self._reader = SdkGateway(cfg.gateway) if cfg.gateway is not None else None
        self._worker = self._spec.cls(
            WorkerContext(self.worker_id, params, self._log, state_dir, self._report_health, cfg.gateway, self._reader)
        )
        # One spare thread, so a plain teardown() still runs when every task thread is stuck.
        self._pool = ThreadPoolExecutor(self._spec.cls.max_parallel + 1, thread_name_prefix="qgw-task")
        # Not asyncio.run(): it would wait for threads that may never end.
        return asyncio.new_event_loop().run_until_complete(self._serve_until_stopped())

    def _fatal(self, code: int, reason: str, exc: BaseException | None = None) -> None:
        reason = _clean(self._redactor.redact_text(reason))[:MAX_ERROR_CHARS]
        self._send("fatal", code=code, reason=reason)
        if exc is not None:
            reason = "".join(traceback.format_exception(exc))
        if isinstance(sys.stderr, LogStream):
            self._log.emit("ERROR", "fatal", reason, {"code": code})
        else:
            os.write(2, f"qgw-worker[{self.worker_id}]: {_clean(reason)}\n".encode("utf-8"))

    # ------------------------------------------------------------------ Pipe

    def _send(self, kind: str, **fields: Any) -> None:
        payload = {"type": kind, **self._redactor.redact_value(fields)}
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8", "replace") + b"\n"
        if len(raw) > MAX_UP_BYTES:
            raise ConfigError(f"'{kind}' message exceeds {MAX_UP_BYTES} bytes")
        with self._out_lock:
            view = memoryview(raw)
            try:
                while view:
                    view = view[os.write(self._out_fd, view) :]
            except OSError:
                pass  # The gateway is gone; the end of stdin stops this process.

    def _read_stdin(self) -> None:
        while True:
            try:
                data = os.read(self._in_fd, READ_BYTES)
            except OSError:
                data = b""
            if not data:
                break
            for line in self._framer.feed(data):
                self._inbox.put(line)
                self._wake_loop()
        self._stdin_closed = True
        self._inbox.put(None)
        self._wake_loop()
        # Nobody is left to kill this process, so make sure it ends even if the event loop never gets to it.
        time.sleep(max(1.0, self._grace_s - 1.0))
        exit_process(EXIT_CRASH, kill_group=True)

    def _wake_loop(self) -> None:
        if self._loop is not None:
            with contextlib.suppress(RuntimeError):
                self._loop.call_soon_threadsafe(self._drain_inbox)

    def _drain_inbox(self) -> None:
        while True:
            try:
                line = self._inbox.get_nowait()
            except queue.Empty:
                return
            if line is None:
                self._request_stop("stdin closed")
                continue
            try:
                msg = _DOWN.decode(line)
            except msgspec.MsgspecError as exc:
                self._log.emit("WARNING", "bad_message", f"ignored control message: {exc}")
                continue
            if isinstance(msg, RunMsg):
                self._start_run(msg)
            elif isinstance(msg, CancelMsg):
                active = self._active.get(msg.run_id)
                if active is not None:
                    self._cancel(active)
            elif isinstance(msg, StopMsg):
                self._request_stop("requested")

    def _heartbeat(self) -> None:
        interval = self._cfg.hb_interval_s
        next_hb = 0.0
        while True:
            time.sleep(min(1.0, interval / 5))
            now = time.monotonic()
            lag = 0.0 if self._ping_answered else now - self._last_loop
            if self._ping_answered and self._loop is not None:
                self._ping_answered = False
                with contextlib.suppress(RuntimeError):
                    self._loop.call_soon_threadsafe(self._on_ping)
            if now >= next_hb:
                next_hb = now + interval
                # Reported from here because on Windows the process the gateway started may only be a launcher.
                rss = rss_bytes(os.getpid())
                self._send("hb", lag_ms=int(lag * 1000), runs=list(self._active), rss_bytes=rss)

    def _on_ping(self) -> None:
        self._last_loop = time.monotonic()
        self._ping_answered = True

    # ------------------------------------------------------------------ Service lifetime

    def _call(
        self, fn: Callable[..., Any], *args: Any, context: contextvars.Context | None = None
    ) -> asyncio.Future[_Outcome]:
        """Start ``fn`` on the loop or, if it is a plain function, in a thread."""
        assert self._loop is not None
        ctx = context or contextvars.copy_context()
        if inspect.iscoroutinefunction(fn):
            return self._loop.create_task(_call_async(fn, *args), context=ctx)
        return self._loop.run_in_executor(self._pool, ctx.run, _call_sync, fn, *args)

    def _request_stop(self, reason: str) -> None:
        assert self._stop is not None
        if not self._stop.is_set():
            self._log.emit("INFO", "stop", f"stopping: {reason}")
            self._stop.set()

    async def _serve_until_stopped(self) -> int:
        self._loop = asyncio.get_running_loop()
        self._stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            with contextlib.suppress(NotImplementedError):  # Windows
                self._loop.add_signal_handler(sig, self._request_stop, sig.name)
        _thread.start_new_thread(self._heartbeat, ())
        self._drain_inbox()
        stopping: asyncio.Future[Any] = asyncio.ensure_future(self._stop.wait())

        setup: asyncio.Future[Any] = self._loop.create_task(self._set_up())
        await asyncio.wait({setup, stopping}, return_when=asyncio.FIRST_COMPLETED)
        if not setup.done():
            setup.cancel()
            await asyncio.wait({setup}, timeout=self._stop_budget())
            return EXIT_OK if setup.done() else EXIT_CRASH
        if not self._succeeded(setup, "setup"):
            return EXIT_CRASH

        code = EXIT_OK
        serve: asyncio.Future[Any] | None = None
        if not self._stop.is_set():
            self._send(
                "ready",
                tasks=[
                    {"name": t.name, "title": t.title, "triggers": msgspec.to_builtins(t.triggers)}
                    for t in self._spec.tasks.values()
                ],
                max_parallel=self._spec.cls.max_parallel,
            )
            self._ready = True
            if type(self._worker).serve is not Worker.serve:
                serve = self._call(self._worker.serve)
            await asyncio.wait({stopping, *([serve] if serve else [])}, return_when=asyncio.FIRST_COMPLETED)
            if serve is not None and serve.done() and not self._stop.is_set():
                if self._succeeded(serve, "serve"):
                    self._send("fatal", code=EXIT_OK, reason="serve returned")
                else:
                    code = EXIT_CRASH
                self._request_stop("serve ended")
        return code if await self._shut_down(serve) else EXIT_CRASH

    async def _set_up(self) -> _Outcome:
        if self._reader is not None:
            connected = await _call_async(self._reader.connect)
            if connected.exc is not None:
                return connected
        return await self._call(self._worker.setup)

    def _succeeded(self, done: asyncio.Future[_Outcome], what: str) -> bool:
        exc = asyncio.CancelledError() if done.cancelled() else done.result().exc
        if exc is None:
            return True
        self._fatal(EXIT_CRASH, f"{what}: {describe_error(exc)}", exc)
        return False

    def _stop_budget(self) -> float:
        return max(1.0, self._grace_s - 2.0)

    async def _shut_down(self, serve: asyncio.Future[_Outcome] | None) -> bool:
        """Cancel everything, then clean up; False if something did not finish in time or failed."""
        clean = True
        for active in self._active.values():
            self._cancel(active)
        waiting = {a.future for a in self._active.values() if a.future is not None}
        if serve is not None and not serve.done():
            serve.cancel()
            waiting.add(serve)
        if waiting:
            _done, stuck = await asyncio.wait(waiting, timeout=self._stop_budget() * 0.6)
            if stuck:
                clean = False
                self._log.emit("WARNING", "stop", "still running at exit", {"runs": list(self._active)})
        teardown = self._call(self._worker.teardown)
        await asyncio.wait({teardown}, timeout=self._stop_budget() * 0.4)
        if not teardown.done():
            self._log.emit("ERROR", "stop", "teardown did not finish in time")
            return False
        if self._reader is not None:
            await asyncio.wait({asyncio.ensure_future(_call_async(self._reader.close))}, timeout=1.0)
        return self._succeeded(teardown, "teardown") and clean

    # ------------------------------------------------------------------ Runs

    def _start_run(self, msg: RunMsg) -> None:
        assert self._stop is not None
        reason = None
        if self._stop.is_set() or not self._ready:
            reason = "not_running"
        elif time.time_ns() // 1000 > msg.start_before_us:
            reason = "late"
        elif len(self._active) >= self._spec.cls.max_parallel or any(
            a.run.task == msg.task or a.run.id == msg.run_id for a in self._active.values()
        ):
            reason = "busy"
        if reason is not None:
            self._send("expired", run_id=msg.run_id, reason=reason)
            return

        context = contextvars.copy_context()
        context.run(_current_run.set, msg.run_id)
        self._send("started", run_id=msg.run_id)
        slot = None
        if msg.slot_us is not None:
            slot = datetime.datetime.fromtimestamp(msg.slot_us / 1_000_000, self._tz)
        run = Run(
            id=msg.run_id,
            task=msg.task,
            source=msg.source,
            slot=slot,
            attempt=msg.attempt,
            catch_up=msg.catch_up,
            failed_accounts=msg.failed_accounts,
        )
        active = _Active(run, context)
        run._progress = lambda message, current, total: self._report_progress(active, message, current, total)
        self._active[run.id] = active
        spec = self._spec.tasks.get(msg.task)
        try:
            if spec is None:
                raise ConfigError(f"unknown task {msg.task!r}")
            run.params = resolve_params(
                spec.params, msg.params, env_names=self._cfg.env_passthrough, environ=os.environ
            )
        except ConfigError as exc:
            context.run(self._finish, active, _Outcome(exc=exc))
            return
        context.run(self._log.emit, "INFO", "run_started", f"{run.task} started", {"task": run.task})
        active.future = self._call(getattr(self._worker, spec.name), run, context=context)
        active.future.add_done_callback(
            lambda f: self._finish(active, _Outcome(exc=asyncio.CancelledError()) if f.cancelled() else f.result()),
            context=context,
        )

    def _cancel(self, active: _Active) -> None:
        active.run._cancel.set()
        # A thread cannot be interrupted, and cancelling its future would report the run as over while it goes on.
        if isinstance(active.future, asyncio.Task):
            active.future.cancel()

    def _finish(self, active: _Active, outcome: _Outcome) -> None:
        """Report the result. Runs in the context of the run."""
        run = active.run
        with self._progress_lock:
            del self._active[run.id]
        self._stdout.end_run()
        self._stderr.end_run()
        result, exc = outcome.value, outcome.exc
        if exc is None and result is None:
            result = Result()
        if exc is None and not isinstance(result, Result):
            exc = TypeError(f"a task must return Result or None, not {type(result).__name__}")
        fields: dict[str, Any] = {}
        if exc is None:
            status = "succeeded" if result.ok else "failed"
            fields["summary"] = _clean(self._redactor.redact_text(str(result.summary)))[:MAX_SUMMARY_CHARS]
            fields.update(self._result_data(result.data))
        elif isinstance(exc, (RunCancelled, asyncio.CancelledError)) and run.cancelled:
            status = "cancelled"
        else:
            status = "failed"
            fields["error"] = _clean(self._redactor.redact_text(describe_error(exc)))[:MAX_ERROR_CHARS]
            self._log.emit("ERROR", "exception", "".join(traceback.format_exception(exc)))
        level = "ERROR" if status == "failed" else "INFO"
        self._log.emit(level, "run_finished", f"{run.task} {status}", {"task": run.task})
        self._send("finished", run_id=run.id, status=status, **fields)

    def _result_data(self, data: Any) -> dict[str, Any]:
        """``data`` as plain JSON. The work is done, so data that cannot be sent must not fail the run."""
        if data is None:
            return {}
        try:
            plain = self._redactor.redact_value(data)
            raw = _clean(json.dumps(plain, ensure_ascii=False, allow_nan=False, default=str))
            if len(raw.encode("utf-8")) <= MAX_DATA_BYTES:
                return {"data": json.loads(raw)}
            problem = f"larger than {MAX_DATA_BYTES} bytes"
        except (TypeError, ValueError, RecursionError) as exc:
            problem = describe_error(exc)
        self._log.emit("WARNING", "result_dropped", f"result data not reported: {problem}")
        return {"data_dropped": True}

    def _report_progress(self, active: _Active, message: str, current: float | None, total: float | None) -> None:
        """Called from any thread. Sends at once if a second has passed, otherwise the latest update follows."""
        fields = {"message": _clean(self._redactor.redact_text(str(message)))[:MAX_SUMMARY_CHARS]}
        payload = fields | {"current": _number(current), "total": _number(total)}
        assert self._loop is not None
        with self._progress_lock:
            if active.run.id not in self._active:
                return
            now = time.monotonic()
            if active.pending_progress is not None:
                active.pending_progress = payload
            elif now < active.next_progress:
                active.pending_progress = payload
                self._loop.call_soon_threadsafe(
                    self._loop.call_later, active.next_progress - now, self._flush_progress, active
                )
            else:
                active.next_progress = now + PROGRESS_INTERVAL_S
                self._send("progress", run_id=active.run.id, **payload)

    def _flush_progress(self, active: _Active) -> None:
        with self._progress_lock:
            payload, active.pending_progress = active.pending_progress, None
            if payload is not None and active.run.id in self._active:
                active.next_progress = time.monotonic() + PROGRESS_INTERVAL_S
                self._send("progress", run_id=active.run.id, **payload)

    def _report_health(self, problem: str | None) -> None:
        text = None if problem is None else _clean(self._redactor.redact_text(problem))[:MAX_SUMMARY_CHARS]
        if text == self._health_problem:
            return
        self._health_problem = text
        self._log.emit("INFO" if text is None else "WARNING", "health", text or "recovered")
        self._send("health", ok=text is None, reason=text)

    @property
    def stdin_closed(self) -> bool:
        return self._stdin_closed


def _number(value: float | None) -> float | None:
    return value if isinstance(value, (int, float)) and abs(value) < 1e15 else None


def _time_zone(name: str) -> datetime.tzinfo:
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError):
        if name in ("Asia/Shanghai", "PRC"):  # Windows without tzdata
            return datetime.timezone(datetime.timedelta(hours=8), name)
        raise ConfigError(f"unknown time zone {name!r}", field="tz") from None


def exit_process(code: int, *, kill_group: bool = False) -> None:
    """Leave without waiting for threads, which may be stuck in service code.

    ``kill_group`` also ends all child processes. It is for the case where the gateway, which normally does that,
    is gone; on Windows the job object already took care of it.
    """
    if kill_group and sys.platform != "win32" and os.getpgrp() == os.getpid():
        os.killpg(os.getpid(), signal.SIGKILL)
    os._exit(code)


def run_host(worker_id: str) -> None:
    host = WorkerHost(worker_id)
    code = host.run()
    exit_process(code, kill_group=host.stdin_closed)
