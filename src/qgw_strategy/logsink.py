"""Step-0 secret redaction, process lock, segmented JSONL logger, and atomic status.json (R§4.2, §7.1, B7).

Pure stdlib only — zero ``qmt_gateway`` imports.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import queue
import re
import sys
import threading
import time
import traceback
from collections.abc import Iterable, Mapping, MutableMapping
from pathlib import Path
from typing import IO, Any

if sys.platform == "win32":
    import msvcrt
else:
    import fcntl

REDACTED = "***"
MAX_LINE_BYTES = 16 * 1024  # 16 KiB (§7.1)
DEFAULT_SEG_MAX_BYTES = 10 * 1024 * 1024  # 10 MiB (§7.1)
DEFAULT_MAX_SEGMENTS = 10  # <= 100 MiB / sid (§7.1)
DEFAULT_QUEUE_MAX = 10_000  # (§7.1)
DROP_REPORT_INTERVAL_S = 5.0
STDERR_MAX_FILES = 10

_APP_SEG_RE = re.compile(r"^app-(\d{8})\.jsonl$")
_STDERR_SEG_RE = re.compile(r"^stderr-(\d{8})\.log$")
_WIN_REPLACE_RETRY_ERRS = frozenset({5, 32})  # ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION


def derived_key_forms(secret: str) -> list[str]:
    """Exact 6 textual forms of derived key ``K = HMAC-SHA256(secret, 'qgw-nb/1 key')`` (matches redaction.py)."""
    k = hmac.new(secret.encode("utf-8"), b"qgw-nb/1 key", hashlib.sha256).digest()
    hx = k.hex()
    b64u = base64.urlsafe_b64encode(k).decode("ascii")
    b64 = base64.b64encode(k).decode("ascii")
    return [hx, hx.upper(), b64u, b64u.rstrip("="), b64, b64.rstrip("=")]


class SecretRedactor:
    """Thread-safe longest-match-first text redactor."""

    def __init__(self, initial: Iterable[str] = ()) -> None:
        self._lock = threading.RLock()
        self._secrets: set[str] = set()
        self._pattern: re.Pattern[str] | None = None
        self.add_many(initial)

    def add(self, secret: str) -> None:
        if not secret:
            return
        with self._lock:
            if secret in self._secrets:
                return
            self._secrets.add(secret)
            self._rebuild()

    def add_many(self, secrets_iter: Iterable[str]) -> None:
        items = [s for s in secrets_iter if isinstance(s, str) and s]
        if not items:
            return
        with self._lock:
            before = len(self._secrets)
            self._secrets.update(items)
            if len(self._secrets) != before:
                self._rebuild()

    def _rebuild(self) -> None:
        if not self._secrets:
            self._pattern = None
            return
        ordered = sorted(self._secrets, key=len, reverse=True)
        self._pattern = re.compile("|".join(re.escape(s) for s in ordered))

    def redact_text(self, text: str) -> str:
        pat = self._pattern
        if pat is None or not text:
            return text
        return pat.sub(REDACTED, text)

    def redact_value(self, val: Any, depth: int = 0) -> Any:
        if depth > 24:
            return self.redact_text(str(val))
        if isinstance(val, str):
            return self.redact_text(val)
        if isinstance(val, Mapping):
            return {self.redact_text(str(k)): self.redact_value(v, depth + 1) for k, v in val.items()}
        if isinstance(val, list):
            return [self.redact_value(x, depth + 1) for x in val]
        if isinstance(val, tuple):
            return [self.redact_value(x, depth + 1) for x in val]
        return val


class RedactingTextStream:
    """Wrapper around ``sys.stderr`` that redacts all written text before forwarding."""

    def __init__(self, target: IO[str], redactor: SecretRedactor) -> None:
        self._target = target
        self._redactor = redactor

    def write(self, s: str) -> int:
        redacted = self._redactor.redact_text(s)
        return self._target.write(redacted)

    def flush(self) -> None:
        self._target.flush()

    def fileno(self) -> int:
        return self._target.fileno()

    def isatty(self) -> bool:
        return self._target.isatty()

    @property
    def encoding(self) -> str:
        return getattr(self._target, "encoding", "utf-8")

    def __getattr__(self, name: str) -> Any:
        return getattr(self._target, name)


def install_step0_redaction(
    environ: MutableMapping[str, str],
    redactor: SecretRedactor,
) -> str | None:
    """Step-0 redaction (§4.2): capture ``QGW_STRATEGY_SECRET`` (+ 6 derived forms) and ``QGW_REDACT_ENV_KEYS``,
    register them in ``redactor``, and immediately remove ``QGW_STRATEGY_SECRET`` from ``environ``."""
    secret = environ.get("QGW_STRATEGY_SECRET")
    if secret:
        redactor.add(secret)
        redactor.add_many(derived_key_forms(secret))
    raw_keys = environ.get("QGW_REDACT_ENV_KEYS", "")
    for key in (k.strip() for k in raw_keys.split(",") if k.strip()):
        val = environ.get(key)
        if val:
            redactor.add(val)
    environ.pop("QGW_STRATEGY_SECRET", None)
    return secret if secret else None


def ensure_private_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass


class ProcessLockError(RuntimeError):
    """Raised when ``run.lock`` is already held by another strategy instance (exit code 4)."""


class ProcessLock:
    """Exclusive non-blocking instance lock on ``<state_root>/<sid>/run.lock`` (POSIX flock / Win32 msvcrt)."""

    def __init__(self, lock_path: Path) -> None:
        self.path = lock_path
        self._fd: int | None = None

    def acquire(self) -> None:
        ensure_private_dir(self.path.parent)
        flags = os.O_RDWR | os.O_CREAT
        if sys.platform == "win32":
            flags |= os.O_BINARY
        fd = os.open(self.path, flags, 0o600)
        try:
            if sys.platform == "win32":
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            os.ftruncate(fd, 0)
            os.lseek(fd, 0, os.SEEK_SET)
            os.write(fd, f"{os.getpid()}\n".encode("ascii"))
            os.fsync(fd)
            self._fd = fd
        except OSError as exc:
            os.close(fd)
            raise ProcessLockError(f"run.lock busy: {self.path}") from exc

    def release(self) -> None:
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        try:
            if sys.platform == "win32":
                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            try:
                os.close(fd)
            except OSError:
                pass


def atomic_replace_retry(src: Path, dst: Path, *, max_wait_s: float = 1.0) -> None:
    """``os.replace`` with bounded retry for Windows ``WinError 5/32`` sharing/access races (§7.1)."""
    deadline = time.monotonic() + max_wait_s
    delay = 0.02
    while True:
        try:
            os.replace(src, dst)
            return
        except OSError as exc:
            winerr = getattr(exc, "winerror", None)
            if sys.platform != "win32" or winerr not in _WIN_REPLACE_RETRY_ERRS or time.monotonic() >= deadline:
                raise
            time.sleep(delay)
            delay = min(0.2, delay * 2)


def write_status_json(path: Path, payload: Mapping[str, Any], *, redactor: SecretRedactor | None = None) -> None:
    """Atomically write ``status.json`` with explicit ``0o640`` permissions (never ``mkstemp`` default 0600, §7.1)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    data_obj = redactor.redact_value(dict(payload)) if redactor is not None else dict(payload)
    raw = (json.dumps(data_obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    tmp = path.parent / f".status.{os.getpid()}.{time.monotonic_ns()}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if sys.platform == "win32":
        flags |= os.O_BINARY
    fd = os.open(tmp, flags, 0o640)
    try:
        if sys.platform != "win32":
            os.fchmod(fd, 0o640)
        view = memoryview(raw)
        written = 0
        while written < len(raw):
            n = os.write(fd, view[written:])
            if n <= 0:
                raise OSError("short write to status.json tmp")
            written += n
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise
    os.close(fd)
    try:
        atomic_replace_retry(tmp, path)
    except BaseException:
        try:
            tmp.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def create_exclusive_stderr_file(log_dir: Path, *, max_files: int = STDERR_MAX_FILES) -> Path:
    """Create ``stderr-NNNNNNNN.log`` via ``O_CREAT|O_EXCL`` (never reusing prior run's file) and prune old files."""
    log_dir.mkdir(parents=True, exist_ok=True)
    existing: list[tuple[int, Path]] = []
    for p in log_dir.iterdir():
        m = _STDERR_SEG_RE.fullmatch(p.name)
        if m is not None and p.is_file():
            existing.append((int(m.group(1)), p))
    existing.sort(key=lambda t: t[0])
    nxt = (existing[-1][0] + 1) if existing else 1
    while True:
        cand = log_dir / f"stderr-{nxt:08d}.log"
        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        if sys.platform == "win32":
            flags |= os.O_BINARY
        try:
            fd = os.open(cand, flags, 0o640)
            if sys.platform != "win32":
                os.fchmod(fd, 0o640)
            os.close(fd)
            break
        except FileExistsError:
            nxt += 1

    # Prune oldest beyond max_files
    all_files = existing + [(nxt, cand)]
    if len(all_files) > max_files:
        for _idx, old_p in all_files[: len(all_files) - max_files]:
            try:
                old_p.unlink(missing_ok=True)
            except OSError:
                pass
    return cand


def _encode_bounded_line(record: Mapping[str, Any], max_bytes: int = MAX_LINE_BYTES) -> bytes:
    """Serialize one JSONL record guaranteed <= ``max_bytes`` UTF-8 bytes ending with ``\\n``."""
    raw = (json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    if len(raw) <= max_bytes:
        return raw
    # Truncate message/fields cleanly so output stays valid JSON <= max_bytes
    base: dict[str, Any] = {
        "ts_us": record.get("ts_us", int(time.time() * 1_000_000)),
        "level": record.get("level", "INFO"),
        "ev": record.get("ev", "log"),
        "truncated": True,
    }
    msg = str(record.get("msg", ""))
    overhead = len((json.dumps({**base, "msg": ""}, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
    budget = max(32, max_bytes - overhead - 64)
    # Trim UTF-8 bytes safely on char boundary
    trimmed = msg.encode("utf-8")[:budget].decode("utf-8", errors="ignore")
    base["msg"] = trimmed
    out = (json.dumps(base, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    if len(out) > max_bytes:
        # Worst-case fallback with minimal ASCII message
        base["msg"] = trimmed[: max(16, len(trimmed) // 2)]
        out = (json.dumps(base, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
    return out


class SegmentedJsonlSink:
    """Bounded async-safe segmented JSONL writer (``app-NNNNNNNN.jsonl``, max_seg+1 on start, §7.1)."""

    def __init__(
        self,
        log_dir: Path,
        *,
        redactor: SecretRedactor,
        seg_max_bytes: int = DEFAULT_SEG_MAX_BYTES,
        max_segments: int = DEFAULT_MAX_SEGMENTS,
        queue_max: int = DEFAULT_QUEUE_MAX,
        max_line_bytes: int = MAX_LINE_BYTES,
        start_thread: bool = True,
    ) -> None:
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        self.redactor = redactor
        self._seg_max_bytes = max(1024, int(seg_max_bytes))
        self._max_segments = max(1, int(max_segments))
        self._max_line_bytes = max(256, int(max_line_bytes))
        self._q: queue.Queue[bytes | None] = queue.Queue(maxsize=max(1, int(queue_max)))
        self._lock = threading.Lock()
        self.dropped_count: int = 0
        self.log_errors: int = 0
        self._last_drop_report_mono: float = 0.0
        self._pending_deletes: list[Path] = []
        self._seg_num: int = self._next_segment_number()
        self._seg_bytes: int = 0
        self._fd: int | None = None
        self._closed = False
        self._open_segment(self._seg_num)
        self._thread: threading.Thread | None = None
        if start_thread:
            self._thread = threading.Thread(target=self._writer_loop, name="qgw-logsink", daemon=True)
            self._thread.start()

    @property
    def current_segment_number(self) -> int:
        return self._seg_num

    @property
    def current_segment_path(self) -> Path:
        return self.log_dir / f"app-{self._seg_num:08d}.jsonl"

    def _list_segments(self) -> list[tuple[int, Path]]:
        out: list[tuple[int, Path]] = []
        for p in self.log_dir.iterdir():
            m = _APP_SEG_RE.fullmatch(p.name)
            if m is not None and p.is_file():
                out.append((int(m.group(1)), p))
        out.sort(key=lambda t: t[0])
        return out

    def _next_segment_number(self) -> int:
        segs = self._list_segments()
        return (segs[-1][0] + 1) if segs else 1

    def _open_segment(self, seg_num: int) -> None:
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None
        path = self.log_dir / f"app-{seg_num:08d}.jsonl"
        flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND
        if sys.platform == "win32":
            flags |= os.O_BINARY
        try:
            fd = os.open(path, flags, 0o640)
            if sys.platform != "win32":
                os.fchmod(fd, 0o640)
            self._fd = fd
            self._seg_num = seg_num
            self._seg_bytes = os.fstat(fd).st_size
        except OSError:
            self.log_errors += 1
        self._prune_old_segments()

    def _prune_old_segments(self) -> None:
        # Retry any previously failed deletes first (§7.1)
        still_pending: list[Path] = []
        for p in self._pending_deletes:
            try:
                p.unlink(missing_ok=True)
            except OSError:
                still_pending.append(p)
        self._pending_deletes = still_pending

        segs = self._list_segments()
        if len(segs) <= self._max_segments:
            return
        for _n, old_p in segs[: len(segs) - self._max_segments]:
            try:
                old_p.unlink(missing_ok=True)
            except OSError:
                if old_p not in self._pending_deletes:
                    self._pending_deletes.append(old_p)
                self.log_errors += 1

    def emit(
        self,
        *,
        level: str = "INFO",
        ev: str = "log",
        msg: str = "",
        fields: Mapping[str, Any] | None = None,
        ts_us: int | None = None,
    ) -> bool:
        """Enqueue a redacted JSONL record; never blocks trading hot path (drops & counts when queue full)."""
        if self._closed:
            return False
        rec: dict[str, Any] = {
            "ts_us": ts_us if ts_us is not None else int(time.time() * 1_000_000),
            "level": level,
            "ev": ev,
            "msg": self.redactor.redact_text(msg),
        }
        if fields:
            for k, v in fields.items():
                if k not in rec:
                    rec[str(k)] = self.redactor.redact_value(v)
        line = _encode_bounded_line(rec, self._max_line_bytes)
        try:
            self._q.put_nowait(line)
            return True
        except queue.Full:
            with self._lock:
                self.dropped_count += 1
            return False

    def emit_exception(self, exc_type: type[BaseException], exc_val: BaseException, exc_tb: Any) -> None:
        tb_text = "".join(traceback.format_exception(exc_type, exc_val, exc_tb))
        self.emit(level="ERROR", ev="exception", msg=tb_text)

    def _write_one(self, line: bytes) -> None:
        if self._fd is None:
            self._open_segment(self._seg_num)
        if self._fd is None:
            self.log_errors += 1
            return
        if self._seg_bytes > 0 and self._seg_bytes + len(line) > self._seg_max_bytes:
            self._open_segment(self._seg_num + 1)
            if self._fd is None:
                self.log_errors += 1
                return
        try:
            # Single os.write for lines <= 16 KiB (§7.1)
            n = os.write(self._fd, line)
            if n < len(line):
                view = memoryview(line)[n:]
                while view:
                    w = os.write(self._fd, view)
                    if w <= 0:
                        raise OSError("short write")
                    view = view[w:]
            self._seg_bytes += len(line)
        except OSError:
            self.log_errors += 1

    def _maybe_report_drops(self) -> None:
        now = time.monotonic()
        with self._lock:
            dropped = self.dropped_count
            if dropped <= 0 or (now - self._last_drop_report_mono) < DROP_REPORT_INTERVAL_S:
                return
            self._last_drop_report_mono = now
        line = _encode_bounded_line(
            {
                "ts_us": int(time.time() * 1_000_000),
                "level": "WARNING",
                "ev": "log_dropped",
                "msg": f"dropped {dropped} log records due to full queue",
                "dropped": dropped,
            },
            self._max_line_bytes,
        )
        self._write_one(line)

    def _writer_loop(self) -> None:
        while True:
            try:
                item = self._q.get(timeout=0.2)
            except queue.Empty:
                self._maybe_report_drops()
                continue
            if item is None:
                break
            self._write_one(item)
            self._maybe_report_drops()

    def flush(self, timeout_s: float = 2.0) -> None:
        """Drain queued records synchronously (safe even when writer thread is paused/stopped in tests)."""
        if self._thread is not None and self._thread.is_alive():
            deadline = time.monotonic() + timeout_s
            while not self._q.empty() and time.monotonic() < deadline:
                time.sleep(0.005)
        else:
            while True:
                try:
                    item = self._q.get_nowait()
                except queue.Empty:
                    break
                if item is not None:
                    self._write_one(item)
        if self._fd is not None:
            try:
                os.fsync(self._fd)
            except OSError:
                self.log_errors += 1

    def close(self, timeout_s: float = 2.0) -> None:
        if self._closed:
            return
        self._closed = True
        if self._thread is not None and self._thread.is_alive():
            try:
                self._q.put(None, timeout=0.5)
            except queue.Full:
                pass
            self._thread.join(timeout=timeout_s)
        else:
            self.flush(timeout_s=timeout_s)
        # Emit final drop summary if any occurred
        with self._lock:
            dropped = self.dropped_count
        if dropped > 0:
            self._write_one(
                _encode_bounded_line(
                    {
                        "ts_us": int(time.time() * 1_000_000),
                        "level": "WARNING",
                        "ev": "log_dropped",
                        "msg": f"total dropped log records: {dropped}",
                        "dropped": dropped,
                    },
                    self._max_line_bytes,
                )
            )
        if self._fd is not None:
            try:
                os.fsync(self._fd)
            except OSError:
                pass
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None


class SinkLogger:
    """Thin ``StrategyLogger`` adapter writing into ``SegmentedJsonlSink``."""

    def __init__(self, sink: SegmentedJsonlSink) -> None:
        self._sink = sink

    def debug(self, msg: str, **fields: Any) -> None:
        self._sink.emit(level="DEBUG", ev="strategy", msg=msg, fields=fields or None)

    def info(self, msg: str, **fields: Any) -> None:
        self._sink.emit(level="INFO", ev="strategy", msg=msg, fields=fields or None)

    def warning(self, msg: str, **fields: Any) -> None:
        self._sink.emit(level="WARNING", ev="strategy", msg=msg, fields=fields or None)

    def error(self, msg: str, **fields: Any) -> None:
        self._sink.emit(level="ERROR", ev="strategy", msg=msg, fields=fields or None)


__all__ = [
    "DEFAULT_MAX_SEGMENTS",
    "DEFAULT_QUEUE_MAX",
    "DEFAULT_SEG_MAX_BYTES",
    "MAX_LINE_BYTES",
    "ProcessLock",
    "ProcessLockError",
    "REDACTED",
    "RedactingTextStream",
    "SecretRedactor",
    "SegmentedJsonlSink",
    "SinkLogger",
    "atomic_replace_retry",
    "create_exclusive_stderr_file",
    "derived_key_forms",
    "ensure_private_dir",
    "install_step0_redaction",
    "write_status_json",
]
