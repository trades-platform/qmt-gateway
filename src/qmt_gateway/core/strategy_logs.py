"""Bounded, symlink/FIFO-safe strategy log reader and SSE follower (§7.1, B9).

Invariants:
- Runs all filesystem I/O on a dedicated 2-thread ``ThreadPoolExecutor`` (shut down in ``GatewayApp.stop()``).
- NEVER calls ``os.kill`` anywhere (status uses active northbound session > ``status.json`` > ``hb_us`` 35s > host).
- Strictly validates ``sid`` (``STRATEGY_ID_RE`` + known in ``strategy_configs`` incl. archived), filenames
  (``^app-\\d{8}\\.jsonl$``, ``^stderr-\\d{8}\\.log$``/``stderr.log``, ``status.json``), and cursors
  (``^\\d{1,8}:\\d{1,12}$`` -> invalid raises ``422 E_INVALID_PARAM``).
- POSIX opens directory segments with ``O_RDONLY | O_DIRECTORY | O_NOFOLLOW`` and leaf files with
  ``O_RDONLY | O_NOFOLLOW | O_NONBLOCK`` + ``stat.S_ISREG`` (eliminates TOCTOU symlinks and FIFO hangs).
- Windows checks ``FILE_ATTRIBUTE_REPARSE_POINT == 0`` on every path segment + ``realpath`` containment + ``S_ISREG``.
- Two-layer secret redaction via Gateway ``SecretRedactor`` (incl. ``QGW_WEB_TOKEN`` configured by ``web/__main__.py``).
- Segment numbers are sequence numbers, not dates: a segment may span days and a day may span segments. Days come
  from each app line's ``ts_us`` (binary search, never a full scan); stderr has no timestamps, so a whole file
  counts for the day it was last written.
- Forward-reads ONLY complete ``\\n``-terminated lines; backward scans capped at 256 KiB / 500 lines; response <= 1 MiB.
- SSE capped at 8 global / 2 per-sid (``429 E_BUSY``); slots released in ``try/finally``; ``begin_shutdown()``
  immediately wakes every SSE stream to emit ``event: end {reason: "server_stop"}``.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, replace
import datetime
import errno
import json
import logging
import os
from pathlib import Path
import re
import socket
import stat
import sys
from typing import Any, Literal
import unicodedata

from qmt_gateway.clock import Clock, SystemClock
from qmt_gateway.config import STRATEGY_ID_RE, GatewayConfig
from qmt_gateway.constants import E_BUSY, E_FORBIDDEN, E_INVALID_PARAM, E_NOT_FOUND
from qmt_gateway.core.strategy_registry import StrategyRegistry
from qmt_gateway.errors import GatewayError
from qmt_gateway.redaction import SecretRedactor

log = logging.getLogger("qmt_gateway.core.strategy_logs")

APP_SEG_RE = re.compile(r"^app-(\d{8})\.jsonl$")
STDERR_SEG_RE = re.compile(r"^stderr-(\d{8})\.log$")
CURSOR_RE = re.compile(r"^(\d{1,8}):(\d{1,12})$")
DAY_RE = re.compile(r"[0-9]{8}")

MAX_SCAN_BYTES = 256 * 1024  # 256 KiB per request / back-scan / lag cap
MAX_LINES_PER_REQ = 500
MAX_RESPONSE_BYTES = 1024 * 1024  # 1 MiB hard cap
MAX_STATUS_BYTES = 64 * 1024
MAX_REASON_CHARS = 500
MAX_SSE_GLOBAL = 8
MAX_SSE_PER_SID = 2
HB_STALE_US = 35_000_000  # 35s
SSE_POLL_INTERVAL_S = 1.0
_FILE_ATTRIBUTE_REPARSE_POINT = 0x0400
_CN_TZ = datetime.timezone(datetime.timedelta(hours=8))
_DAY_US = 86_400_000_000
_MAX_TS_US = 4_000_000_000_000_000  # year 2096; larger values are not microseconds
_PROBE_BYTES = 32 * 1024  # two lines of the longest length the writer produces, so one is always complete
_MAX_DAY_INDEXES = 256

LogStream = Literal["app", "stderr"]
LogDirection = Literal["backward", "forward"]

_LEVEL_RANK: dict[str, int] = {
    "DEBUG": 10,
    "INFO": 20,
    "WARNING": 30,
    "WARN": 30,
    "ERROR": 40,
    "CRITICAL": 50,
}


@dataclass(frozen=True, slots=True)
class LogEntry:
    seg: int
    offset: int
    next_offset: int
    stream: LogStream
    raw: str
    parsed: dict[str, Any] | None

    def to_dict(self) -> dict[str, Any]:
        if self.parsed is not None:
            out = dict(self.parsed)
            out.setdefault("cursor", f"{self.seg}:{self.next_offset}")
            return out
        return {
            "stream": self.stream,
            "msg": self.raw,
            "cursor": f"{self.seg}:{self.next_offset}",
        }


@dataclass(frozen=True, slots=True)
class LogPage:
    sid: str
    stream: LogStream
    items: list[dict[str, Any]]
    next_cursor: str | None
    prev_cursor: str | None
    has_more: bool
    truncated: bool
    available_days: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "sid": self.sid,
            "stream": self.stream,
            "items": self.items,
            "next_cursor": self.next_cursor,
            "prev_cursor": self.prev_cursor,
            "has_more": self.has_more,
            "truncated": self.truncated,
            "available_days": self.available_days,
        }


def parse_cursor(cursor: str | None) -> tuple[int, int] | None:
    if cursor is None or cursor == "":
        return None
    m = CURSOR_RE.match(cursor)
    if m is None:
        raise GatewayError(
            E_INVALID_PARAM,
            f"invalid log cursor {cursor!r}; expected '<seg>:<offset>'",
            data={"field": "cursor"},
        )
    return int(m.group(1)), int(m.group(2))


def parse_day(day: str | None) -> str | None:
    if day is None:
        return None
    try:
        if DAY_RE.fullmatch(day) is None:
            raise ValueError(day)
        datetime.date(int(day[:4]), int(day[4:6]), int(day[6:]))
    except ValueError:
        raise GatewayError(E_INVALID_PARAM, f"invalid day {day!r}; expected YYYYMMDD", data={"field": "day"}) from None
    return day


def _cn_day(ts_us: int) -> str:
    return datetime.datetime.fromtimestamp(ts_us // 1_000_000, _CN_TZ).strftime("%Y%m%d")


def _line_ts_us(raw: bytes) -> int | None:
    try:
        obj = json.loads(raw)
    except (ValueError, RecursionError):
        return None
    ts = obj.get("ts_us") if isinstance(obj, dict) else None
    return ts if type(ts) is int and 0 <= ts <= _MAX_TS_US else None


def _is_valid_filename(name: str, *, allow_status: bool = False) -> bool:
    if not name or "/" in name or "\\" in name or name in (".", ".."):
        return False
    if allow_status and name == "status.json":
        return True
    return bool(APP_SEG_RE.match(name) or STDERR_SEG_RE.match(name) or name == "stderr.log")


# ---------------------------------------------------------------------- Safe OS file helpers


def _check_win32_no_reparse(root: Path, rel_parts: tuple[str, ...]) -> Path:
    """Verify every path segment has ``FILE_ATTRIBUTE_REPARSE_POINT == 0`` and stays inside ``root``."""
    cur = root
    for part in rel_parts:
        cur = cur / part
        try:
            st = os.lstat(cur)
        except FileNotFoundError:
            raise FileNotFoundError(str(cur)) from None
        except PermissionError:
            raise
        except OSError:
            raise FileNotFoundError(str(cur)) from None
        attrs = getattr(st, "st_file_attributes", 0)
        if attrs & _FILE_ATTRIBUTE_REPARSE_POINT:
            raise FileNotFoundError(f"reparse point refused: {cur}")
    try:
        real_root = os.path.realpath(root)
        real_cur = os.path.realpath(cur)
        if os.path.commonpath([real_root, real_cur]) != real_root:
            raise FileNotFoundError(f"path escapes log root: {cur}")
    except (OSError, ValueError):
        raise FileNotFoundError(f"path check failed: {cur}") from None
    return cur


def _open_safe_dir_fd_posix(root: Path, sid: str) -> int:
    """Open ``<root>/<sid>`` with ``O_RDONLY | O_DIRECTORY | O_NOFOLLOW`` (refuses symlinks & non-dirs)."""
    dir_flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
    try:
        root_fd = os.open(root, dir_flags)
    except PermissionError:
        raise
    except OSError as exc:
        if exc.errno in (errno.EACCES, errno.EPERM):
            raise PermissionError(exc.errno, exc.strerror, str(root)) from exc
        raise FileNotFoundError(str(root)) from exc
    try:
        try:
            sid_fd = os.open(sid, dir_flags, dir_fd=root_fd)
        except PermissionError:
            raise
        except OSError as exc:
            if exc.errno in (errno.EACCES, errno.EPERM):
                raise PermissionError(exc.errno, exc.strerror, sid) from exc
            raise FileNotFoundError(sid) from exc
        return sid_fd
    finally:
        os.close(root_fd)


def _open_safe_file_posix(dir_fd: int, filename: str) -> tuple[int, os.stat_result]:
    """Open regular file inside ``dir_fd`` with ``O_RDONLY | O_NOFOLLOW | O_NONBLOCK`` and verify ``S_ISREG``."""
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        fd = os.open(filename, flags, dir_fd=dir_fd)
    except PermissionError:
        raise
    except OSError as exc:
        if exc.errno in (errno.EACCES, errno.EPERM):
            raise PermissionError(exc.errno, exc.strerror, filename) from exc
        raise FileNotFoundError(filename) from exc
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            os.close(fd)
            raise FileNotFoundError(f"non-regular file refused: {filename}")
        return fd, st
    except BaseException:
        try:
            os.close(fd)
        except OSError:
            pass
        raise


def _pread_all_fd(fd: int, offset: int, length: int) -> bytes:
    """Read up to ``length`` bytes starting at ``offset`` from ``fd`` without leaking the FD."""
    if length <= 0:
        return b""
    os.lseek(fd, offset, os.SEEK_SET)
    chunks: list[bytes] = []
    remaining = length
    while remaining > 0:
        chunk = os.read(fd, min(65536, remaining))
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def _safe_list_segments(root: Path, sid: str, stream: LogStream) -> list[tuple[int, str]]:
    """Return sorted ``[(seg_num, filename), ...]`` for ``stream`` using safe directory inspection."""
    if not root.exists():
        return []
    if sys.platform == "win32":
        try:
            sid_dir = _check_win32_no_reparse(root, (sid,))
        except FileNotFoundError:
            return []
        if not sid_dir.is_dir():
            return []
        try:
            names = os.listdir(sid_dir)
        except PermissionError:
            raise
        except OSError:
            return []
    else:
        try:
            sid_fd = _open_safe_dir_fd_posix(root, sid)
        except FileNotFoundError:
            return []
        try:
            names = os.listdir(sid_fd)
        finally:
            os.close(sid_fd)

    out: list[tuple[int, str]] = []
    for name in names:
        if stream == "app":
            m = APP_SEG_RE.match(name)
            if m is not None:
                out.append((int(m.group(1)), name))
        else:
            if name == "stderr.log":
                out.append((0, name))
            else:
                m = STDERR_SEG_RE.match(name)
                if m is not None:
                    out.append((int(m.group(1)), name))
    out.sort(key=lambda x: x[0])
    return out


def _safe_read_slice(
    root: Path,
    sid: str,
    filename: str,
    *,
    offset: int,
    max_bytes: int,
    from_end: bool = False,
) -> tuple[bytes, int, int, int]:
    """Safely read a byte slice of ``<root>/<sid>/<filename>``.

    Returns ``(data, actual_start_offset, file_size, inode)``.
    Raises ``FileNotFoundError`` for missing/symlink/FIFO/non-regular files, and ``PermissionError`` on EACCES.
    """
    if not _is_valid_filename(filename, allow_status=True):
        raise FileNotFoundError(f"disallowed filename: {filename}")

    if sys.platform == "win32":
        fpath = _check_win32_no_reparse(root, (sid, filename))
        st = os.lstat(fpath)
        if not stat.S_ISREG(st.st_mode):
            raise FileNotFoundError(f"non-regular file refused: {filename}")
        size = int(st.st_size)
        inode = int(st.st_ino)
        start = max(0, size - max_bytes) if from_end else max(0, min(offset, size))
        to_read = min(max_bytes, max(0, size - start))
        flags = os.O_RDONLY | os.O_BINARY
        fd = os.open(fpath, flags)
        try:
            st2 = os.fstat(fd)
            if not stat.S_ISREG(st2.st_mode):
                raise FileNotFoundError(f"non-regular file refused: {filename}")
            data = _pread_all_fd(fd, start, to_read)
        finally:
            os.close(fd)
        return data, start, size, inode

    sid_fd = _open_safe_dir_fd_posix(root, sid)
    try:
        fd, st = _open_safe_file_posix(sid_fd, filename)
        try:
            size = int(st.st_size)
            inode = int(st.st_ino)
            start = max(0, size - max_bytes) if from_end else max(0, min(offset, size))
            to_read = min(max_bytes, max(0, size - start))
            data = _pread_all_fd(fd, start, to_read)
            return data, start, size, inode
        finally:
            os.close(fd)
    finally:
        os.close(sid_fd)


def _safe_stat(root: Path, sid: str, filename: str) -> os.stat_result:
    """Stat a validated regular file, refusing symlinks/FIFOs."""
    if not _is_valid_filename(filename, allow_status=True):
        raise FileNotFoundError(filename)
    if sys.platform == "win32":
        fpath = _check_win32_no_reparse(root, (sid, filename))
        st = os.lstat(fpath)
        if not stat.S_ISREG(st.st_mode):
            raise FileNotFoundError(filename)
        return st
    sid_fd = _open_safe_dir_fd_posix(root, sid)
    try:
        fd, st = _open_safe_file_posix(sid_fd, filename)
        os.close(fd)
        return st
    finally:
        os.close(sid_fd)


def _safe_stat_file(root: Path, sid: str, filename: str) -> tuple[int, int]:
    """Return ``(size, inode)`` for a validated regular file."""
    st = _safe_stat(root, sid, filename)
    return int(st.st_size), int(st.st_ino)


def _first_line_from(
    root: Path, sid: str, filename: str, offset: int, end: int, *, since_us: int = 0, max_bytes: int = MAX_SCAN_BYTES
) -> tuple[int, int] | None:
    """``(line_start, ts_us)`` of the first line in ``[offset, end)`` stamped ``since_us`` or later.

    ``offset`` must be the start of a line.
    """
    limit = min(end, offset + max_bytes)
    while offset < limit:
        data, _start, _size, _ino = _safe_read_slice(
            root, sid, filename, offset=offset, max_bytes=min(_PROBE_BYTES, end - offset)
        )
        cut = data.rfind(b"\n") + 1
        if cut == 0:
            return None
        pos = offset
        for line in data[: cut - 1].split(b"\n"):
            ts = _line_ts_us(line)
            if ts is not None and ts >= since_us:
                return pos, ts
            pos += len(line) + 1
        offset += cut
    return None


def _find_since(root: Path, sid: str, filename: str, lo: int, end: int, since_us: int) -> tuple[int, int] | None:
    """Like :func:`_first_line_from` by binary search; relies on lines being appended in time order."""
    hi = end
    while hi - lo > _PROBE_BYTES:
        mid = (lo + hi) // 2
        data, _start, _size, _ino = _safe_read_slice(root, sid, filename, offset=mid, max_bytes=_PROBE_BYTES)
        nl = data.find(b"\n") + 1
        got = _first_line_from(root, sid, filename, mid + nl, hi, max_bytes=1) if nl else None
        if got is not None and got[1] < since_us:
            lo = got[0]
        else:
            hi = mid
    return _first_line_from(root, sid, filename, lo, end, since_us=since_us)


def _app_day_starts(root: Path, sid: str, filename: str, size: int) -> list[tuple[str, int]]:
    """``[(day, offset of its first line), ...]`` in time order for one app segment."""
    out: list[tuple[str, int]] = []
    got = _first_line_from(root, sid, filename, 0, size)
    while got is not None:
        offset, ts = got
        out.append((_cn_day(ts), offset if out else 0))
        # The next Beijing midnight; days without lines are skipped, not probed one by one.
        midnight = ((ts + 8 * 3_600_000_000) // _DAY_US + 1) * _DAY_US - 8 * 3_600_000_000
        got = _find_since(root, sid, filename, offset, size, midnight)
    return out


# ---------------------------------------------------------------------- Exit reason of a finished run


def clean_reason(text: str, *, max_chars: int = MAX_REASON_CHARS) -> str:
    """One bounded line without control, bidi or surrogate characters."""
    line = " ".join("".join(" " if unicodedata.category(c)[0] == "C" else c for c in text).split())
    return line if len(line) <= max_chars else line[: max_chars - 1] + "…"


def read_exit_reason(
    log_root: Path,
    sid: str,
    *,
    run_id: str,
    exit_code: int,
    redactor: SecretRedactor | None = None,
) -> str | None:
    """Reason that run ``run_id`` left in ``status.json``, or ``None``.

    The file is written by the strategy and kept per strategy, not per run: it only counts when it describes this
    run and this exit code, and its text is untrusted.
    """
    try:
        data, _start, size, _ino = _safe_read_slice(log_root, sid, "status.json", offset=0, max_bytes=MAX_STATUS_BYTES)
        if size > MAX_STATUS_BYTES:
            return None
        doc = json.loads(data)
    except (OSError, ValueError, RecursionError):
        return None
    if not isinstance(doc, dict):
        return None
    if (doc.get("run_id"), doc.get("state"), doc.get("exit_code")) != (run_id, "exited", exit_code):
        return None
    reason = doc.get("exit_reason")
    if not isinstance(reason, str):
        return None
    return clean_reason(redactor.redact_text(reason) if redactor is not None else reason) or None


# ---------------------------------------------------------------------- Reader class


class StrategyLogReader:
    """Isolated 2-thread bounded reader + SSE slot manager for strategy logs & ``status.json``."""

    def __init__(
        self,
        config: GatewayConfig,
        registry: StrategyRegistry,
        redactor: SecretRedactor,
        *,
        log_root: Path | None,
        clock: Clock | None = None,
    ) -> None:
        self.config = config
        self._log_root = log_root
        self.registry = registry
        self.redactor = redactor
        self._clock = clock or SystemClock()
        self._executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="qgw-strat-logs")
        self._shutting_down = False
        self._sse_global = 0
        self._sse_per_sid: dict[str, int] = {}
        self._shutdown_waiters: set[asyncio.Event] = set()
        self._session_probe: Callable[[str], bool] | None = None
        self._hostname = socket.gethostname()
        self._day_starts: dict[tuple[str, str], tuple[int, int, list[tuple[str, int]]]] = {}

    def bind_session_probe(self, probe: Callable[[str], bool]) -> None:
        """Bind active northbound session check (``sid -> bool``) so ``/status`` never uses ``os.kill``."""
        self._session_probe = probe

    def configure_extra_secrets(self, extra_secrets: Iterable[str]) -> None:
        """Register additional secrets (e.g. ``QGW_WEB_TOKEN`` from ``web/__main__.py``) into the redactor."""
        items = [s for s in extra_secrets if s]
        if items:
            self.redactor.add_secrets(items)

    def _validate_sid(self, sid: str) -> None:
        if not STRATEGY_ID_RE.match(sid) or sid not in self.registry.generation.strategies:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")

    def begin_shutdown(self) -> None:
        """Broadcast ``server_stop`` to every active SSE log stream before uvicorn drains (§7.1)."""
        self._shutting_down = True
        for ev in list(self._shutdown_waiters):
            ev.set()

    def close(self) -> None:
        """Explicitly shut down the dedicated 2-thread executor (called from ``GatewayApp.stop()``)."""
        self.begin_shutdown()
        self._executor.shutdown(wait=False)

    # ------------------------------------------------------------------ Line decoding & redaction

    def _decode_and_redact(
        self,
        *,
        seg: int,
        offset: int,
        next_offset: int,
        stream: LogStream,
        raw_line: bytes,
        min_level_rank: int | None,
    ) -> LogEntry | None:
        text = raw_line.rstrip(b"\r\n").decode("utf-8", errors="replace")
        redacted_text = self.redactor.redact_text(text)
        parsed: dict[str, Any] | None = None
        if stream == "app":
            try:
                obj = json.loads(redacted_text)
                if isinstance(obj, dict):
                    parsed = self.redactor.redact_value(obj)
            except ValueError:
                parsed = None
            if min_level_rank is not None:
                lvl = str((parsed or {}).get("level", "")).upper()
                if _LEVEL_RANK.get(lvl, 0) < min_level_rank:
                    return None
        return LogEntry(
            seg=seg,
            offset=offset,
            next_offset=next_offset,
            stream=stream,
            raw=redacted_text,
            parsed=parsed,
        )

    @staticmethod
    def _parse_complete_lines(
        data: bytes, base_offset: int, *, drop_leading_partial: bool
    ) -> list[tuple[int, int, bytes]]:
        """Extract complete ``\\n``-terminated lines as ``(line_start, line_end, raw_bytes)``."""
        if not data:
            return []
        start = 0
        if drop_leading_partial and base_offset > 0:
            nl = data.find(b"\n")
            if nl < 0:
                return []
            start = nl + 1
        out: list[tuple[int, int, bytes]] = []
        pos = start
        n = len(data)
        while pos < n:
            nl = data.find(b"\n", pos)
            if nl < 0:
                break  # Incomplete trailing line — NEVER emit!
            end = nl + 1
            out.append((base_offset + pos, base_offset + end, data[pos:end]))
            pos = end
        return out

    # ------------------------------------------------------------------ Synchronous page reader (runs in executor)

    def _segment_days(self, root: Path, sid: str, stream: LogStream, filename: str) -> list[tuple[str, int]]:
        """``[(day, start offset), ...]`` of one segment, remembered until the file changes."""
        st = _safe_stat(root, sid, filename)
        size, inode = int(st.st_size), int(st.st_ino)
        if size == 0:
            return []
        if stream == "stderr":
            return [(_cn_day(int(st.st_mtime) * 1_000_000), 0)]
        key = (sid, filename)
        known = self._day_starts.get(key)
        if known is not None and known[:2] == (size, inode):
            return known[2]
        days = _app_day_starts(root, sid, filename, size)
        if len(self._day_starts) >= _MAX_DAY_INDEXES:
            self._day_starts.clear()
        self._day_starts[key] = (size, inode, days)
        return days

    def _read_page_sync(
        self,
        sid: str,
        *,
        stream: LogStream,
        cursor_pair: tuple[int, int] | None,
        direction: LogDirection,
        limit: int,
        min_level_rank: int | None,
        day: str | None,
    ) -> LogPage:
        root = self._log_root
        if root is None:
            return LogPage(sid, stream, [], next_cursor=None, prev_cursor=None, has_more=False, truncated=False)
        segs = _safe_list_segments(root, sid, stream)
        available: set[str] = set()
        bounds: dict[int, tuple[int, int | None]] = {}
        for snum, fname in segs:
            try:
                days = self._segment_days(root, sid, stream, fname)
            except FileNotFoundError:
                continue
            except PermissionError:
                # Without a day the unreadable file only matters if the page reaches it.
                if day is not None:
                    raise
                continue
            for i, (d, start) in enumerate(days):
                available.add(d)
                if d == day:
                    bounds[snum] = (start, days[i + 1][1] if i + 1 < len(days) else None)
        page = self._read_segments_sync(
            root,
            sid,
            segs=segs if day is None else [seg for seg in segs if seg[0] in bounds],
            bounds=bounds,
            stream=stream,
            cursor_pair=cursor_pair,
            direction=direction,
            limit=limit,
            min_level_rank=min_level_rank,
        )
        return replace(page, available_days=sorted(available, reverse=True))

    def _read_segments_sync(
        self,
        root: Path,
        sid: str,
        *,
        segs: list[tuple[int, str]],
        bounds: Mapping[int, tuple[int, int | None]],
        stream: LogStream,
        cursor_pair: tuple[int, int] | None,
        direction: LogDirection,
        limit: int,
        min_level_rank: int | None,
    ) -> LogPage:
        """Read one page from ``segs``; ``bounds`` limits a segment to ``[start, end)``, both at line starts."""
        if not segs:
            return LogPage(
                sid=sid,
                stream=stream,
                items=[],
                next_cursor=None,
                prev_cursor=None,
                has_more=False,
                truncated=False,
            )

        def bounds_of(seg: int, size: int) -> tuple[int, int]:
            lo, hi = bounds.get(seg, (0, None))
            return lo, size if hi is None else min(hi, size)

        eff_limit = max(1, min(limit, MAX_LINES_PER_REQ))
        bytes_scanned = 0
        resp_bytes = 0
        truncated = False
        has_more = False
        collected: list[LogEntry] = []

        if direction == "forward":
            if cursor_pair is None:
                start_idx = 0
                start_off = 0
            else:
                c_seg, c_off = cursor_pair
                start_idx = 0
                start_off = c_off
                found_exact = False
                for i, (snum, _) in enumerate(segs):
                    if snum == c_seg:
                        start_idx = i
                        found_exact = True
                        break
                    if snum > c_seg:
                        start_idx = i
                        start_off = 0
                        found_exact = True
                        break
                if not found_exact:
                    last_seg, last_fn = segs[-1]
                    try:
                        last_sz, _ = _safe_stat_file(root, sid, last_fn)
                    except FileNotFoundError:
                        last_sz = 0
                    last_sz = bounds_of(last_seg, last_sz)[1]
                    return LogPage(
                        sid=sid,
                        stream=stream,
                        items=[],
                        next_cursor=f"{last_seg}:{last_sz}",
                        prev_cursor=None,
                        has_more=False,
                        truncated=False,
                    )

            cur_seg = segs[start_idx][0]
            cur_off = start_off
            for idx in range(start_idx, len(segs)):
                snum, fname = segs[idx]
                lo, hi = bounds.get(snum, (0, None))
                off = max(lo, start_off) if idx == start_idx else lo
                budget = MAX_SCAN_BYTES - bytes_scanned
                if budget <= 0:
                    has_more = True
                    truncated = True
                    break
                try:
                    data, actual_start, fsize, _ino = _safe_read_slice(
                        root,
                        sid,
                        fname,
                        offset=off,
                        max_bytes=budget if hi is None else max(0, min(budget, hi - off)),
                        from_end=False,
                    )
                except FileNotFoundError:
                    continue
                fsize = bounds_of(snum, fsize)[1]
                bytes_scanned += len(data)
                lines = self._parse_complete_lines(data, actual_start, drop_leading_partial=False)
                cur_seg = snum
                cur_off = actual_start
                # B9 R2 N5: ONLY split an oversized line when a FULL 256 KiB window had zero newlines!
                # When earlier segments already consumed part of the 256 KiB budget, stop cleanly at actual_start
                # so the next request gets a full 256 KiB budget and returns this line intact.
                if not lines and data:
                    if budget == MAX_SCAN_BYTES and len(data) >= MAX_SCAN_BYTES:
                        lend = actual_start + len(data)
                        entry = self._decode_and_redact(
                            seg=snum,
                            offset=actual_start,
                            next_offset=lend,
                            stream=stream,
                            raw_line=data[:16384],
                            min_level_rank=min_level_rank,
                        )
                        cur_off = lend
                        truncated = True
                        has_more = (lend < fsize) or (idx + 1 < len(segs))
                        if entry is not None:
                            collected.append(entry)
                        break
                    if actual_start + len(data) < fsize:
                        has_more = True
                        truncated = True
                        break
                for lstart, lend, raw_b in lines:
                    entry = self._decode_and_redact(
                        seg=snum,
                        offset=lstart,
                        next_offset=lend,
                        stream=stream,
                        raw_line=raw_b,
                        min_level_rank=min_level_rank,
                    )
                    cur_off = lend
                    if entry is None:
                        continue
                    item_dict = entry.to_dict()
                    est = len(json.dumps(item_dict, ensure_ascii=False).encode("utf-8")) + 2
                    if collected and resp_bytes + est > MAX_RESPONSE_BYTES:
                        has_more = True
                        truncated = True
                        cur_off = lstart
                        break
                    collected.append(entry)
                    resp_bytes += est
                    if len(collected) >= eff_limit:
                        has_more = (lend < fsize) or (idx + 1 < len(segs))
                        break
                if len(collected) >= eff_limit or truncated:
                    break
                if actual_start + len(data) < fsize:
                    has_more = True
                    truncated = True
                    break
            next_cur = f"{cur_seg}:{cur_off}"
            prev_cur = f"{collected[0].seg}:{collected[0].offset}" if collected else next_cur
            return LogPage(
                sid=sid,
                stream=stream,
                items=[e.to_dict() for e in collected],
                next_cursor=next_cur,
                prev_cursor=prev_cur,
                has_more=has_more,
                truncated=truncated,
            )

        # direction == "backward": scan at most MAX_SCAN_BYTES total ending at cursor (or tail)
        if cursor_pair is None:
            end_idx = len(segs) - 1
            end_off: int | None = None
        else:
            c_seg, c_off = cursor_pair
            end_idx = -1
            end_off = c_off
            for i in range(len(segs) - 1, -1, -1):
                if segs[i][0] == c_seg:
                    end_idx = i
                    break
                if segs[i][0] < c_seg:
                    end_idx = i
                    end_off = None
                    break
            if end_idx < 0:
                return LogPage(
                    sid=sid,
                    stream=stream,
                    items=[],
                    next_cursor=None,
                    prev_cursor=None,
                    has_more=False,
                    truncated=False,
                )

        rev_collected: list[LogEntry] = []
        tail_cursor: str | None = None
        oldest_seg = segs[end_idx][0]
        oldest_off = 0

        for idx in range(end_idx, -1, -1):
            snum, fname = segs[idx]
            budget = MAX_SCAN_BYTES - bytes_scanned
            if budget <= 0:
                has_more = True
                truncated = True
                break
            try:
                fsize, _ino = _safe_stat_file(root, sid, fname)
            except FileNotFoundError:
                continue
            lo, fsize = bounds_of(snum, fsize)
            stop_at = fsize if (idx != end_idx or end_off is None) else max(lo, min(end_off, fsize))
            if tail_cursor is None:
                tail_cursor = f"{snum}:{stop_at}"
            read_start = max(lo, stop_at - budget)
            read_len = stop_at - read_start
            if read_len <= 0:
                oldest_seg = snum
                oldest_off = lo
                continue
            try:
                data, actual_start, _sz, _ino2 = _safe_read_slice(
                    root, sid, fname, offset=read_start, max_bytes=read_len, from_end=False
                )
            except FileNotFoundError:
                continue
            bytes_scanned += len(data)
            lines = self._parse_complete_lines(data, actual_start, drop_leading_partial=(actual_start > lo))
            oldest_seg = snum
            oldest_off = actual_start
            hit_limit = False
            for lstart, lend, raw_b in reversed(lines):
                entry = self._decode_and_redact(
                    seg=snum,
                    offset=lstart,
                    next_offset=lend,
                    stream=stream,
                    raw_line=raw_b,
                    min_level_rank=min_level_rank,
                )
                if entry is None:
                    continue
                item_dict = entry.to_dict()
                est = len(json.dumps(item_dict, ensure_ascii=False).encode("utf-8")) + 2
                if rev_collected and resp_bytes + est > MAX_RESPONSE_BYTES:
                    has_more = True
                    truncated = True
                    oldest_off = lend
                    hit_limit = True
                    break
                rev_collected.append(entry)
                resp_bytes += est
                oldest_off = lstart
                if len(rev_collected) >= eff_limit:
                    has_more = (lstart > lo) or (idx > 0)
                    hit_limit = True
                    break
            if hit_limit:
                break
            if actual_start > lo:
                has_more = True
                truncated = True
                break

        rev_collected.reverse()
        items = [e.to_dict() for e in rev_collected]
        next_cur_b: str | None = (
            f"{rev_collected[-1].seg}:{rev_collected[-1].next_offset}" if rev_collected else tail_cursor
        )
        prev_cur_b = (
            f"{rev_collected[0].seg}:{rev_collected[0].offset}" if rev_collected else f"{oldest_seg}:{oldest_off}"
        )
        return LogPage(
            sid=sid,
            stream=stream,
            items=items,
            next_cursor=next_cur_b,
            prev_cursor=prev_cur_b,
            has_more=has_more,
            truncated=truncated,
        )

    # ------------------------------------------------------------------ Public async API

    async def read_logs(
        self,
        sid: str,
        *,
        stream: LogStream = "app",
        cursor: str | None = None,
        direction: LogDirection = "backward",
        limit: int = 200,
        level: str | None = None,
        day: str | None = None,
    ) -> LogPage:
        """One page of log lines; ``day`` (``YYYYMMDD``, Beijing time) keeps paging inside that day."""
        self._validate_sid(sid)
        if stream not in ("app", "stderr"):
            raise GatewayError(E_INVALID_PARAM, f"invalid log stream: {stream!r}", data={"field": "stream"})
        if direction not in ("backward", "forward"):
            raise GatewayError(E_INVALID_PARAM, f"invalid direction: {direction!r}", data={"field": "direction"})
        cursor_pair = parse_cursor(cursor)
        parse_day(day)
        min_rank: int | None = None
        if level is not None and level.strip():
            lvl_u = level.strip().upper()
            if lvl_u not in _LEVEL_RANK:
                raise GatewayError(E_INVALID_PARAM, f"invalid level filter: {level!r}", data={"field": "level"})
            min_rank = _LEVEL_RANK[lvl_u]

        loop = asyncio.get_running_loop()
        try:
            return await loop.run_in_executor(
                self._executor,
                lambda: self._read_page_sync(
                    sid,
                    stream=stream,
                    cursor_pair=cursor_pair,
                    direction=direction,
                    limit=limit,
                    min_level_rank=min_rank,
                    day=day,
                ),
            )
        except PermissionError as exc:
            raise GatewayError(E_FORBIDDEN, f"permission denied reading logs for {sid}") from exc
        except FileNotFoundError as exc:
            raise GatewayError(E_NOT_FOUND, f"log file not found for {sid}") from exc

    def _read_status_json_sync(self, sid: str) -> tuple[dict[str, Any] | None, str]:
        """Return ``(parsed_status_dict | None, logs_status)`` where ``logs_status`` is
        ``'ok' | 'missing' | 'permission_denied' | 'corrupt'``."""
        root = self._log_root
        if root is None:
            return None, "missing"
        try:
            data, _start, _size, _ino = _safe_read_slice(
                root, sid, "status.json", offset=0, max_bytes=MAX_STATUS_BYTES, from_end=False
            )
        except PermissionError:
            return None, "permission_denied"
        except FileNotFoundError:
            return None, "missing"
        try:
            obj = json.loads(data.decode("utf-8", errors="replace"))
        except ValueError:
            return None, "corrupt"
        if not isinstance(obj, dict):
            return None, "corrupt"
        return self.redactor.redact_value(obj), "ok"

    async def read_status(self, sid: str) -> dict[str, Any]:
        """Read strategy host status WITHOUT calling ``os.kill`` (§7.1).

        Priority: active northbound session > ``status.json.state == 'exited'`` > ``hb_us <= 35s`` > ``stale``.
        Permission denied returns ``logs_status='permission_denied'`` (HTTP 200, never 403!).
        """
        self._validate_sid(sid)
        loop = asyncio.get_running_loop()
        status_doc, logs_status = await loop.run_in_executor(self._executor, self._read_status_json_sync, sid)
        connected = bool(self._session_probe(sid)) if self._session_probe is not None else False
        now_us = self._clock.now_us()

        derived_state = "unknown"
        remote_status: str | None = None
        if status_doc is not None:
            doc_host = status_doc.get("host")
            if isinstance(doc_host, str) and doc_host and doc_host != self._hostname:
                remote_status = "remote-mounted"

        if connected:
            derived_state = "running"
        elif status_doc is not None:
            raw_state = str(status_doc.get("state", ""))
            hb_us = status_doc.get("hb_us")
            if raw_state == "exited":
                derived_state = "exited"
            elif isinstance(hb_us, (int, float)) and (now_us - int(hb_us)) <= HB_STALE_US:
                derived_state = "running"
            else:
                derived_state = "stale"
        else:
            if logs_status == "missing":
                derived_state = "stopped"
                remote_status = None

        return {
            "sid": sid,
            "connected": connected,
            "derived_state": derived_state,
            "logs_status": logs_status,
            "remote_status": remote_status,
            "status_file": status_doc,
        }

    # ------------------------------------------------------------------ SSE slot reservation & follow loop

    def _acquire_sse_slot(self, sid: str) -> None:
        if self._shutting_down:
            raise GatewayError(E_BUSY, "server is shutting down", data={"reason": "server_stop"})
        if self._sse_global >= MAX_SSE_GLOBAL:
            raise GatewayError(
                E_BUSY,
                f"global SSE log stream limit ({MAX_SSE_GLOBAL}) exceeded",
                data={"reason": "sse_global_limit", "limit": MAX_SSE_GLOBAL},
            )
        cur_sid = self._sse_per_sid.get(sid, 0)
        if cur_sid >= MAX_SSE_PER_SID:
            raise GatewayError(
                E_BUSY,
                f"per-strategy SSE log stream limit ({MAX_SSE_PER_SID}) exceeded for {sid}",
                data={"reason": "sse_sid_limit", "limit": MAX_SSE_PER_SID},
            )
        self._sse_global += 1
        self._sse_per_sid[sid] = cur_sid + 1

    def _release_sse_slot(self, sid: str) -> None:
        self._sse_global = max(0, self._sse_global - 1)
        cur = self._sse_per_sid.get(sid, 0) - 1
        if cur <= 0:
            self._sse_per_sid.pop(sid, None)
        else:
            self._sse_per_sid[sid] = cur

    def _poll_follow_sync(
        self,
        sid: str,
        *,
        stream: LogStream,
        cur_seg: int | None,
        cur_off: int,
        cur_inode: int | None,
        min_level_rank: int | None,
    ) -> tuple[list[tuple[str, Any]], int | None, int, int | None]:
        """Single 1 Hz poll step run in the 2-thread executor."""
        root = self._log_root
        segs = _safe_list_segments(root, sid, stream) if root is not None else []
        if root is None or not segs:
            return [], cur_seg, cur_off, cur_inode

        events: list[tuple[str, Any]] = []
        seg_map = dict(segs)
        last_seg, last_fn = segs[-1]

        # First poll with no cursor: start at tail
        if cur_seg is None:
            try:
                sz, ino = _safe_stat_file(root, sid, last_fn)
                return [], last_seg, sz, ino
            except FileNotFoundError:
                return [], None, 0, None

        # Detect vanished segment or lag > MAX_SCAN_BYTES
        if cur_seg not in seg_map:
            try:
                sz, ino = _safe_stat_file(root, sid, last_fn)
            except FileNotFoundError:
                return [], cur_seg, cur_off, cur_inode
            events.append(("gap", {"reason": "segment_rotated", "cursor": f"{last_seg}:{sz}"}))
            return events, last_seg, sz, ino

        # Compute total lag across [cur_seg .. last_seg]
        cur_idx = next(i for i, (s, _) in enumerate(segs) if s == cur_seg)
        total_lag = 0
        # Check shrink / inode change on current segment (critical for stderr!)
        try:
            cur_sz, ino_now = _safe_stat_file(root, sid, seg_map[cur_seg])
        except FileNotFoundError:
            try:
                sz, ino = _safe_stat_file(root, sid, last_fn)
            except FileNotFoundError:
                return [], cur_seg, cur_off, cur_inode
            events.append(("gap", {"reason": "segment_vanished", "cursor": f"{last_seg}:{sz}"}))
            return events, last_seg, sz, ino

        if (cur_inode is not None and ino_now != cur_inode) or cur_sz < cur_off:
            events.append(("gap", {"reason": "file_replaced_or_truncated", "cursor": f"{cur_seg}:{cur_sz}"}))
            return events, cur_seg, cur_sz, ino_now

        total_lag += max(0, cur_sz - cur_off)
        for i in range(cur_idx + 1, len(segs)):
            try:
                s_sz, _ = _safe_stat_file(root, sid, segs[i][1])
                total_lag += s_sz
            except FileNotFoundError:
                pass

        if total_lag > MAX_SCAN_BYTES:
            try:
                sz, ino = _safe_stat_file(root, sid, last_fn)
            except FileNotFoundError:
                return [], cur_seg, cur_off, cur_inode
            events.append(("gap", {"reason": "lag_exceeded", "lag_bytes": total_lag, "cursor": f"{last_seg}:{sz}"}))
            return events, last_seg, sz, ino

        # Read forward from cur_idx through last_seg
        bytes_budget = MAX_SCAN_BYTES
        lines_emitted = 0
        new_seg = cur_seg
        new_off = cur_off
        new_ino: int | None = ino_now

        for i in range(cur_idx, len(segs)):
            snum, fname = segs[i]
            if i > cur_idx:
                events.append(("seg", {"seg": snum, "stream": stream}))
                off = 0
            else:
                off = cur_off
            if bytes_budget <= 0:
                break
            try:
                data, actual_start, _fsize, ino_read = _safe_read_slice(
                    root, sid, fname, offset=off, max_bytes=bytes_budget, from_end=False
                )
            except FileNotFoundError:
                continue
            bytes_budget -= len(data)
            new_seg = snum
            new_ino = ino_read
            new_off = actual_start
            for lstart, lend, raw_b in self._parse_complete_lines(data, actual_start, drop_leading_partial=False):
                new_off = lend
                entry = self._decode_and_redact(
                    seg=snum,
                    offset=lstart,
                    next_offset=lend,
                    stream=stream,
                    raw_line=raw_b,
                    min_level_rank=min_level_rank,
                )
                if entry is not None:
                    events.append(("log", entry.to_dict()))
                    lines_emitted += 1
                    if lines_emitted >= MAX_LINES_PER_REQ:
                        return events, new_seg, new_off, new_ino
        return events, new_seg, new_off, new_ino

    def open_log_stream(
        self,
        sid: str,
        *,
        stream: LogStream = "app",
        cursor: str | None = None,
        level: str | None = None,
        poll_interval_s: float = SSE_POLL_INTERVAL_S,
    ) -> AsyncIterator[tuple[str, Any]]:
        """Validate args and reserve an SSE slot synchronously BEFORE returning the async event iterator.

        Raising ``422`` / ``404`` / ``429`` synchronously ensures HTTP endpoints return proper error envelopes
        instead of a 200 SSE stream.
        """
        self._validate_sid(sid)
        if stream not in ("app", "stderr"):
            raise GatewayError(E_INVALID_PARAM, f"invalid log stream: {stream!r}", data={"field": "stream"})
        cursor_pair = parse_cursor(cursor)
        min_rank: int | None = None
        if level is not None and level.strip():
            lvl_u = level.strip().upper()
            if lvl_u not in _LEVEL_RANK:
                raise GatewayError(E_INVALID_PARAM, f"invalid level filter: {level!r}", data={"field": "level"})
            min_rank = _LEVEL_RANK[lvl_u]

        self._acquire_sse_slot(sid)
        released = False

        def _release_once() -> None:
            nonlocal released
            if not released:
                released = True
                self._release_sse_slot(sid)

        return _ManagedLogStream(
            self._stream_events(
                sid,
                stream=stream,
                cursor_pair=cursor_pair,
                min_level_rank=min_rank,
                poll_interval_s=max(0.05, float(poll_interval_s)),
                release_fn=_release_once,
            ),
            release_fn=_release_once,
        )

    async def _stream_events(
        self,
        sid: str,
        *,
        stream: LogStream,
        cursor_pair: tuple[int, int] | None,
        min_level_rank: int | None,
        poll_interval_s: float,
        release_fn: Callable[[], None],
    ) -> AsyncIterator[tuple[str, Any]]:
        ev = asyncio.Event()
        self._shutdown_waiters.add(ev)
        cur_seg: int | None = cursor_pair[0] if cursor_pair is not None else None
        cur_off: int = cursor_pair[1] if cursor_pair is not None else 0
        cur_ino: int | None = None
        loop = asyncio.get_running_loop()
        try:
            while True:
                if self._shutting_down:
                    yield ("end", {"reason": "server_stop"})
                    return
                try:
                    batch, cur_seg, cur_off, cur_ino = await loop.run_in_executor(
                        self._executor,
                        lambda: self._poll_follow_sync(
                            sid,
                            stream=stream,
                            cur_seg=cur_seg,
                            cur_off=cur_off,
                            cur_inode=cur_ino,
                            min_level_rank=min_level_rank,
                        ),
                    )
                except PermissionError:
                    yield ("end", {"reason": "permission_denied"})
                    return
                for name, payload in batch:
                    yield (name, payload)
                if self._shutting_down:
                    yield ("end", {"reason": "server_stop"})
                    return
                try:
                    await asyncio.wait_for(ev.wait(), timeout=poll_interval_s)
                    if self._shutting_down:
                        yield ("end", {"reason": "server_stop"})
                        return
                except TimeoutError:
                    continue
        finally:
            self._shutdown_waiters.discard(ev)
            release_fn()


class _ManagedLogStream(AsyncIterator[tuple[str, Any]]):
    """AsyncIterator wrapper whose ``release()``/``aclose()`` releases the SSE slot even if never iterated (B9-05)."""

    __slots__ = ("_inner", "_release_fn")

    def __init__(self, inner: AsyncIterator[tuple[str, Any]], *, release_fn: Callable[[], None]) -> None:
        self._inner = inner
        self._release_fn = release_fn

    def __aiter__(self) -> _ManagedLogStream:
        return self

    async def __anext__(self) -> tuple[str, Any]:
        return await self._inner.__anext__()

    def release(self) -> None:
        """Idempotently release the reserved SSE slot (safe even if ``__anext__`` was never called)."""
        self._release_fn()

    async def aclose(self) -> None:
        try:
            ac = getattr(self._inner, "aclose", None)
            if callable(ac):
                await ac()
        finally:
            self._release_fn()


__all__ = [
    "APP_SEG_RE",
    "CURSOR_RE",
    "HB_STALE_US",
    "MAX_LINES_PER_REQ",
    "MAX_RESPONSE_BYTES",
    "MAX_SCAN_BYTES",
    "MAX_SSE_GLOBAL",
    "MAX_SSE_PER_SID",
    "STDERR_SEG_RE",
    "LogDirection",
    "LogEntry",
    "LogPage",
    "LogStream",
    "StrategyLogReader",
    "parse_cursor",
    "parse_day",
]
