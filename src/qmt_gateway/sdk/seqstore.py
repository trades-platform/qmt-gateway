"""Per-account cursor store (design D21 "游标存储"), file format v1::

    {"v": 1, "strategy_id": "...", "gateway_id": "...", "observe_all": false, "latest_epoch": "db-...",
     "accounts": {"<acc>": {"epoch": "db-...", "seq": 1203}}}

* Every account cursor is stored together with the epoch it belongs to; ``latest_epoch`` is the epoch of the last
  verified ``hello_ack``. A record whose epoch differs from ``latest_epoch`` is sent as ``-2`` on the next ``hello``.
* Writes are serialized by one ``asyncio.Lock`` (single writer) and run in a worker thread: unique temp file
  ``<path>.tmp-<pid>-<n>`` created with ``O_CREAT|O_EXCL`` (0600) → write → flush → ``fsync`` → ``os.replace`` →
  (POSIX) ``fsync`` of the directory. On Windows ``os.replace`` fails while anyone holds ``<path>`` open without
  ``FILE_SHARE_DELETE`` (a plain ``open()`` reader, an antivirus or indexer scan): that transient sharing conflict
  (``WinError`` 5/32) is retried with a short bounded backoff (about 1 s in total) before it counts as a write
  failure. The writer lock is held until the thread really finished, also when the
  writing coroutine is cancelled, so a late ``os.replace`` of an older snapshot can never overwrite a newer one.
  Any write failure marks the store failed (the client fails closed).
* ``<path>.lock`` is held exclusively from ``open()`` to ``close()``: ``fcntl.flock(LOCK_EX|LOCK_NB)`` on POSIX,
  ``msvcrt.locking(LK_NBLCK)`` on the first byte (offset reset with ``lseek`` before locking and unlocking) on
  Windows; a second client in the same process conflicts as well. Only local file systems are supported (network
  file systems may not honour the lock or ``fsync``).
* A file with another ``strategy_id``/``gateway_id`` or corrupt content fails ``open()`` and is never overwritten.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from qmt_gateway.protocol.codec import decode_json_strict_nodup
from qmt_gateway.protocol.errors import BadFrameError
from qmt_gateway.sdk.errors import SeqStoreError

STORE_VERSION = 1
_ACCOUNT_RE = re.compile(r"[a-z0-9_]{1,32}")
_EPOCH_RE = re.compile(r"(db-[0-9a-f]{32})?")
_GATEWAY_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_INT64_MAX = 2**63 - 1
_TMP_ATTEMPTS = 16
# Windows os.replace: sleeps between attempts on a transient sharing conflict (≈1 s in total, then it fails).
_REPLACE_RETRY_DELAYS_S = (0.005, 0.01, 0.025, 0.05, 0.1, 0.2, 0.3, 0.3)
_WIN_SHARING_ERRORS = frozenset({5, 32})  # ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION

# Process-wide registry of held lock files: a second client of the same process conflicts deterministically.
_HELD_LOCKS: set[str] = set()

WriteHook = Callable[[str], None]


@dataclass(frozen=True, slots=True)
class AccountRecord:
    epoch: str
    seq: int
    active: bool = True


@dataclass(frozen=True, slots=True)
class StoreState:
    strategy_id: str
    gateway_id: str
    observe_all: bool
    latest_epoch: str
    accounts: Mapping[str, AccountRecord]


def encode_state(state: StoreState) -> bytes:
    def _enc(rec: AccountRecord) -> dict[str, Any]:
        d: dict[str, Any] = {"epoch": rec.epoch, "seq": rec.seq}
        if not rec.active:
            d["active"] = False
        return d

    doc = {
        "v": STORE_VERSION,
        "strategy_id": state.strategy_id,
        "gateway_id": state.gateway_id,
        "observe_all": state.observe_all,
        "latest_epoch": state.latest_epoch,
        "accounts": {
            acc: _enc(rec)
            for acc, rec in sorted(state.accounts.items(), key=lambda kv: kv[0].encode())
        },
    }
    return json.dumps(doc, separators=(",", ":"), sort_keys=True).encode("utf-8")


def _is_int(v: Any) -> bool:
    return type(v) is int


def decode_state(data: bytes, *, strategy_id: str) -> StoreState:
    """Strictly decode a v1 store; raises :class:`SeqStoreError` for corrupt content or a foreign strategy."""
    try:
        obj = decode_json_strict_nodup(data)
    except BadFrameError:
        raise SeqStoreError("seq store is corrupt (not a JSON object)") from None
    if set(obj) != {"v", "strategy_id", "gateway_id", "observe_all", "latest_epoch", "accounts"}:
        raise SeqStoreError("seq store is corrupt (unexpected keys)")
    if not _is_int(obj["v"]) or obj["v"] != STORE_VERSION:
        raise SeqStoreError("seq store has an unsupported version")
    sid, gid, oa, latest, accs = (
        obj["strategy_id"],
        obj["gateway_id"],
        obj["observe_all"],
        obj["latest_epoch"],
        obj["accounts"],
    )
    if not isinstance(sid, str) or not isinstance(gid, str) or _GATEWAY_RE.fullmatch(gid) is None:
        raise SeqStoreError("seq store is corrupt (identity fields)")
    if sid != strategy_id:
        raise SeqStoreError("seq store belongs to another strategy_id")
    if not isinstance(oa, bool) or not isinstance(latest, str) or _EPOCH_RE.fullmatch(latest) is None:
        raise SeqStoreError("seq store is corrupt (observe_all/latest_epoch)")
    if not isinstance(accs, dict):
        raise SeqStoreError("seq store is corrupt (accounts)")
    records: dict[str, AccountRecord] = {}
    for acc, rec in accs.items():
        if (
            _ACCOUNT_RE.fullmatch(acc) is None
            or not isinstance(rec, dict)
            or not ({"epoch", "seq"} <= set(rec) <= {"epoch", "seq", "active"})
        ):
            raise SeqStoreError("seq store is corrupt (account record)")
        epoch, seq = rec["epoch"], rec["seq"]
        active = rec.get("active", True)
        if not isinstance(epoch, str) or _EPOCH_RE.fullmatch(epoch) is None:
            raise SeqStoreError("seq store is corrupt (account epoch)")
        if not _is_int(seq) or not 0 <= seq <= _INT64_MAX:
            raise SeqStoreError("seq store is corrupt (account seq)")
        if type(active) is not bool:
            raise SeqStoreError("seq store is corrupt (account active)")
        records[acc] = AccountRecord(epoch=epoch, seq=seq, active=active)
    return StoreState(strategy_id=sid, gateway_id=gid, observe_all=oa, latest_epoch=latest, accounts=records)


class _FileLock:
    """Exclusive non-blocking lock on ``<path>.lock`` held for the client lifetime."""

    def __init__(self, path: str) -> None:
        self.path = path
        self._fd: int | None = None
        self._key = ""

    def acquire(self) -> None:
        key = os.path.normcase(os.path.realpath(self.path))
        if key in _HELD_LOCKS:
            raise SeqStoreError("seq store is locked by another client in this process")
        fd = os.open(self.path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            if sys.platform == "win32":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            raise SeqStoreError("seq store is locked by another client") from None
        self._fd = fd
        _HELD_LOCKS.add(key)
        self._key = key

    def release(self) -> None:
        fd = self._fd
        if fd is None:
            return
        self._fd = None
        _HELD_LOCKS.discard(self._key)
        try:
            if sys.platform == "win32":
                import msvcrt

                os.lseek(fd, 0, os.SEEK_SET)
                msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(fd, fcntl.LOCK_UN)
        except OSError:
            pass
        finally:
            os.close(fd)

    @property
    def held(self) -> bool:
        return self._fd is not None


class SeqStore:
    """Cursor store bound to one client. ``path=None`` keeps the cursors in memory only (no file, no lock).

    ``write_hook(stage)`` is a test seam called in the writer thread before ``"write"``, ``"fsync"`` and
    ``"replace"``; raising ``OSError`` simulates a failed write, blocking simulates a slow one.
    """

    def __init__(self, path: str | None, strategy_id: str, *, write_hook: WriteHook | None = None) -> None:
        self.path = os.fspath(path) if path is not None else None
        self.strategy_id = strategy_id
        self.write_hook = write_hook
        self._lock_file = _FileLock(self.path + ".lock") if self.path is not None else None
        self._writer = asyncio.Lock()
        self._failed: BaseException | None = None
        self._last_written: bytes | None = None
        self._tmp_n = 0
        self.writes = 0

    # ------------------------------------------------------------------ lifecycle

    def open(self) -> StoreState | None:
        """Acquire ``<path>.lock`` and load the store (``None`` = no file yet / memory store)."""
        if self.path is None or self._lock_file is None:
            return None
        self._lock_file.acquire()
        try:
            try:
                with open(self.path, "rb") as fh:
                    data = fh.read()
            except FileNotFoundError:
                return None
            except OSError as exc:
                raise SeqStoreError(f"seq store cannot be read ({type(exc).__name__})") from None
            state = decode_state(data, strategy_id=self.strategy_id)
            self._last_written = encode_state(state)
            return state
        except BaseException:
            self._lock_file.release()
            raise

    def close(self) -> None:
        if self._lock_file is not None:
            self._lock_file.release()

    @property
    def locked(self) -> bool:
        return self._lock_file is not None and self._lock_file.held

    @property
    def failed(self) -> BaseException | None:
        return self._failed

    # ------------------------------------------------------------------ writes

    async def drain(self) -> None:
        """Wait until no write is in progress (acquire and release the writer lock)."""
        async with self._writer:
            return None

    async def write(self, build: Callable[[], StoreState | None]) -> bool:
        """Serialized write of the snapshot returned by ``build()`` (called under the writer lock, so the newest
        state wins). Returns ``False`` when there was nothing new to write; raises :class:`SeqStoreError` on failure.
        """
        async with self._writer:
            if self._failed is not None:
                raise SeqStoreError("seq store failed earlier") from self._failed
            if self.path is None:
                return False
            state = build()
            if state is None:
                return False
            data = encode_state(state)
            if data == self._last_written:
                return False
            loop = asyncio.get_running_loop()
            fut = loop.run_in_executor(None, self._write_sync, data)
            try:
                await asyncio.shield(fut)
            except asyncio.CancelledError:
                # Keep the writer lock until the thread really finished: a late os.replace of this (older) snapshot
                # must never land after a newer write started.
                while not fut.done():
                    try:
                        await asyncio.shield(fut)
                    except asyncio.CancelledError:
                        continue
                    except BaseException:
                        break
                self._settle(fut, data)
                raise
            except BaseException:
                self._settle(fut, data)
                assert self._failed is not None
                raise SeqStoreError(f"seq store write failed ({type(self._failed).__name__})") from self._failed
            self._settle(fut, data)
            return True

    def _settle(self, fut: asyncio.Future[None], data: bytes) -> None:
        if not fut.done() or fut.cancelled():
            return
        exc = fut.exception()
        if exc is not None:
            self._failed = exc
        else:
            self._last_written = data
            self.writes += 1

    def _hook(self, stage: str) -> None:
        if self.write_hook is not None:
            self.write_hook(stage)

    def _write_sync(self, data: bytes) -> None:
        path = self.path
        assert path is not None
        tmp, fd = self._create_tmp(path)
        try:
            with os.fdopen(fd, "wb") as fh:
                self._hook("write")
                fh.write(data)
                fh.flush()
                self._hook("fsync")
                os.fsync(fh.fileno())
            self._hook("replace")
            _replace(tmp, path)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        if sys.platform != "win32":
            dfd = os.open(os.path.dirname(os.path.abspath(path)) or ".", os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)

    def _create_tmp(self, path: str) -> tuple[str, int]:
        for _ in range(_TMP_ATTEMPTS):
            self._tmp_n += 1
            tmp = f"{path}.tmp-{os.getpid()}-{self._tmp_n}"
            try:
                return tmp, os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            except FileExistsError:
                continue
        raise FileExistsError("no unique temporary file name available")


def _replace(src: str, dst: str) -> None:
    """``os.replace`` riding out a transient Windows sharing conflict on ``dst`` (bounded retries, then it raises)."""
    for delay in _REPLACE_RETRY_DELAYS_S:
        try:
            os.replace(src, dst)
            return
        except PermissionError as exc:
            if sys.platform != "win32" or getattr(exc, "winerror", None) not in _WIN_SHARING_ERRORS:
                raise
        time.sleep(delay)
    os.replace(src, dst)


__all__ = ["AccountRecord", "STORE_VERSION", "SeqStore", "StoreState", "WriteHook", "decode_state", "encode_state"]
