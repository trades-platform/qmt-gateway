"""Per-strategy local SQLite state database (``<state_root>/<sid>/state.db``, D1–D10).

Stores strategy KV state (``state_kv``), pre-trade order intents (``intents``), and host recovery metadata
(``host_meta``) in a single WAL + ``synchronous=FULL`` SQLite file with short explicit transactions.
Pure stdlib + ``qgw_strategy.api`` only — never imports ``qmt_gateway`` or ``logsink``.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

from qgw_strategy.api import Side

STATE_DB_FILENAME = "state.db"
STATE_DB_APPLICATION_ID = 0x51475353  # 'QGSS'
STATE_DB_SCHEMA_VERSION = 1
DEFAULT_BUSY_TIMEOUT_MS = 2_000
DEFAULT_JOURNAL_SIZE_LIMIT = 4_194_304  # 4 MiB

LEGACY_FILES: tuple[str, ...] = ("state.json", "intents.jsonl", "host.json")
_LEGACY_TMP_GLOBS: tuple[str, ...] = (".state.*.tmp", ".intents.*.tmp", ".host.*.tmp")
_EXPORT_TMP_PREFIX = ".export-legacy."
_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")
_WIN_REPLACE_RETRY_ERRS = frozenset({5, 32})  # ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION

_INT64_MIN = -(1 << 63)
_INT64_MAX = (1 << 63) - 1
_VALID_INTENT_STATES = frozenset({"SENT", "ABANDONED", "DONE"})
_REQUIRED_INTENT_KEYS = frozenset(
    {"cid", "seq_epoch", "trading_day", "account_id", "symbol", "side", "qty", "price_e4", "ts_us", "state"}
)

_EXPECTED_TABLES: dict[str, tuple[str, ...]] = {
    "meta": ("key", "value"),
    "state_kv": ("key", "value"),
    "intents": (
        "cid",
        "seq_epoch",
        "trading_day",
        "account_id",
        "symbol",
        "side",
        "qty",
        "price_e4",
        "ts_us",
        "state",
    ),
    "host_meta": ("id", "seq_epoch", "config_rev", "run_id", "ts_us"),
}

_DDL_STATEMENTS: tuple[str, ...] = (
    f"PRAGMA application_id = {STATE_DB_APPLICATION_ID}",
    f"PRAGMA user_version = {STATE_DB_SCHEMA_VERSION}",
    "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID",
    "CREATE TABLE state_kv (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID",
    (
        "CREATE TABLE intents ("
        "cid TEXT PRIMARY KEY, "
        "seq_epoch TEXT NOT NULL, "
        "trading_day TEXT NOT NULL, "
        "account_id TEXT NOT NULL, "
        "symbol TEXT NOT NULL, "
        "side TEXT NOT NULL CHECK (side IN ('BUY','SELL')), "
        "qty INTEGER NOT NULL, "
        "price_e4 INTEGER NOT NULL, "
        "ts_us INTEGER NOT NULL, "
        "state TEXT NOT NULL CHECK (state IN ('SENT','ABANDONED','DONE'))"
        ") WITHOUT ROWID"
    ),
    (
        "CREATE TABLE host_meta ("
        "id INTEGER PRIMARY KEY CHECK (id = 1), "
        "seq_epoch TEXT NOT NULL, "
        "config_rev INTEGER, "
        "run_id TEXT NOT NULL, "
        "ts_us INTEGER NOT NULL"
        ")"
    ),
)

_T = TypeVar("_T")


class StateDbError(OSError):
    """Runtime read/write failure against the strategy local state database (including lock timeout)."""


class StateDbUnusableError(StateDbError):
    """Startup/open-time database error: empty, corrupt, wrong version/strategy, unwritable, or conflict."""


@dataclass(frozen=True, slots=True)
class IntentRecord:
    cid: str
    seq_epoch: str
    trading_day: str
    account_id: str
    symbol: str
    side: Side
    qty: int
    price_e4: int
    ts_us: int
    state: str = "SENT"  # SENT | ABANDONED | DONE


@dataclass(frozen=True, slots=True)
class HostMetaRecord:
    seq_epoch: str
    config_rev: int | None
    run_id: str
    ts_us: int


@dataclass(frozen=True, slots=True)
class LegacyImportReport:
    imported: bool
    state_keys: int = 0
    intents_count: int = 0
    host_meta_imported: bool = False
    skipped_trailing_fragments: int = 0
    archive_dir: str | None = None
    archive_resumed: bool = False


@dataclass(frozen=True, slots=True)
class ExportLegacyResult:
    exported_files: tuple[str, ...]
    archived_db_path: Path
    state_keys: int
    intents_count: int
    host_meta_exported: bool


@dataclass(frozen=True, slots=True)
class _ParsedLegacyBundle:
    fingerprints: dict[str, dict[str, Any]]
    state_encoded: dict[str, str]
    intents: list[IntentRecord]
    host_meta: HostMetaRecord | None
    skipped_trailing_fragments: int


def _ensure_private_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    if os.name == "posix":
        try:
            os.chmod(path, 0o700)
        except OSError:
            pass


def _precreate_private_file(path: Path) -> None:
    flags = os.O_RDWR | os.O_CREAT
    if sys.platform == "win32":
        flags |= os.O_BINARY
    fd = os.open(path, flags, 0o600)
    try:
        if sys.platform != "win32":
            os.fchmod(fd, 0o600)
    finally:
        os.close(fd)


def _fsync_dir(path: Path) -> None:
    if sys.platform == "win32":
        return
    dfd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)


def _atomic_replace_retry(src: Path, dst: Path, *, max_wait_s: float = 1.0) -> None:
    deadline = time.monotonic() + max_wait_s
    delay = 0.02
    while True:
        try:
            os.replace(src, dst)
            break
        except OSError as exc:
            winerr = getattr(exc, "winerror", None)
            if sys.platform != "win32" or winerr not in _WIN_REPLACE_RETRY_ERRS or time.monotonic() >= deadline:
                raise
            time.sleep(delay)
            delay = min(0.2, delay * 2)
    _fsync_dir(dst.parent)


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    written = 0
    while written < len(data):
        n = os.write(fd, view[written:])
        if n <= 0:
            raise OSError("short write")
        written += n


def _atomic_write_bytes(
    dst: Path,
    payload: bytes,
    *,
    tmp_prefix: str,
    before_finish_hook: Callable[[Path], None] | None = None,
) -> None:
    tmp = dst.parent / f"{tmp_prefix}{dst.name}.{os.getpid()}.{time.monotonic_ns()}.tmp"
    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
    if sys.platform == "win32":
        flags |= os.O_BINARY
    fd = os.open(tmp, flags, 0o600)
    try:
        if sys.platform != "win32":
            os.fchmod(fd, 0o600)
        if before_finish_hook is not None and len(payload) > 1:
            half = len(payload) // 2
            _write_all(fd, payload[:half])
            before_finish_hook(tmp)
            _write_all(fd, payload[half:])
        else:
            if before_finish_hook is not None:
                before_finish_hook(tmp)
            _write_all(fd, payload)
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        raise
    os.close(fd)
    _atomic_replace_retry(tmp, dst)


def _file_uri(path: Path, *, mode: str) -> str:
    return f"{path.resolve().as_uri()}?mode={mode}"


def _bytes_fingerprint(raw: bytes) -> dict[str, Any]:
    return {"size": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def _is_int64(val: Any) -> bool:
    return type(val) is int and _INT64_MIN <= val <= _INT64_MAX


def _encode_state_items(data: Mapping[Any, Any]) -> dict[str, str]:
    encoded: dict[str, str] = {}
    for k, v in data.items():
        if not isinstance(k, str):
            raise TypeError(f"state key must be str, got {type(k).__name__} ({k!r})")
        try:
            k.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError(f"state key {k!r} contains invalid UTF-8 surrogate: {exc}") from exc
        try:
            s = json.dumps(v, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        except (TypeError, ValueError) as exc:
            raise type(exc)(f"state key {k!r} cannot be serialized to JSON: {exc}") from exc
        try:
            s.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError(f"state key {k!r} contains invalid UTF-8 surrogate: {exc}") from exc
        encoded[k] = s
    return encoded


def _run_tx(
    conn: sqlite3.Connection,
    fn: Callable[[sqlite3.Connection], _T],
    *,
    error_cls: type[StateDbError] = StateDbError,
    context: str = "state.db transaction failed",
) -> _T:
    """Execute ``fn(conn)`` inside ``BEGIN IMMEDIATE ... COMMIT``; roll back only when still in a transaction."""
    try:
        conn.execute("BEGIN IMMEDIATE")
        result = fn(conn)
        conn.execute("COMMIT")
        return result
    except Exception as exc:
        try:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
        except Exception:
            pass
        if isinstance(exc, StateDbError):
            raise
        if isinstance(exc, sqlite3.Error):
            raise error_cls(f"{context}: {exc}") from exc
        raise


def _upgrade_schema(conn: sqlite3.Connection, from_version: int, to_version: int, db_path: Path) -> None:
    """Stepwise in-transaction schema upgrade entry point (v1 has no migrations yet)."""
    if from_version == to_version:
        return
    raise StateDbUnusableError(f"{db_path}: no migration path from schema version {from_version} to {to_version}")


def _cleanup_stale_new_files(state_dir: Path) -> None:
    for p in state_dir.glob(f"{STATE_DB_FILENAME}.new-*"):
        try:
            if p.is_file() or p.is_symlink():
                p.unlink(missing_ok=True)
        except OSError:
            pass


def _cleanup_stale_export_tmp(state_dir: Path) -> None:
    for p in state_dir.glob(f"{_EXPORT_TMP_PREFIX}*.tmp"):
        try:
            if p.is_file() or p.is_symlink():
                p.unlink(missing_ok=True)
        except OSError:
            pass


def _check_orphan_sidecars(state_dir: Path, db_path: Path) -> None:
    found = [
        f"{STATE_DB_FILENAME}{sfx}"
        for sfx in _SIDECAR_SUFFIXES
        if os.path.lexists(state_dir / f"{STATE_DB_FILENAME}{sfx}")
    ]
    if found:
        raise StateDbUnusableError(
            f"{db_path}: orphaned sidecar file(s) {', '.join(found)} present without {STATE_DB_FILENAME}; "
            "handle state.db, state.db-wal, and state.db-shm together"
        )


def _list_present_legacy_files(state_dir: Path) -> list[str]:
    return [name for name in LEGACY_FILES if os.path.lexists(state_dir / name)]


def _parse_legacy_state_json(raw: bytes) -> dict[str, str]:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise StateDbUnusableError(f"state.json: invalid UTF-8: {exc}") from exc
    if not text.strip():
        return {}
    try:
        obj = json.loads(text)
    except ValueError as exc:
        raise StateDbUnusableError(f"state.json: invalid JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise StateDbUnusableError("state.json: root must be a JSON object")
    try:
        return _encode_state_items(obj)
    except (TypeError, ValueError) as exc:
        raise StateDbUnusableError(f"state.json: {exc}") from exc


def _parse_legacy_host_json(raw: bytes) -> HostMetaRecord:
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise StateDbUnusableError(f"host.json: invalid UTF-8: {exc}") from exc
    try:
        obj = json.loads(text)
    except ValueError as exc:
        raise StateDbUnusableError(f"host.json: invalid JSON: {exc}") from exc
    if not isinstance(obj, dict):
        raise StateDbUnusableError("host.json: root must be a JSON object")
    seq_epoch = obj.get("seq_epoch")
    if not isinstance(seq_epoch, str) or not seq_epoch:
        raise StateDbUnusableError("host.json: missing or invalid non-empty string 'seq_epoch'")
    config_rev = obj.get("config_rev")
    if config_rev is not None and not _is_int64(config_rev):
        raise StateDbUnusableError("host.json: invalid 'config_rev'")
    run_id = obj.get("run_id", "")
    if not isinstance(run_id, str):
        raise StateDbUnusableError("host.json: invalid 'run_id'")
    ts_us = obj.get("ts_us", 0)
    if not _is_int64(ts_us):
        raise StateDbUnusableError("host.json: invalid 'ts_us'")
    return HostMetaRecord(seq_epoch=seq_epoch, config_rev=config_rev, run_id=run_id, ts_us=ts_us)


def _parse_legacy_intents_jsonl(raw: bytes) -> tuple[list[IntentRecord], int]:
    lines = raw.splitlines(keepends=True)
    by_cid: dict[str, IntentRecord] = {}
    skipped_trailing = 0
    total_lines = len(lines)

    for lineno, raw_line in enumerate(lines, start=1):
        is_last_without_nl = (lineno == total_lines) and not raw_line.endswith(b"\n")
        stripped = raw_line.strip()
        if not stripped:
            continue
        try:
            text = stripped.decode("utf-8")
            obj = json.loads(text)
        except (UnicodeDecodeError, ValueError) as exc:
            if is_last_without_nl:
                skipped_trailing += 1
                continue
            raise StateDbUnusableError(f"intents.jsonl:{lineno}: invalid JSON line ({exc})") from exc

        if not isinstance(obj, dict):
            raise StateDbUnusableError(f"intents.jsonl:{lineno}: expected JSON object")
        missing = sorted(_REQUIRED_INTENT_KEYS - set(obj.keys()))
        if missing:
            raise StateDbUnusableError(f"intents.jsonl:{lineno}: missing required field(s): {', '.join(missing)}")

        cid = obj["cid"]
        account_id = obj["account_id"]
        seq_epoch = obj["seq_epoch"]
        trading_day = obj["trading_day"]
        symbol = obj["symbol"]
        side_raw = obj["side"]
        qty = obj["qty"]
        price_e4 = obj["price_e4"]
        ts_us = obj["ts_us"]
        state = obj["state"]

        if not isinstance(cid, str) or not cid:
            raise StateDbUnusableError(f"intents.jsonl:{lineno}: invalid 'cid'")
        if not isinstance(account_id, str) or not account_id:
            raise StateDbUnusableError(f"intents.jsonl:{lineno}: invalid 'account_id'")
        for fname, fval in (("seq_epoch", seq_epoch), ("trading_day", trading_day), ("symbol", symbol)):
            if not isinstance(fval, str):
                raise StateDbUnusableError(f"intents.jsonl:{lineno}: invalid '{fname}'")
        if side_raw not in ("BUY", "SELL"):
            raise StateDbUnusableError(f"intents.jsonl:{lineno}: invalid 'side' ({side_raw!r})")
        for fname, fval in (("qty", qty), ("price_e4", price_e4), ("ts_us", ts_us)):
            if not _is_int64(fval):
                raise StateDbUnusableError(f"intents.jsonl:{lineno}: invalid 64-bit integer '{fname}'")
        if not isinstance(state, str) or state not in _VALID_INTENT_STATES:
            raise StateDbUnusableError(f"intents.jsonl:{lineno}: invalid 'state' ({state!r})")

        side: Side = "SELL" if side_raw == "SELL" else "BUY"
        by_cid[cid] = IntentRecord(
            cid=cid,
            seq_epoch=seq_epoch,
            trading_day=trading_day,
            account_id=account_id,
            symbol=symbol,
            side=side,
            qty=qty,
            price_e4=price_e4,
            ts_us=ts_us,
            state=state,
        )

    ordered = sorted(by_cid.values(), key=lambda r: (r.ts_us, r.cid))
    return ordered, skipped_trailing


def _read_and_parse_legacy_bundle(state_dir: Path, present_names: Sequence[str]) -> _ParsedLegacyBundle:
    fingerprints: dict[str, dict[str, Any]] = {}
    state_encoded: dict[str, str] = {}
    intents: list[IntentRecord] = []
    host_meta: HostMetaRecord | None = None
    skipped_trailing = 0

    for name in present_names:
        fpath = state_dir / name
        if not fpath.is_file():
            raise StateDbUnusableError(f"{name}: legacy path is not a regular file")
        try:
            raw = fpath.read_bytes()
        except OSError as exc:
            raise StateDbUnusableError(f"{name}: cannot read legacy file: {exc}") from exc
        fingerprints[name] = _bytes_fingerprint(raw)
        if name == "state.json":
            state_encoded = _parse_legacy_state_json(raw)
        elif name == "intents.jsonl":
            intents, skipped_trailing = _parse_legacy_intents_jsonl(raw)
        elif name == "host.json":
            host_meta = _parse_legacy_host_json(raw)

    return _ParsedLegacyBundle(
        fingerprints=fingerprints,
        state_encoded=state_encoded,
        intents=intents,
        host_meta=host_meta,
        skipped_trailing_fragments=skipped_trailing,
    )


def _create_db_temp(
    tmp_path: Path,
    strategy_id: str,
    *,
    busy_timeout_ms: int,
    legacy: _ParsedLegacyBundle | None,
    now_us: int,
) -> dict[str, Any] | None:
    _precreate_private_file(tmp_path)
    conn = sqlite3.connect(
        _file_uri(tmp_path, mode="rw"),
        uri=True,
        timeout=busy_timeout_ms / 1000.0,
        isolation_level=None,
        check_same_thread=True,
    )
    legacy_meta: dict[str, Any] | None = None
    try:
        conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
        conn.execute("PRAGMA journal_mode = DELETE")
        conn.execute("PRAGMA synchronous = FULL")

        if legacy is not None:
            legacy_meta = {
                "imported_us": now_us,
                "archive_dir": f"legacy-imported-{now_us}",
                "archive_status": "pending",
                "files": legacy.fingerprints,
                "state_keys": len(legacy.state_encoded),
                "intents_count": len(legacy.intents),
                "host_meta_imported": legacy.host_meta is not None,
                "skipped_trailing_fragments": legacy.skipped_trailing_fragments,
            }

        def _init(c: sqlite3.Connection) -> None:
            for stmt in _DDL_STATEMENTS:
                c.execute(stmt)
            c.execute(
                "INSERT INTO meta(key, value) VALUES ('strategy_id', ?), ('created_us', ?)",
                (strategy_id, str(now_us)),
            )
            if legacy is not None and legacy_meta is not None:
                c.execute(
                    "INSERT INTO meta(key, value) VALUES ('legacy_import', ?)",
                    (json.dumps(legacy_meta, ensure_ascii=False, sort_keys=True, separators=(",", ":")),),
                )
                if legacy.state_encoded:
                    c.executemany(
                        "INSERT INTO state_kv(key, value) VALUES (?, ?)",
                        list(legacy.state_encoded.items()),
                    )
                if legacy.intents:
                    c.executemany(
                        "INSERT INTO intents("
                        "cid, seq_epoch, trading_day, account_id, symbol, side, qty, price_e4, ts_us, state"
                        ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        [
                            (
                                r.cid,
                                r.seq_epoch,
                                r.trading_day,
                                r.account_id,
                                r.symbol,
                                r.side,
                                r.qty,
                                r.price_e4,
                                r.ts_us,
                                r.state,
                            )
                            for r in legacy.intents
                        ],
                    )
                if legacy.host_meta is not None:
                    hm = legacy.host_meta
                    c.execute(
                        "INSERT INTO host_meta(id, seq_epoch, config_rev, run_id, ts_us) VALUES (1, ?, ?, ?, ?)",
                        (hm.seq_epoch, hm.config_rev, hm.run_id, hm.ts_us),
                    )
                got_state = int(c.execute("SELECT COUNT(*) FROM state_kv").fetchone()[0])
                got_intents = int(c.execute("SELECT COUNT(*) FROM intents").fetchone()[0])
                if got_state != len(legacy.state_encoded) or got_intents != len(legacy.intents):
                    raise StateDbUnusableError(
                        f"{tmp_path}: legacy import count mismatch "
                        f"(state {got_state}!={len(legacy.state_encoded)}, "
                        f"intents {got_intents}!={len(legacy.intents)})"
                    )

        try:
            _run_tx(conn, _init, error_cls=StateDbUnusableError, context=f"{tmp_path}: database initialization failed")
        except (OverflowError, UnicodeEncodeError, ValueError, TypeError) as exc:
            raise StateDbUnusableError(f"{tmp_path}: legacy import binding failed: {exc}") from exc
    finally:
        conn.close()
    return legacy_meta


def _parse_meta_json(conn: sqlite3.Connection, db_path: Path, key: str) -> dict[str, Any] | None:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    if row is None:
        return None
    try:
        obj = json.loads(str(row[0]))
    except ValueError as exc:
        raise StateDbUnusableError(f"{db_path}: corrupt meta.{key}: {exc}") from exc
    if not isinstance(obj, dict):
        raise StateDbUnusableError(f"{db_path}: meta.{key} must be a JSON object")
    return obj


def _verify_pending_archive_files(
    state_dir: Path,
    db_path: Path,
    present_legacy: Sequence[str],
    legacy_import: Mapping[str, Any],
) -> tuple[set[str], list[str]]:
    recorded_files = legacy_import.get("files")
    if not isinstance(recorded_files, Mapping):
        raise StateDbUnusableError(f"{db_path}: corrupt meta.legacy_import.files")
    matched: set[str] = set()
    unexpected: list[str] = []
    for name in present_legacy:
        if name not in recorded_files:
            unexpected.append(name)
            continue
        fpath = state_dir / name
        if not fpath.is_file():
            raise StateDbUnusableError(f"{db_path}: legacy path {name!r} is not a regular file")
        try:
            fp = _bytes_fingerprint(fpath.read_bytes())
        except OSError as exc:
            raise StateDbUnusableError(f"{db_path}: cannot read legacy file {name!r}: {exc}") from exc
        if fp != recorded_files[name]:
            raise StateDbUnusableError(
                f"{db_path}: legacy file {name!r} differs from imported fingerprint; "
                "both state.db and modified legacy files exist"
            )
        matched.add(name)
    return matched, unexpected


def _archive_legacy_files(
    state_dir: Path,
    db_path: Path,
    legacy_import: Mapping[str, Any],
    *,
    names_to_move: Sequence[str],
    before_move_hook: Callable[[str], None] | None = None,
) -> str:
    archive_name = legacy_import.get("archive_dir")
    if not isinstance(archive_name, str) or not archive_name or "/" in archive_name or "\\" in archive_name:
        raise StateDbUnusableError(f"{db_path}: invalid meta.legacy_import.archive_dir")
    archive_dir = state_dir / archive_name
    _ensure_private_dir(archive_dir)

    candidates: list[Path] = []
    for name in names_to_move:
        p = state_dir / name
        if os.path.lexists(p):
            candidates.append(p)
    for pat in _LEGACY_TMP_GLOBS:
        for p in sorted(state_dir.glob(pat)):
            if p.is_file() or p.is_symlink():
                candidates.append(p)

    for src in candidates:
        if before_move_hook is not None:
            before_move_hook(src.name)
        dst = archive_dir / src.name
        try:
            _atomic_replace_retry(src, dst)
        except OSError as exc:
            raise StateDbUnusableError(f"{db_path}: failed to archive {src.name}: {exc}") from exc
    _fsync_dir(state_dir)
    return archive_name


def _inspect_existing_readonly(
    conn: sqlite3.Connection,
    db_path: Path,
    strategy_id: str,
    *,
    check_host_guards: bool = True,
) -> tuple[int, dict[str, Any], dict[str, str], dict[str, Any] | None, dict[str, Any] | None]:
    """Run D3 step 2 checks under ``PRAGMA query_only = ON`` without mutating the database."""
    conn.execute("PRAGMA query_only = ON")

    aid_row = conn.execute("PRAGMA application_id").fetchone()
    aid = int(aid_row[0]) if aid_row is not None else 0
    if aid != STATE_DB_APPLICATION_ID:
        raise StateDbUnusableError(
            f"{db_path}: unrecognized application_id 0x{aid:08x} (expected 0x{STATE_DB_APPLICATION_ID:08x})"
        )

    uv_row = conn.execute("PRAGMA user_version").fetchone()
    uv = int(uv_row[0]) if uv_row is not None else 0
    if uv < 1:
        raise StateDbUnusableError(f"{db_path}: uninitialized schema (user_version={uv})")
    if uv > STATE_DB_SCHEMA_VERSION:
        raise StateDbUnusableError(
            f"{db_path}: schema version {uv} is newer than supported version {STATE_DB_SCHEMA_VERSION}"
        )

    for tbl, expected_cols in _EXPECTED_TABLES.items():
        cols = [str(r[1]) for r in conn.execute(f"PRAGMA table_info({tbl})").fetchall()]
        if not cols or any(col not in cols for col in expected_cols):
            raise StateDbUnusableError(f"{db_path}: schema incomplete for table {tbl!r}")

    qc_rows = conn.execute("PRAGMA quick_check").fetchall()
    if qc_rows != [("ok",)]:
        raise StateDbUnusableError(f"{db_path}: PRAGMA quick_check failed: {qc_rows!r}")

    sid_row = conn.execute("SELECT value FROM meta WHERE key = 'strategy_id'").fetchone()
    got_sid = sid_row[0] if sid_row is not None else None
    if got_sid != strategy_id:
        raise StateDbUnusableError(
            f"{db_path}: strategy_id mismatch (expected {strategy_id!r}, got {got_sid!r})"
        )

    initial_state: dict[str, Any] = {}
    initial_encoded: dict[str, str] = {}
    for k, raw_val in conn.execute("SELECT key, value FROM state_kv ORDER BY key").fetchall():
        if not isinstance(k, str) or not isinstance(raw_val, str):
            raise StateDbUnusableError(f"{db_path}: corrupt state_kv row for key {k!r}")
        try:
            initial_state[k] = json.loads(raw_val)
        except ValueError as exc:
            raise StateDbUnusableError(f"{db_path}: corrupt JSON in state_kv for key {k!r}: {exc}") from exc
        initial_encoded[k] = raw_val

    legacy_import = _parse_meta_json(conn, db_path, "legacy_import")
    export_legacy_meta = _parse_meta_json(conn, db_path, "export_legacy")

    if check_host_guards:
        if export_legacy_meta is not None:
            raise StateDbUnusableError(
                f"{db_path}: unfinished export-legacy detected; re-run 'qgw-strategy state export-legacy'"
            )
        present_legacy = _list_present_legacy_files(db_path.parent)
        archive_pending = legacy_import is not None and legacy_import.get("archive_status") == "pending"
        if archive_pending:
            assert legacy_import is not None
            _matched, unexpected = _verify_pending_archive_files(db_path.parent, db_path, present_legacy, legacy_import)
            if unexpected:
                raise StateDbUnusableError(
                    f"{db_path}: unexpected legacy file(s) {', '.join(unexpected)} coexist with state.db"
                )
        elif present_legacy:
            raise StateDbUnusableError(
                f"{db_path}: both state.db and legacy file(s) {', '.join(present_legacy)} exist; "
                "resolve state conflict manually"
            )

    return uv, initial_state, initial_encoded, legacy_import, export_legacy_meta


def _load_intents_from_conn(conn: sqlite3.Connection, db_path: Path) -> list[IntentRecord]:
    try:
        rows = conn.execute(
            "SELECT cid, seq_epoch, trading_day, account_id, symbol, side, qty, price_e4, ts_us, state "
            "FROM intents ORDER BY ts_us ASC, cid ASC"
        ).fetchall()
    except sqlite3.Error as exc:
        raise StateDbError(f"{db_path}: intent load failed: {exc}") from exc
    out: list[IntentRecord] = []
    for r in rows:
        side: Side = "SELL" if str(r[5]) == "SELL" else "BUY"
        out.append(
            IntentRecord(
                cid=str(r[0]),
                seq_epoch=str(r[1]),
                trading_day=str(r[2]),
                account_id=str(r[3]),
                symbol=str(r[4]),
                side=side,
                qty=int(r[6]),
                price_e4=int(r[7]),
                ts_us=int(r[8]),
                state=str(r[9]),
            )
        )
    return out


def _load_host_meta_from_conn(conn: sqlite3.Connection, db_path: Path) -> HostMetaRecord | None:
    try:
        row = conn.execute(
            "SELECT seq_epoch, config_rev, run_id, ts_us FROM host_meta WHERE id = 1"
        ).fetchone()
    except sqlite3.Error as exc:
        raise StateDbError(f"{db_path}: host_meta load failed: {exc}") from exc
    if row is None:
        return None
    return HostMetaRecord(
        seq_epoch=str(row[0]),
        config_rev=int(row[1]) if row[1] is not None else None,
        run_id=str(row[2]),
        ts_us=int(row[3]),
    )


def _format_legacy_files(
    state_dict: Mapping[str, Any],
    intents: Sequence[IntentRecord],
    host_meta: HostMetaRecord | None,
) -> dict[str, bytes]:
    out: dict[str, bytes] = {}
    out["state.json"] = (
        json.dumps(dict(state_dict), ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
    ).encode("utf-8")
    if intents:
        lines: list[bytes] = []
        for rec in intents:
            obj = {
                "cid": rec.cid,
                "seq_epoch": rec.seq_epoch,
                "trading_day": rec.trading_day,
                "account_id": rec.account_id,
                "symbol": rec.symbol,
                "side": rec.side,
                "qty": rec.qty,
                "price_e4": rec.price_e4,
                "ts_us": rec.ts_us,
                "state": rec.state,
            }
            lines.append((json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8"))
        out["intents.jsonl"] = b"".join(lines)
    if host_meta is not None:
        host_obj = {
            "seq_epoch": host_meta.seq_epoch,
            "config_rev": host_meta.config_rev,
            "run_id": host_meta.run_id,
            "ts_us": host_meta.ts_us,
        }
        out["host.json"] = (
            json.dumps(host_obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")) + "\n"
        ).encode("utf-8")
    return out


class SqliteStateStore:
    """``StateStore`` implementation backed by ``state_kv`` in ``StateDb`` (D5)."""

    def __init__(self, db: StateDb, initial_state: dict[str, Any], initial_encoded: dict[str, str]) -> None:
        self._db = db
        self._data: dict[str, Any] = dict(initial_state)
        self._saved_encoded: dict[str, str] = dict(initial_encoded)

    @property
    def data(self) -> dict[str, Any]:
        return self._data

    def get(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def set(self, key: str, value: Any) -> None:
        self._data[key] = value

    def _prepare_diff(self) -> tuple[dict[str, str], list[tuple[str, str]], list[str]]:
        new_encoded = _encode_state_items(self._data)
        upserts = [(k, v) for k, v in new_encoded.items() if self._saved_encoded.get(k) != v]
        deletes = [k for k in self._saved_encoded if k not in new_encoded]
        return new_encoded, upserts, deletes

    @staticmethod
    def _apply_diff(conn: sqlite3.Connection, upserts: Sequence[tuple[str, str]], deletes: Sequence[str]) -> None:
        if upserts:
            conn.executemany("INSERT OR REPLACE INTO state_kv(key, value) VALUES (?, ?)", upserts)
        if deletes:
            conn.executemany("DELETE FROM state_kv WHERE key = ?", [(k,) for k in deletes])

    def save(self) -> None:
        new_encoded, upserts, deletes = self._prepare_diff()
        if not upserts and not deletes:
            return
        self._db._run_tx(
            lambda c: self._apply_diff(c, upserts, deletes),
            context=f"{self._db.db_path}: state save failed",
        )
        self._saved_encoded = new_encoded


class SqliteIntentStore:
    """Intent persistence backed by ``intents`` in ``StateDb`` (D6)."""

    def __init__(self, db: StateDb) -> None:
        self._db = db

    def append_sync(self, rec: IntentRecord) -> None:
        row = (
            rec.cid,
            rec.seq_epoch,
            rec.trading_day,
            rec.account_id,
            rec.symbol,
            rec.side,
            rec.qty,
            rec.price_e4,
            rec.ts_us,
            rec.state,
        )
        self._db._run_tx(
            lambda c: c.execute(
                "INSERT OR REPLACE INTO intents("
                "cid, seq_epoch, trading_day, account_id, symbol, side, qty, price_e4, ts_us, state"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                row,
            ),
            context=f"{self._db.db_path}: intent append failed",
        )

    def load_all(self) -> list[IntentRecord]:
        return _load_intents_from_conn(self._db._require_conn(), self._db.db_path)

    def compact_atomic(self, keep: Sequence[IntentRecord]) -> None:
        rows = [
            (
                rec.cid,
                rec.seq_epoch,
                rec.trading_day,
                rec.account_id,
                rec.symbol,
                rec.side,
                rec.qty,
                rec.price_e4,
                rec.ts_us,
                rec.state,
            )
            for rec in keep
        ]

        def _compact(c: sqlite3.Connection) -> None:
            c.execute("DELETE FROM intents")
            if rows:
                c.executemany(
                    "INSERT OR REPLACE INTO intents("
                    "cid, seq_epoch, trading_day, account_id, symbol, side, qty, price_e4, ts_us, state"
                    ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    rows,
                )

        self._db._run_tx(_compact, context=f"{self._db.db_path}: intent compact failed")


class StateDb:
    """Single-connection, short-transaction SQLite store for one strategy."""

    def __init__(
        self,
        *,
        db_path: Path,
        strategy_id: str,
        conn: sqlite3.Connection,
        initial_state: dict[str, Any],
        initial_encoded: dict[str, str],
        import_report: LegacyImportReport,
        busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
    ) -> None:
        self.db_path = db_path
        self.strategy_id = strategy_id
        self.busy_timeout_ms = busy_timeout_ms
        self.import_report = import_report
        self._conn: sqlite3.Connection | None = conn
        self.state = SqliteStateStore(self, initial_state, initial_encoded)
        self.intents = SqliteIntentStore(self)

    @classmethod
    def open(
        cls,
        state_dir: Path,
        strategy_id: str,
        *,
        busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
        _before_publish_hook: Callable[[Path], None] | None = None,
        _before_archive_file_hook: Callable[[str], None] | None = None,
    ) -> StateDb:
        sdir = Path(state_dir)
        db_path = sdir / STATE_DB_FILENAME
        _ensure_private_dir(sdir)

        just_imported = False
        if not os.path.lexists(db_path):
            _check_orphan_sidecars(sdir, db_path)
            present_legacy = _list_present_legacy_files(sdir)
            legacy_bundle: _ParsedLegacyBundle | None = None
            if present_legacy:
                legacy_bundle = _read_and_parse_legacy_bundle(sdir, present_legacy)
            _cleanup_stale_new_files(sdir)
            tmp_path = sdir / f"{STATE_DB_FILENAME}.new-{os.getpid()}"
            now_us = int(time.time() * 1_000_000)
            try:
                _create_db_temp(
                    tmp_path,
                    strategy_id,
                    busy_timeout_ms=busy_timeout_ms,
                    legacy=legacy_bundle,
                    now_us=now_us,
                )
            except StateDbUnusableError:
                raise
            except (OSError, sqlite3.Error) as exc:
                raise StateDbUnusableError(f"{db_path}: failed to initialize database: {exc}") from exc
            if _before_publish_hook is not None:
                _before_publish_hook(tmp_path)
            try:
                _atomic_replace_retry(tmp_path, db_path)
            except OSError as exc:
                raise StateDbUnusableError(f"{db_path}: failed to publish new database: {exc}") from exc
            just_imported = legacy_bundle is not None

        return cls._open_existing(
            db_path,
            strategy_id,
            busy_timeout_ms=busy_timeout_ms,
            just_imported=just_imported,
            before_archive_file_hook=_before_archive_file_hook,
        )

    @classmethod
    def _open_existing(
        cls,
        db_path: Path,
        strategy_id: str,
        *,
        busy_timeout_ms: int,
        just_imported: bool = False,
        before_archive_file_hook: Callable[[str], None] | None = None,
    ) -> StateDb:
        try:
            st = db_path.stat()
        except OSError as exc:
            raise StateDbUnusableError(f"{db_path}: cannot stat database file: {exc}") from exc
        if not db_path.is_file():
            raise StateDbUnusableError(f"{db_path}: path is not a regular file")
        if st.st_size == 0:
            raise StateDbUnusableError(f"{db_path}: database file is empty (0 bytes)")

        try:
            conn = sqlite3.connect(
                _file_uri(db_path, mode="rw"),
                uri=True,
                timeout=busy_timeout_ms / 1000.0,
                isolation_level=None,
                check_same_thread=True,
            )
        except sqlite3.Error as exc:
            raise StateDbUnusableError(f"{db_path}: cannot open database: {exc}") from exc

        import_report = LegacyImportReport(imported=False)
        try:
            # Step 1: busy_timeout immediately on connect.
            conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
            # Step 2: read-only verification before touching WAL header.
            uv, initial_state, initial_encoded, legacy_import, _export_meta = _inspect_existing_readonly(
                conn, db_path, strategy_id, check_host_guards=True
            )
            # Step 3: enable WAL + FULL + journal_size_limit.
            conn.execute("PRAGMA query_only = OFF")
            jm_row = conn.execute("PRAGMA journal_mode = WAL").fetchone()
            jm = str(jm_row[0]).lower() if jm_row is not None else ""
            if jm != "wal":
                raise StateDbUnusableError(f"{db_path}: failed to enable WAL mode (got {jm!r})")
            conn.execute("PRAGMA synchronous = FULL")
            conn.execute(f"PRAGMA journal_size_limit = {DEFAULT_JOURNAL_SIZE_LIMIT}")
            # Step 4: stepwise schema upgrade entry point (no-op on v1).
            if uv < STATE_DB_SCHEMA_VERSION:
                _run_tx(
                    conn,
                    lambda c: _upgrade_schema(c, uv, STATE_DB_SCHEMA_VERSION, db_path),
                    error_cls=StateDbUnusableError,
                    context=f"{db_path}: schema upgrade failed",
                )
            # Step 5: finish legacy archive if pending.
            if legacy_import is not None and legacy_import.get("archive_status") == "pending":
                present = _list_present_legacy_files(db_path.parent)
                archive_name = _archive_legacy_files(
                    db_path.parent,
                    db_path,
                    legacy_import,
                    names_to_move=present,
                    before_move_hook=before_archive_file_hook,
                )
                done_meta = dict(legacy_import)
                done_meta["archive_status"] = "done"
                done_json = json.dumps(done_meta, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
                _run_tx(
                    conn,
                    lambda c: c.execute(
                        "INSERT OR REPLACE INTO meta(key, value) VALUES ('legacy_import', ?)",
                        (done_json,),
                    ),
                    error_cls=StateDbUnusableError,
                    context=f"{db_path}: failed to mark legacy archive complete",
                )
                import_report = LegacyImportReport(
                    imported=just_imported,
                    state_keys=int(done_meta.get("state_keys", 0)),
                    intents_count=int(done_meta.get("intents_count", 0)),
                    host_meta_imported=bool(done_meta.get("host_meta_imported", False)),
                    skipped_trailing_fragments=int(done_meta.get("skipped_trailing_fragments", 0)),
                    archive_dir=archive_name,
                    archive_resumed=not just_imported,
                )
            # Step 6: write probe (catches read-only files, full disk, or held write locks before connecting).
            now_us = int(time.time() * 1_000_000)
            _run_tx(
                conn,
                lambda c: c.execute(
                    "INSERT OR REPLACE INTO meta(key, value) VALUES ('last_open_us', ?)",
                    (str(now_us),),
                ),
                error_cls=StateDbUnusableError,
                context=f"{db_path}: write probe failed",
            )
        except BaseException as exc:
            conn.close()
            if isinstance(exc, StateDbUnusableError):
                raise
            if isinstance(exc, (sqlite3.Error, OSError)):
                raise StateDbUnusableError(f"{db_path}: database unusable: {exc}") from exc
            raise

        return cls(
            db_path=db_path,
            strategy_id=strategy_id,
            conn=conn,
            initial_state=initial_state,
            initial_encoded=initial_encoded,
            import_report=import_report,
            busy_timeout_ms=busy_timeout_ms,
        )

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise StateDbError(f"{self.db_path}: state database is closed")
        return self._conn

    def _run_tx(
        self,
        fn: Callable[[sqlite3.Connection], _T],
        *,
        error_cls: type[StateDbError] = StateDbError,
        context: str = "state.db transaction failed",
    ) -> _T:
        return _run_tx(self._require_conn(), fn, error_cls=error_cls, context=context)

    def load_host_meta(self) -> HostMetaRecord | None:
        return _load_host_meta_from_conn(self._require_conn(), self.db_path)

    def commit_start(
        self,
        *,
        seq_epoch: str,
        config_rev: int | None,
        run_id: str,
        ts_us: int | None = None,
    ) -> None:
        """Atomically persist current strategy state and host recovery metadata after ``on_start`` succeeds (D7)."""
        new_encoded, upserts, deletes = self.state._prepare_diff()
        stamp = ts_us if ts_us is not None else int(time.time() * 1_000_000)

        def _commit(c: sqlite3.Connection) -> None:
            self.state._apply_diff(c, upserts, deletes)
            c.execute(
                "INSERT OR REPLACE INTO host_meta(id, seq_epoch, config_rev, run_id, ts_us) "
                "VALUES (1, ?, ?, ?, ?)",
                (seq_epoch, config_rev, run_id, stamp),
            )

        self._run_tx(_commit, context=f"{self.db_path}: start commit failed")
        self.state._saved_encoded = new_encoded

    def close(self) -> None:
        conn = self._conn
        if conn is None:
            return
        self._conn = None
        conn.close()

    def __enter__(self) -> StateDb:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


def export_legacy(
    state_dir: Path,
    strategy_id: str,
    *,
    busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
    _hook: Callable[[str, str | None], None] | None = None,
) -> ExportLegacyResult:
    """Export ``state.db`` back to legacy JSON/JSONL files and rename ``state.db`` (D10 steps 2–5).

    Caller MUST hold ``run.lock`` and ``ops.lock`` before invoking this function.
    """
    sdir = Path(state_dir)
    db_path = sdir / STATE_DB_FILENAME
    if not os.path.lexists(db_path):
        raise StateDbUnusableError(f"{db_path}: state database does not exist")
    if not db_path.is_file():
        raise StateDbUnusableError(f"{db_path}: path is not a regular file")
    if db_path.stat().st_size == 0:
        raise StateDbUnusableError(f"{db_path}: database file is empty (0 bytes)")

    try:
        conn = sqlite3.connect(
            _file_uri(db_path, mode="rw"),
            uri=True,
            timeout=busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=True,
        )
    except sqlite3.Error as exc:
        raise StateDbUnusableError(f"{db_path}: cannot open database: {exc}") from exc

    try:
        # ---- Step 2: Read-only pre-check (zero file moves, zero journal_mode changes, zero DB writes) ----
        conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
        _uv, state_dict, _enc, legacy_import, export_meta = _inspect_existing_readonly(
            conn, db_path, strategy_id, check_host_guards=False
        )

        present_legacy = _list_present_legacy_files(sdir)
        archive_pending = legacy_import is not None and legacy_import.get("archive_status") == "pending"
        pending_archive_files: set[str] = set()
        if archive_pending:
            assert legacy_import is not None
            pending_archive_files, _unexpected = _verify_pending_archive_files(
                sdir, db_path, present_legacy, legacy_import
            )

        intents = _load_intents_from_conn(conn, db_path)
        host_meta = _load_host_meta_from_conn(conn, db_path)
        expected_files = _format_legacy_files(state_dict, intents, host_meta)
        expected_digests = {name: _bytes_fingerprint(payload) for name, payload in expected_files.items()}
        forbidden_files = [name for name in LEGACY_FILES if name not in expected_files]

        if export_meta is None:
            for name in present_legacy:
                if name not in pending_archive_files:
                    raise StateDbUnusableError(
                        f"{db_path}: legacy file {name!r} already exists in state directory; refusing export"
                    )
        else:
            recorded = export_meta.get("files")
            if recorded != expected_digests:
                raise StateDbUnusableError(f"{db_path}: export-legacy digest mismatch; refusing resume")
            for name in forbidden_files:
                if os.path.lexists(sdir / name) and name not in pending_archive_files:
                    raise StateDbUnusableError(
                        f"{db_path}: unexpected legacy file {name!r} exists during export resume"
                    )
            for name in expected_files:
                fpath = sdir / name
                if os.path.lexists(fpath) and name not in pending_archive_files:
                    if not fpath.is_file():
                        raise StateDbUnusableError(f"{db_path}: target path {name!r} is not a regular file")
                    if _bytes_fingerprint(fpath.read_bytes()) != expected_digests[name]:
                        raise StateDbUnusableError(
                            f"{db_path}: existing {name!r} does not match recorded export digest"
                        )

        # ---- Step 3: Write phase — exclusivity proof, finish pending archive, record export_legacy ----
        conn.execute("PRAGMA query_only = OFF")
        cp = conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        if cp is None or int(cp[0]) != 0:
            raise StateDbUnusableError(f"{db_path}: database is busy (another connection holds a read/write lock)")
        jm_row = conn.execute("PRAGMA journal_mode = DELETE").fetchone()
        if jm_row is None or str(jm_row[0]).lower() != "delete":
            raise StateDbUnusableError(f"{db_path}: cannot switch to DELETE mode (another connection is open)")
        conn.execute("PRAGMA synchronous = FULL")

        if archive_pending:
            assert legacy_import is not None
            _archive_legacy_files(
                sdir,
                db_path,
                legacy_import,
                names_to_move=sorted(pending_archive_files),
            )

        now_us = int(time.time() * 1_000_000)
        if archive_pending or export_meta is None:
            done_import_json: str | None = None
            if archive_pending:
                assert legacy_import is not None
                done_meta = dict(legacy_import)
                done_meta["archive_status"] = "done"
                done_import_json = json.dumps(done_meta, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
            new_export_json: str | None = None
            if export_meta is None:
                new_export_meta = {
                    "started_us": now_us,
                    "status": "in_progress",
                    "files": expected_digests,
                }
                new_export_json = json.dumps(
                    new_export_meta, ensure_ascii=False, sort_keys=True, separators=(",", ":")
                )

            def _mark(c: sqlite3.Connection) -> None:
                if done_import_json is not None:
                    c.execute(
                        "INSERT OR REPLACE INTO meta(key, value) VALUES ('legacy_import', ?)",
                        (done_import_json,),
                    )
                if new_export_json is not None:
                    c.execute(
                        "INSERT OR REPLACE INTO meta(key, value) VALUES ('export_legacy', ?)",
                        (new_export_json,),
                    )

            _run_tx(conn, _mark, error_cls=StateDbUnusableError, context=f"{db_path}: failed to record export state")

        # ---- Step 4: Atomically write missing legacy files ----
        _cleanup_stale_export_tmp(sdir)
        for name in LEGACY_FILES:
            if name not in expected_files:
                continue
            dst = sdir / name
            if os.path.lexists(dst):
                continue
            payload = expected_files[name]
            before_finish: Callable[[Path], None] | None = None
            if _hook is not None:
                hook_fn = _hook
                file_name = name

                def _bf(_tmp: Path, _fn: Callable[[str, str | None], None] = hook_fn, _n: str = file_name) -> None:
                    _fn("write_tmp", _n)

                before_finish = _bf
            _atomic_write_bytes(dst, payload, tmp_prefix=_EXPORT_TMP_PREFIX, before_finish_hook=before_finish)
            if _hook is not None:
                _hook("after_file", name)

        if _hook is not None:
            _hook("before_rename", None)
    except BaseException as exc:
        conn.close()
        if isinstance(exc, StateDbUnusableError):
            raise
        if isinstance(exc, (sqlite3.Error, OSError)):
            raise StateDbUnusableError(f"{db_path}: export-legacy failed: {exc}") from exc
        raise

    # ---- Step 5: Close connection, confirm zero sidecars, rename state.db ----
    conn.close()
    leftover_sidecars = [
        f"{STATE_DB_FILENAME}{sfx}"
        for sfx in _SIDECAR_SUFFIXES
        if os.path.lexists(sdir / f"{STATE_DB_FILENAME}{sfx}")
    ]
    if leftover_sidecars:
        raise StateDbUnusableError(
            f"{db_path}: sidecar file(s) {', '.join(leftover_sidecars)} remained after close; refusing rename"
        )
    archived_db = sdir / f"{STATE_DB_FILENAME}.exported-{int(time.time() * 1_000_000)}"
    try:
        _atomic_replace_retry(db_path, archived_db)
    except OSError as exc:
        raise StateDbUnusableError(f"{db_path}: failed to rename state.db: {exc}") from exc

    return ExportLegacyResult(
        exported_files=tuple(name for name in LEGACY_FILES if name in expected_files),
        archived_db_path=archived_db,
        state_keys=len(state_dict),
        intents_count=len(intents),
        host_meta_exported=host_meta is not None,
    )


def _verify_identity_and_schema_readonly(
    conn: sqlite3.Connection,
    db_path: Path,
    strategy_id: str,
) -> int:
    aid_row = conn.execute("PRAGMA application_id").fetchone()
    aid = int(aid_row[0]) if aid_row is not None else 0
    if aid != STATE_DB_APPLICATION_ID:
        raise StateDbUnusableError(
            f"{db_path}: unrecognized application_id 0x{aid:08x} (expected 0x{STATE_DB_APPLICATION_ID:08x})"
        )
    uv_row = conn.execute("PRAGMA user_version").fetchone()
    uv = int(uv_row[0]) if uv_row is not None else 0
    if uv < 1 or uv > STATE_DB_SCHEMA_VERSION:
        raise StateDbUnusableError(f"{db_path}: unsupported schema version {uv}")
    for tbl, expected_cols in _EXPECTED_TABLES.items():
        cols = [str(r[1]) for r in conn.execute(f"PRAGMA table_info({tbl})").fetchall()]
        if not cols or any(col not in cols for col in expected_cols):
            raise StateDbUnusableError(f"{db_path}: schema incomplete for table {tbl!r}")
    sid_row = conn.execute("SELECT value FROM meta WHERE key = 'strategy_id'").fetchone()
    got_sid = sid_row[0] if sid_row is not None else None
    if got_sid != strategy_id:
        raise StateDbUnusableError(
            f"{db_path}: strategy_id mismatch (expected {strategy_id!r}, got {got_sid!r})"
        )
    return uv


def dump_state_db(
    state_dir: Path,
    strategy_id: str,
    *,
    busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
    _after_snapshot_hook: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Read a consistent single-transaction snapshot of ``state.db`` under ``query_only=ON`` (D10)."""
    db_path = Path(state_dir) / STATE_DB_FILENAME
    if not db_path.is_file():
        raise StateDbUnusableError(f"{db_path}: state database does not exist")
    if db_path.stat().st_size == 0:
        raise StateDbUnusableError(f"{db_path}: database file is empty (0 bytes)")

    try:
        conn = sqlite3.connect(
            _file_uri(db_path, mode="rw"),
            uri=True,
            timeout=busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=True,
        )
    except sqlite3.Error as exc:
        raise StateDbUnusableError(f"{db_path}: cannot open database: {exc}") from exc

    try:
        conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
        conn.execute("PRAGMA query_only = ON")
        conn.execute("BEGIN")
        uv = _verify_identity_and_schema_readonly(conn, db_path, strategy_id)
        if _after_snapshot_hook is not None:
            _after_snapshot_hook()
        state_dict: dict[str, Any] = {}
        for k, raw_val in conn.execute("SELECT key, value FROM state_kv ORDER BY key").fetchall():
            try:
                state_dict[str(k)] = json.loads(str(raw_val))
            except ValueError as exc:
                raise StateDbUnusableError(f"{db_path}: corrupt JSON in state_kv for key {k!r}: {exc}") from exc
        intents = _load_intents_from_conn(conn, db_path)
        host_meta = _load_host_meta_from_conn(conn, db_path)
        legacy_import = _parse_meta_json(conn, db_path, "legacy_import")
        conn.execute("COMMIT")
        return {
            "schema_version": uv,
            "strategy_id": strategy_id,
            "state": state_dict,
            "intents": [
                {
                    "cid": r.cid,
                    "seq_epoch": r.seq_epoch,
                    "trading_day": r.trading_day,
                    "account_id": r.account_id,
                    "symbol": r.symbol,
                    "side": r.side,
                    "qty": r.qty,
                    "price_e4": r.price_e4,
                    "ts_us": r.ts_us,
                    "state": r.state,
                }
                for r in intents
            ],
            "host": (
                {
                    "seq_epoch": host_meta.seq_epoch,
                    "config_rev": host_meta.config_rev,
                    "run_id": host_meta.run_id,
                    "ts_us": host_meta.ts_us,
                }
                if host_meta is not None
                else None
            ),
            "legacy_import": legacy_import,
        }
    except BaseException as exc:
        try:
            if conn.in_transaction:
                conn.execute("ROLLBACK")
        except Exception:
            pass
        if isinstance(exc, StateDbError):
            raise
        if isinstance(exc, (sqlite3.Error, OSError)):
            raise StateDbUnusableError(f"{db_path}: dump failed: {exc}") from exc
        raise
    finally:
        conn.close()


def _fsync_file(path: Path) -> None:
    flags = os.O_RDWR if sys.platform == "win32" else os.O_RDONLY
    if sys.platform == "win32":
        flags |= os.O_BINARY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def backup_state_db(
    state_dir: Path,
    strategy_id: str,
    dest_path: Path,
    *,
    busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
    _after_backup_hook: Callable[[Path], None] | None = None,
) -> Path:
    """Create an online consistent backup of ``state.db`` via ``sqlite3.Connection.backup`` (D10)."""
    db_path = Path(state_dir) / STATE_DB_FILENAME
    dest = Path(dest_path)
    if not db_path.is_file():
        raise StateDbUnusableError(f"{db_path}: state database does not exist")
    if db_path.stat().st_size == 0:
        raise StateDbUnusableError(f"{db_path}: database file is empty (0 bytes)")
    if os.path.lexists(dest):
        raise StateDbUnusableError(f"{dest}: backup destination already exists")

    try:
        src_conn = sqlite3.connect(
            _file_uri(db_path, mode="rw"),
            uri=True,
            timeout=busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=True,
        )
    except sqlite3.Error as exc:
        raise StateDbUnusableError(f"{db_path}: cannot open database: {exc}") from exc

    tmp = dest.parent / f"{dest.name}.tmp-{os.getpid()}"
    tmp_created = False
    try:
        src_conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
        src_conn.execute("PRAGMA query_only = ON")
        _verify_identity_and_schema_readonly(src_conn, db_path, strategy_id)

        dest.parent.mkdir(parents=True, exist_ok=True)
        if os.path.lexists(tmp):
            tmp.unlink(missing_ok=True)
        _precreate_private_file(tmp)
        tmp_created = True

        dst_conn = sqlite3.connect(
            _file_uri(tmp, mode="rw"),
            uri=True,
            timeout=busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=True,
        )
        try:
            src_conn.backup(dst_conn)
        finally:
            dst_conn.close()

        if _after_backup_hook is not None:
            _after_backup_hook(tmp)

        chk_conn = sqlite3.connect(
            _file_uri(tmp, mode="rw"),
            uri=True,
            timeout=busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=True,
        )
        try:
            chk_conn.execute("PRAGMA query_only = ON")
            qc_rows = chk_conn.execute("PRAGMA quick_check").fetchall()
            if qc_rows != [("ok",)]:
                raise StateDbUnusableError(f"{dest}: backup integrity check failed: {qc_rows!r}")
        finally:
            chk_conn.close()

        _fsync_file(tmp)
        _atomic_replace_retry(tmp, dest)
        tmp_created = False
        return dest
    except BaseException as exc:
        if tmp_created:
            for suffix in ("", *_SIDECAR_SUFFIXES):
                p = Path(f"{tmp}{suffix}")
                try:
                    p.unlink(missing_ok=True)
                except OSError:
                    pass
        if isinstance(exc, StateDbError):
            raise
        if isinstance(exc, (sqlite3.Error, OSError)):
            raise StateDbUnusableError(f"{dest}: online backup failed: {exc}") from exc
        raise
    finally:
        src_conn.close()


__all__ = [
    "DEFAULT_BUSY_TIMEOUT_MS",
    "DEFAULT_JOURNAL_SIZE_LIMIT",
    "ExportLegacyResult",
    "HostMetaRecord",
    "IntentRecord",
    "LEGACY_FILES",
    "LegacyImportReport",
    "STATE_DB_APPLICATION_ID",
    "STATE_DB_FILENAME",
    "STATE_DB_SCHEMA_VERSION",
    "SqliteIntentStore",
    "SqliteStateStore",
    "StateDb",
    "StateDbError",
    "StateDbUnusableError",
    "backup_state_db",
    "dump_state_db",
    "export_legacy",
]
