"""Per-strategy local SQLite state database (``<state_root>/<sid>/state.db``).

Stores strategy KV state (``state_kv``), pre-trade order intents (``intents``), and host recovery metadata
(``host_meta``) in a single WAL + ``synchronous=FULL`` SQLite file with short explicit transactions.
Pure stdlib + ``qgw_strategy.api`` only — never imports ``qmt_gateway`` or ``logsink``.
"""

from __future__ import annotations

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

_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")
_WIN_REPLACE_RETRY_ERRS = frozenset({5, 32})  # ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION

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


def _file_uri(path: Path, *, mode: str) -> str:
    return f"{path.resolve().as_uri()}?mode={mode}"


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


def _check_orphan_sidecars(state_dir: Path, db_path: Path) -> None:
    found = [
        f"{STATE_DB_FILENAME}{sfx}"
        for sfx in _SIDECAR_SUFFIXES
        if os.path.lexists(state_dir / f"{STATE_DB_FILENAME}{sfx}")
    ]
    if found:
        raise StateDbUnusableError(
            f"{db_path}: orphaned sidecar file(s) {', '.join(found)} present without {STATE_DB_FILENAME}; "
            "handle state.db, state.db-wal, state.db-shm, and state.db-journal together"
        )


def _create_empty_db_temp(
    tmp_path: Path,
    strategy_id: str,
    *,
    busy_timeout_ms: int,
    now_us: int,
) -> None:
    _precreate_private_file(tmp_path)
    conn = sqlite3.connect(
        _file_uri(tmp_path, mode="rw"),
        uri=True,
        timeout=busy_timeout_ms / 1000.0,
        isolation_level=None,
        check_same_thread=True,
    )
    try:
        conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
        conn.execute("PRAGMA journal_mode = DELETE")
        conn.execute("PRAGMA synchronous = FULL")

        def _init(c: sqlite3.Connection) -> None:
            for stmt in _DDL_STATEMENTS:
                c.execute(stmt)
            c.execute(
                "INSERT INTO meta(key, value) VALUES ('strategy_id', ?), ('created_us', ?)",
                (strategy_id, str(now_us)),
            )

        _run_tx(conn, _init, error_cls=StateDbUnusableError, context=f"{tmp_path}: database initialization failed")
    finally:
        conn.close()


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
    sid_row = conn.execute("SELECT value FROM meta WHERE key = 'strategy_id'").fetchone()
    got_sid = sid_row[0] if sid_row is not None else None
    if got_sid != strategy_id:
        raise StateDbUnusableError(
            f"{db_path}: strategy_id mismatch (expected {strategy_id!r}, got {got_sid!r})"
        )
    return uv


def _inspect_existing_readonly(
    conn: sqlite3.Connection,
    db_path: Path,
    strategy_id: str,
) -> tuple[int, dict[str, Any], dict[str, str]]:
    """Run D3 step 2 checks under ``PRAGMA query_only = ON`` without mutating the database."""
    conn.execute("PRAGMA query_only = ON")
    uv = _verify_identity_and_schema_readonly(conn, db_path, strategy_id)

    qc_rows = conn.execute("PRAGMA quick_check").fetchall()
    if qc_rows != [("ok",)]:
        raise StateDbUnusableError(f"{db_path}: PRAGMA quick_check failed: {qc_rows!r}")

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

    return uv, initial_state, initial_encoded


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
        busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
    ) -> None:
        self.db_path = db_path
        self.strategy_id = strategy_id
        self.busy_timeout_ms = busy_timeout_ms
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
    ) -> StateDb:
        sdir = Path(state_dir)
        db_path = sdir / STATE_DB_FILENAME
        _ensure_private_dir(sdir)

        if not os.path.lexists(db_path):
            _check_orphan_sidecars(sdir, db_path)
            _cleanup_stale_new_files(sdir)
            tmp_path = sdir / f"{STATE_DB_FILENAME}.new-{os.getpid()}"
            now_us = int(time.time() * 1_000_000)
            try:
                _create_empty_db_temp(
                    tmp_path,
                    strategy_id,
                    busy_timeout_ms=busy_timeout_ms,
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

        return cls._open_existing(db_path, strategy_id, busy_timeout_ms=busy_timeout_ms)

    @classmethod
    def _open_existing(
        cls,
        db_path: Path,
        strategy_id: str,
        *,
        busy_timeout_ms: int,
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

        try:
            # Step 1: busy_timeout immediately on connect.
            conn.execute(f"PRAGMA busy_timeout = {busy_timeout_ms}")
            # Step 2: read-only verification before touching WAL header.
            uv, initial_state, initial_encoded = _inspect_existing_readonly(conn, db_path, strategy_id)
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
            # Step 5: write probe (catches read-only files, full disk, or held write locks before connecting).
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


def dump_state_db(
    state_dir: Path,
    strategy_id: str,
    *,
    busy_timeout_ms: int = DEFAULT_BUSY_TIMEOUT_MS,
    _after_snapshot_hook: Callable[[], None] | None = None,
) -> dict[str, Any]:
    """Read a consistent single-transaction snapshot of ``state.db`` under ``query_only=ON``."""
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
    "HostMetaRecord",
    "IntentRecord",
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
]
