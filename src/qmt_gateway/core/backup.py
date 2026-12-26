"""Locked SQLite backups, pre-migration snapshots, and offline restore/rollback helpers (§5.3, B1).

Every published backup is created from an independent read-only connection via ``sqlite3.Connection.backup()``,
sealed with a ``GLOBAL`` pause lock (``reason='RESTORE_PENDING'``), a rotated seq epoch (``meta.db_uuid`` removed),
and—for v3+ schemas—revoked/cleared ``strategy_credentials`` scrubbed via ``PRAGMA secure_delete = ON`` +
``VACUUM`` so zero credential ``K`` bytes remain anywhere in the published file. ``system_secrets`` (e.g. market-data
API keys) is emptied the same way in every published file, including raw copies of already-locked databases.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from qmt_gateway.storage.db import (
    acquire_db_lifecycle_lock,
    canonical_db_path,
    enable_and_verify_recursive_triggers,
)
from qmt_gateway.storage.fs_perms import (
    check_dir_permissions,
    ensure_private_dir,
    tighten_file_permissions,
)
from qmt_gateway.storage.seq_epoch import rotate_seq_epoch_in_tx

log = logging.getLogger("qmt_gateway.core.backup")

RESTORE_CONFIRM_PHRASE = "RESTORE-OK"
DEFAULT_BACKUP_RETAIN = 30
_TERMINAL_ORDER_STATES = ("FILLED", "CANCELLED", "REJECTED", "EXPIRED")
_BACKUP_FILENAME_RE = re.compile(
    r"^qgw-backup-(?P<ident>[0-9a-f]{12})-[A-Za-z0-9_-]+-v\d+(?:-raw)?-\d+-[0-9a-f]{8}\.db$"
)


def backup_db_ident(db_path: Path) -> str:
    """Deterministic 12-hex identity derived from the canonical source database path."""
    return hashlib.sha256(str(canonical_db_path(db_path)).encode("utf-8")).hexdigest()[:12]


class BackupError(RuntimeError):
    """Raised when a locked backup cannot be created or verified."""


@dataclass(frozen=True, slots=True)
class BackupResult:
    backup_path: Path | None
    backup_id: str | None
    user_version: int
    raw_copy_preserved: bool = False
    skipped: bool = False
    skip_reason: str | None = None


@dataclass(frozen=True, slots=True)
class RestoreStatus:
    db_path: Path
    user_version: int
    db_uuid: str | None
    restore_pending: str | None
    restore_prev_global: dict[str, Any] | None
    restore_target_global: dict[str, Any] | None
    global_paused: bool
    global_reason: str | None
    global_actor: str | None
    open_orders_count: int
    active_credentials_count: int
    restore_items_by_state: dict[str, int]


@dataclass(frozen=True, slots=True)
class BackupVerification:
    ok: bool
    user_version: int
    integrity_ok: bool
    foreign_key_violations: int
    restore_pending: str | None
    global_locked: bool
    db_uuid_present: bool
    leaked_credential_rows: int
    errors: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class RestoreReleaseResult:
    batch_id: str
    restored_global_paused: bool
    restored_global_reason: str | None


def default_backup_dir(db_path: str | Path, configured: str = "") -> Path:
    if configured.strip():
        return Path(configured)
    resolved = canonical_db_path(db_path)
    return resolved.parent / "backups"


def _fsync_file(path: Path) -> None:
    flags = os.O_RDWR
    if sys.platform == "win32":
        flags |= os.O_BINARY
    fd = os.open(path, flags)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _fsync_dir(path: Path) -> None:
    if os.name != "posix":
        return
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _unlink_quiet(path: Path) -> None:
    try:
        path.unlink(missing_ok=True)
    except OSError:
        pass


def _cleanup_sidecars(path: Path) -> None:
    base = str(path)
    _unlink_quiet(Path(base + "-wal"))
    _unlink_quiet(Path(base + "-shm"))


def _read_meta_key(conn: sqlite3.Connection, key: str) -> str | None:
    row = conn.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return str(row[0]) if row is not None else None


def _upsert_meta(conn: sqlite3.Connection, key: str, value: str) -> None:
    conn.execute(
        "INSERT INTO meta(key, value) VALUES(?, ?) "
        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def _table_names(conn: sqlite3.Connection) -> set[str]:
    return {str(r[0]) for r in conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}


def _verify_sqlite_integrity(conn: sqlite3.Connection) -> None:
    rows = conn.execute("PRAGMA integrity_check").fetchall()
    if len(rows) != 1 or str(rows[0][0]).lower() != "ok":
        raise BackupError(f"backup integrity_check failed: {[str(r[0]) for r in rows[:5]]}")
    fk = conn.execute("PRAGMA foreign_key_check").fetchall()
    if fk:
        raise BackupError(f"backup foreign_key_check failed: {len(fk)} violation(s)")


def _prune_old_backups(backup_dir: Path, retain: int, *, db_ident: str, source_db: Path) -> None:
    """Prune only backups created by this gateway for ``db_ident``; never touch user files, other DBs, or source_db."""
    if retain <= 0:
        return
    src_real = canonical_db_path(source_db)
    matched: list[Path] = []
    for p in backup_dir.iterdir():
        if p.is_symlink() or not p.is_file():
            continue
        m = _BACKUP_FILENAME_RE.fullmatch(p.name)
        if m is None or m.group("ident") != db_ident:
            continue
        if canonical_db_path(p) == src_real:
            continue
        matched.append(p)
    matched.sort(key=lambda p: (p.stat().st_mtime_ns, p.name), reverse=True)
    for old in matched[retain:]:
        _unlink_quiet(old)


def create_locked_backup(
    db_path: str | Path,
    backup_dir: str | Path,
    *,
    tag: str = "pre-migrate",
    now_us: int | None = None,
    retain: int = DEFAULT_BACKUP_RETAIN,
) -> BackupResult:
    """Atomically create a consistent, locked SQLite backup of ``db_path`` inside ``backup_dir``.

    Raises :class:`BackupError` on any I/O, SQLite, verification, or permission failure so callers
    (such as pre-migration hooks) can refuse to mutate the live database.
    """
    if str(db_path) == ":memory:":
        return BackupResult(None, None, 0, skipped=True, skip_reason="in_memory")

    ts_us = now_us if now_us is not None else int(time.time() * 1_000_000)
    src_path = canonical_db_path(db_path)
    if not src_path.is_file():
        raise BackupError(f"source database file does not exist: {src_path}")

    bdir = Path(backup_dir)
    if canonical_db_path(bdir) == src_path.parent:
        raise BackupError("backup_dir must differ from the source database directory")
    db_ident = backup_db_ident(src_path)
    try:
        ensure_private_dir(bdir)
    except OSError as exc:
        raise BackupError(f"cannot create backup directory {bdir}: {exc}") from exc

    dir_warn = check_dir_permissions(bdir)
    if dir_warn is not None:
        log.warning("%s", dir_warn)

    tmp_name = f".tmp-{tag}-{ts_us}-{uuid.uuid4().hex[:8]}.db"
    tmp_path = bdir / tmp_name
    src_conn: sqlite3.Connection | None = None
    dst_conn: sqlite3.Connection | None = None
    try:
        # Open source read-only so we never contend with or mutate the live WAL writer.
        src_conn = sqlite3.connect(f"{src_path.as_uri()}?mode=ro", uri=True, isolation_level=None)
        src_conn.execute("PRAGMA query_only = ON")
        src_conn.execute("PRAGMA busy_timeout = 5000")

        src_ver = int(src_conn.execute("PRAGMA user_version").fetchone()[0])
        src_tables = _table_names(src_conn)
        if "meta" not in src_tables or "risk_switches" not in src_tables:
            raise BackupError(f"source database is not a valid qmt-gateway database: {src_path}")
        existing_pending = _read_meta_key(src_conn, "restore_pending")

        if existing_pending is not None and not tag.startswith("pre-migrate"):
            return BackupResult(
                backup_path=None,
                backup_id=existing_pending,
                user_version=src_ver,
                skipped=True,
                skip_reason="restore_pending",
            )

        # Exclusively create temp file with 0600 on POSIX before opening in sqlite3.
        fd = os.open(tmp_path, os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        os.close(fd)

        dst_conn = sqlite3.connect(str(tmp_path), isolation_level=None)
        src_conn.backup(dst_conn)
        src_conn.close()
        src_conn = None

        dst_conn.execute("PRAGMA busy_timeout = 5000")
        dst_conn.execute("PRAGMA foreign_keys = ON")
        enable_and_verify_recursive_triggers(dst_conn)
        dst_conn.execute("PRAGMA secure_delete = ON")

        if existing_pending is not None:
            # Upgrading an already-locked v2 backup: keep a raw copy (preserve batch_id & lock) minus system secrets.
            dst_conn.execute("PRAGMA journal_mode = DELETE")
            if "system_secrets" in _table_names(dst_conn):
                dst_conn.execute("DELETE FROM system_secrets")
                dst_conn.execute("VACUUM")
            _verify_sqlite_integrity(dst_conn)
            dst_conn.close()
            dst_conn = None
            _cleanup_sidecars(tmp_path)
            _fsync_file(tmp_path)
            tighten_file_permissions(tmp_path, strict=True)
            final_name = f"qgw-backup-{db_ident}-{tag}-v{src_ver}-raw-{ts_us}-{uuid.uuid4().hex[:8]}.db"
            final_path = bdir / final_name
            os.replace(tmp_path, final_path)
            _fsync_dir(bdir)
            _prune_old_backups(bdir, retain, db_ident=db_ident, source_db=src_path)
            return BackupResult(
                backup_path=final_path,
                backup_id=existing_pending,
                user_version=src_ver,
                raw_copy_preserved=True,
            )

        backup_id = f"{tag}-{ts_us}-{uuid.uuid4().hex[:8]}"
        dst_tables = _table_names(dst_conn)
        dst_conn.execute("BEGIN IMMEDIATE")
        try:
            prev_row = dst_conn.execute(
                "SELECT paused, reason, actor, ts_us FROM risk_switches WHERE scope = 'GLOBAL' AND scope_id = '*'"
            ).fetchone()
            if prev_row is not None:
                prev_obj: dict[str, Any] = {
                    "exists": True,
                    "paused": bool(int(prev_row[0])),
                    "reason": prev_row[1],
                    "actor": prev_row[2],
                    "ts_us": int(prev_row[3]),
                }
            else:
                prev_obj = {"exists": False, "paused": False, "reason": None, "actor": None, "ts_us": 0}
            _upsert_meta(
                dst_conn,
                "restore_prev_global",
                json.dumps(prev_obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
            )
            dst_conn.execute(
                "INSERT INTO risk_switches(scope, scope_id, paused, reason, actor, ts_us) "
                "VALUES('GLOBAL', '*', 1, 'RESTORE_PENDING', 'system:backup', ?) "
                "ON CONFLICT(scope, scope_id) DO UPDATE SET "
                "paused = excluded.paused, reason = excluded.reason, "
                "actor = excluded.actor, ts_us = excluded.ts_us",
                (ts_us,),
            )
            _upsert_meta(dst_conn, "restore_pending", backup_id)

            rotate_seq_epoch_in_tx(dst_conn)

            # v3+ hygiene: clear clean-stop marker, reset desired/action, strip ALL credentials K.
            dst_conn.execute("DELETE FROM meta WHERE key = 'spm_clean_stop_us'")
            if "strategy_desired" in dst_tables:
                dst_conn.execute(
                    "UPDATE strategy_desired SET desired = 'stopped', action = 'none', "
                    "target_rev = NULL, run_id = NULL, updated_us = ?",
                    (ts_us,),
                )
            if "strategy_credentials" in dst_tables:
                dst_conn.execute(
                    "UPDATE strategy_credentials SET state = 'REVOKED', key_hex = NULL, updated_us = ?",
                    (ts_us,),
                )
            if "system_secrets" in dst_tables:
                dst_conn.execute("DELETE FROM system_secrets")
            dst_conn.execute("COMMIT")
        except BaseException:
            if dst_conn.in_transaction:
                dst_conn.execute("ROLLBACK")
            raise

        # Scrub free pages so zero bytes of K or system secrets remain in the published backup file.
        dst_conn.execute("PRAGMA journal_mode = DELETE")
        dst_conn.execute("VACUUM")
        _verify_sqlite_integrity(dst_conn)
        dst_conn.close()
        dst_conn = None

        _cleanup_sidecars(tmp_path)
        _fsync_file(tmp_path)
        tighten_file_permissions(tmp_path, strict=True)

        final_name = f"qgw-backup-{db_ident}-{tag}-v{src_ver}-{ts_us}-{uuid.uuid4().hex[:8]}.db"
        final_path = bdir / final_name
        os.replace(tmp_path, final_path)
        _fsync_dir(bdir)
        _prune_old_backups(bdir, retain, db_ident=db_ident, source_db=src_path)
        return BackupResult(
            backup_path=final_path,
            backup_id=backup_id,
            user_version=src_ver,
        )
    except BackupError:
        raise
    except Exception as exc:
        raise BackupError(f"failed to create locked backup of {src_path}: {exc}") from exc
    finally:
        if src_conn is not None:
            try:
                src_conn.close()
            except sqlite3.Error:
                pass
        if dst_conn is not None:
            try:
                dst_conn.close()
            except sqlite3.Error:
                pass
        _cleanup_sidecars(tmp_path)
        _unlink_quiet(tmp_path)


def inspect_restore_status(db_path: str | Path) -> RestoreStatus:
    """Read-only inspection of restore lock, GLOBAL pause switch, open orders, and restore_items."""
    path = canonical_db_path(db_path)
    if not path.is_file():
        raise BackupError(f"database file not found: {path}")
    conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, isolation_level=None)
    try:
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        tables = _table_names(conn)
        if not {"meta", "risk_switches", "orders"} <= tables:
            raise BackupError(f"not a qmt-gateway database: {path}")
        ver = int(conn.execute("PRAGMA user_version").fetchone()[0])
        db_uuid = _read_meta_key(conn, "db_uuid")
        pending = _read_meta_key(conn, "restore_pending")
        prev_raw = _read_meta_key(conn, "restore_prev_global")
        target_raw = _read_meta_key(conn, "restore_target_global")
        prev_obj = json.loads(prev_raw) if prev_raw else None
        target_obj = json.loads(target_raw) if target_raw else None

        g_row = conn.execute(
            "SELECT paused, reason, actor FROM risk_switches WHERE scope = 'GLOBAL' AND scope_id = '*'"
        ).fetchone()
        g_paused = bool(int(g_row[0])) if g_row is not None else False
        g_reason = str(g_row[1]) if g_row is not None and g_row[1] is not None else None
        g_actor = str(g_row[2]) if g_row is not None and g_row[2] is not None else None

        placeholders = ",".join("?" for _ in _TERMINAL_ORDER_STATES)
        open_cnt = int(
            conn.execute(
                f"SELECT COUNT(*) FROM orders WHERE state NOT IN ({placeholders})",
                _TERMINAL_ORDER_STATES,
            ).fetchone()[0]
        )
        active_creds = 0
        if "strategy_credentials" in tables:
            active_creds = int(
                conn.execute(
                    "SELECT COUNT(*) FROM strategy_credentials WHERE state = 'ACTIVE' OR key_hex IS NOT NULL"
                ).fetchone()[0]
            )
        items_by_state: dict[str, int] = {}
        if "restore_items" in tables and pending is not None:
            for st, cnt in conn.execute(
                "SELECT state, COUNT(*) FROM restore_items WHERE batch_id = ? GROUP BY state",
                (pending,),
            ):
                items_by_state[str(st)] = int(cnt)
        return RestoreStatus(
            db_path=path,
            user_version=ver,
            db_uuid=db_uuid,
            restore_pending=pending,
            restore_prev_global=prev_obj if isinstance(prev_obj, dict) else None,
            restore_target_global=target_obj if isinstance(target_obj, dict) else None,
            global_paused=g_paused,
            global_reason=g_reason,
            global_actor=g_actor,
            open_orders_count=open_cnt,
            active_credentials_count=active_creds,
            restore_items_by_state=items_by_state,
        )
    finally:
        conn.close()


def verify_backup(backup_path: str | Path) -> BackupVerification:
    """Verify integrity, foreign keys, restore lock, seq-epoch rotation, and zero leaked credentials."""
    path = canonical_db_path(backup_path)
    if not path.is_file():
        raise BackupError(f"backup file not found: {path}")
    errors: list[str] = []
    conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, isolation_level=None)
    try:
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA busy_timeout = 5000")
        ver = int(conn.execute("PRAGMA user_version").fetchone()[0])
        ic_rows = conn.execute("PRAGMA integrity_check").fetchall()
        integrity_ok = len(ic_rows) == 1 and str(ic_rows[0][0]).lower() == "ok"
        if not integrity_ok:
            errors.append("integrity_check failed")
        fk_rows = conn.execute("PRAGMA foreign_key_check").fetchall()
        fk_cnt = len(fk_rows)
        if fk_cnt > 0:
            errors.append(f"foreign_key_check found {fk_cnt} violation(s)")

        tables = _table_names(conn)
        pending = _read_meta_key(conn, "restore_pending") if "meta" in tables else None
        if not pending:
            errors.append("meta.restore_pending is missing")
        db_uuid_present = (_read_meta_key(conn, "db_uuid") is not None) if "meta" in tables else False
        if db_uuid_present:
            errors.append("meta.db_uuid should be removed (seq_epoch not rotated)")

        g_row = (
            conn.execute(
                "SELECT paused, reason FROM risk_switches WHERE scope = 'GLOBAL' AND scope_id = '*'"
            ).fetchone()
            if "risk_switches" in tables
            else None
        )
        global_locked = bool(g_row is not None and int(g_row[0]) == 1 and str(g_row[1]) == "RESTORE_PENDING")
        if not global_locked:
            errors.append("GLOBAL risk switch is not locked with RESTORE_PENDING")

        leaked = 0
        if "strategy_credentials" in tables:
            leaked = int(
                conn.execute(
                    "SELECT COUNT(*) FROM strategy_credentials WHERE state = 'ACTIVE' OR key_hex IS NOT NULL"
                ).fetchone()[0]
            )
            if leaked > 0:
                errors.append(f"strategy_credentials still contains {leaked} active/non-null row(s)")
        if "system_secrets" in tables:
            sys_leaked = int(conn.execute("SELECT COUNT(*) FROM system_secrets").fetchone()[0])
            if sys_leaked > 0:
                errors.append(f"system_secrets still contains {sys_leaked} row(s)")
                leaked += sys_leaked

        return BackupVerification(
            ok=not errors,
            user_version=ver,
            integrity_ok=integrity_ok,
            foreign_key_violations=fk_cnt,
            restore_pending=pending,
            global_locked=global_locked,
            db_uuid_present=db_uuid_present,
            leaked_credential_rows=leaked,
            errors=tuple(errors),
        )
    finally:
        conn.close()


def release_restore_lock(
    db_path: str | Path,
    *,
    confirm: str,
    actor: str = "cli:restore_admin",
    force_with_open_orders: bool = False,
    now_us: int | None = None,
) -> RestoreReleaseResult:
    """Offline release of ``meta.restore_pending`` (for v2 rollback or offline operator recovery, §5.3).

    Acquires the DB lifecycle lock so a running Gateway cannot be modified concurrently.
    """
    if confirm != RESTORE_CONFIRM_PHRASE:
        raise BackupError(f"confirmation phrase mismatch: pass {RESTORE_CONFIRM_PHRASE!r}")
    path = canonical_db_path(db_path)
    if not path.is_file():
        raise BackupError(f"database file not found: {path}")
    ts_us = now_us if now_us is not None else int(time.time() * 1_000_000)

    lock = acquire_db_lifecycle_lock(path)
    try:
        conn = sqlite3.connect(str(path), isolation_level=None)
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            conn.execute("PRAGMA foreign_keys = ON")
            enable_and_verify_recursive_triggers(conn)
            tables = _table_names(conn)
            if not {"meta", "risk_switches", "orders", "audit_log"} <= tables:
                raise BackupError(f"not a qmt-gateway database: {path}")

            conn.execute("BEGIN IMMEDIATE")
            try:
                batch_id = _read_meta_key(conn, "restore_pending")
                if not batch_id:
                    raise BackupError("database is not locked with meta.restore_pending")

                if not force_with_open_orders:
                    placeholders = ",".join("?" for _ in _TERMINAL_ORDER_STATES)
                    open_cnt = int(
                        conn.execute(
                            f"SELECT COUNT(*) FROM orders WHERE state NOT IN ({placeholders})",
                            _TERMINAL_ORDER_STATES,
                        ).fetchone()[0]
                    )
                    if open_cnt > 0:
                        raise BackupError(
                            f"refusing to release restore lock while {open_cnt} non-terminal order(s) remain"
                        )

                target_raw = _read_meta_key(conn, "restore_target_global")
                prev_raw = _read_meta_key(conn, "restore_prev_global")
                target_obj: dict[str, Any] | None = None
                if target_raw:
                    parsed_t = json.loads(target_raw)
                    if not isinstance(parsed_t, dict) or parsed_t.get("batch_id") != batch_id:
                        raise BackupError("RESTORE_BATCH_MISMATCH: restore_target_global.batch_id != restore_pending")
                    target_obj = parsed_t
                elif prev_raw:
                    parsed_p = json.loads(prev_raw)
                    if isinstance(parsed_p, dict):
                        target_obj = parsed_p

                if target_obj is not None and target_obj.get("exists", True):
                    restored_paused = bool(target_obj.get("paused", False))
                    restored_reason = target_obj.get("reason")
                    restored_actor = target_obj.get("actor") or actor
                    conn.execute(
                        "INSERT INTO risk_switches(scope, scope_id, paused, reason, actor, ts_us) "
                        "VALUES('GLOBAL', '*', ?, ?, ?, ?) "
                        "ON CONFLICT(scope, scope_id) DO UPDATE SET "
                        "paused = excluded.paused, reason = excluded.reason, "
                        "actor = excluded.actor, ts_us = excluded.ts_us",
                        (1 if restored_paused else 0, restored_reason, restored_actor, ts_us),
                    )
                else:
                    restored_paused = False
                    restored_reason = None
                    conn.execute("DELETE FROM risk_switches WHERE scope = 'GLOBAL' AND scope_id = '*'")

                conn.execute(
                    "DELETE FROM meta WHERE key IN ('restore_pending', 'restore_prev_global', 'restore_target_global')"
                )
                detail = json.dumps(
                    {
                        "batch_id": batch_id,
                        "restored_global_paused": restored_paused,
                        "restored_global_reason": restored_reason,
                    },
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                )
                conn.execute(
                    "INSERT INTO audit_log(ts_us, actor, action, target, detail_json) VALUES(?, ?, ?, ?, ?)",
                    (ts_us, actor, "RESTORE_LOCK_RELEASED", "GLOBAL:*", detail),
                )
                conn.execute("COMMIT")
                return RestoreReleaseResult(
                    batch_id=batch_id,
                    restored_global_paused=restored_paused,
                    restored_global_reason=restored_reason if isinstance(restored_reason, str) else None,
                )
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK")
                raise
        finally:
            conn.close()
    finally:
        lock.release()
