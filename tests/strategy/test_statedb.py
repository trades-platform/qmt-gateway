"""Unit, crash, concurrency and permission tests for ``qgw_strategy.statedb`` (Tasks 1.1 & 1.2)."""

from __future__ import annotations

import json
import os
import random
import shutil
import sqlite3
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from qgw_strategy.cli import main as cli_main
from qgw_strategy.live import IntentRecord as LiveIntentRecord
from qgw_strategy.logsink import ProcessLock
from qgw_strategy.statedb import (
    STATE_DB_APPLICATION_ID,
    STATE_DB_FILENAME,
    HostMetaRecord,
    IntentRecord,
    StateDb,
    StateDbError,
    StateDbUnusableError,
    _run_tx,
    backup_state_db,
    dump_state_db,
)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent


def _intent(cid: str, *, ts_us: int = 1000, price_e4: int = 12_680, state: str = "SENT") -> IntentRecord:
    return IntentRecord(
        cid=cid,
        seq_epoch="db-11111111111111111111111111111111",
        trading_day="20261228",
        account_id="acc_a",
        symbol="510300.SH",
        side="BUY",
        qty=100,
        price_e4=price_e4,
        ts_us=ts_us,
        state=state,
    )


def _sub_env() -> dict[str, str]:
    env = dict(os.environ)
    env["PYTHONPATH"] = f"{REPO_ROOT / 'src'}{os.pathsep}{REPO_ROOT}"
    return env


def test_state_intents_and_host_meta_crud(tmp_path: Path) -> None:
    assert LiveIntentRecord is IntentRecord
    sdir = tmp_path / "s1"

    with StateDb.open(sdir, "s1") as db:
        assert db.load_host_meta() is None
        db.state.set("a", {"nested": [1, "中文"]})
        db.state.set("b", 42)
        db.state.save()
        # Unsaved mutation must not survive reopen.
        db.state.set("unsaved", True)

    with StateDb.open(sdir, "s1") as db:
        assert db.state.data == {"a": {"nested": [1, "中文"]}, "b": 42}
        del db.state.data["b"]
        db.state.save()

        # Non-serializable value / lone UTF-8 surrogate names the offending key; non-str key raises TypeError.
        db.state.set("bad_val", object())
        with pytest.raises(TypeError, match="bad_val"):
            db.state.save()
        db.state.data.pop("bad_val")
        db.state.set("bad_utf8", "\ud800")
        with pytest.raises(ValueError, match="bad_utf8"):
            db.state.save()
        db.state.data.pop("bad_utf8")
        db.state.data[123] = "nope"  # type: ignore[index]
        with pytest.raises(TypeError, match="str"):
            db.state.save()
        db.state.data.pop(123)  # type: ignore[call-overload]
        db.state.set("c", "ok")
        db.state.save()

        # Intents: overwrite by cid, sorted by (ts_us, cid), exact int price_e4, atomic compact.
        db.intents.append_sync(_intent("cid-b", ts_us=200, price_e4=13_000))
        db.intents.append_sync(_intent("cid-a", ts_us=200, price_e4=12_500))
        db.intents.append_sync(_intent("cid-c", ts_us=100, price_e4=11_111))
        db.intents.append_sync(_intent("cid-a", ts_us=200, price_e4=12_680, state="ABANDONED"))
        loaded = db.intents.load_all()
        assert [(r.cid, r.price_e4, r.state) for r in loaded] == [
            ("cid-c", 11_111, "SENT"),
            ("cid-a", 12_680, "ABANDONED"),
            ("cid-b", 13_000, "SENT"),
        ]
        assert type(loaded[0].price_e4) is int
        db.intents.compact_atomic([loaded[1]])
        assert [r.cid for r in db.intents.load_all()] == ["cid-a"]

        # Host meta + state atomic start commit; failed serialization leaves both unchanged.
        db.state.set("broken_start", object())
        with pytest.raises(TypeError, match="broken_start"):
            db.commit_start(seq_epoch="db-aaa", config_rev=2, run_id="run-1", ts_us=999)
        assert db.load_host_meta() is None
        db.state.data.pop("broken_start")
        db.state.set("after_start", 7)
        db.commit_start(seq_epoch="db-aaa", config_rev=2, run_id="run-1", ts_us=999)

    with StateDb.open(sdir, "s1") as db:
        assert db.state.data == {"a": {"nested": [1, "中文"]}, "c": "ok", "after_start": 7}
        assert db.load_host_meta() == HostMetaRecord(seq_epoch="db-aaa", config_rev=2, run_id="run-1", ts_us=999)


def test_transaction_mid_failure_begin_failure_and_auto_rollback(tmp_path: Path) -> None:
    sdir = tmp_path / "s_tx"
    with StateDb.open(sdir, "s_tx") as db:
        db.state.set("k", "v0")
        db.state.save()
        conn = db._require_conn()

        # 1. Exception raised AFTER partial write inside tx -> original exception preserved, rolled back, next write ok.
        def _mid_fail(c: sqlite3.Connection) -> None:
            c.execute("INSERT OR REPLACE INTO state_kv(key, value) VALUES ('k', '\"partial\"')")
            raise RuntimeError("injected mid-tx failure")

        with pytest.raises(RuntimeError, match="injected mid-tx failure"):
            _run_tx(conn, _mid_fail)
        assert not conn.in_transaction
        assert conn.execute("SELECT value FROM state_kv WHERE key = 'k'").fetchone() == ('"v0"',)

        # 2. SQLite auto-rollback (ON CONFLICT ROLLBACK) -> in_transaction is already False; no masking ROLLBACK error.
        conn.execute("CREATE TEMP TABLE t_auto (x INTEGER PRIMARY KEY ON CONFLICT ROLLBACK)")
        conn.execute("INSERT INTO t_auto VALUES (1)")
        with pytest.raises(StateDbError) as exc_auto:
            _run_tx(conn, lambda c: c.execute("INSERT INTO t_auto VALUES (1)"))
        assert not conn.in_transaction
        assert "UNIQUE" in str(exc_auto.value) or "constraint" in str(exc_auto.value).lower()

        # 3. BEGIN failure (read-only query_only & closed connection) -> no redundant ROLLBACK masking error.
        conn.execute("PRAGMA query_only = ON")
        try:
            with pytest.raises(StateDbError, match="readonly"):
                _run_tx(conn, lambda c: None)
            assert not conn.in_transaction
        finally:
            conn.execute("PRAGMA query_only = OFF")

        c_closed = sqlite3.connect(":memory:", isolation_level=None)
        c_closed.close()
        with pytest.raises(StateDbError, match="closed"):
            _run_tx(c_closed, lambda c: None)

        # Subsequent normal write succeeds cleanly.
        db.state.set("k", "v1")
        db.state.save()

    with StateDb.open(sdir, "s_tx") as db:
        assert db.state.get("k") == "v1"


def test_first_boot_is_wal_full_probed_and_failed_publish_cleans_temp(tmp_path: Path) -> None:
    sdir = tmp_path / "s_new"
    db_path = sdir / STATE_DB_FILENAME

    # Failed publish leaves no state.db at official path; next open cleans leftover temp file and succeeds.
    def _abort_publish(tmp_file: Path) -> None:
        assert tmp_file.is_file()
        raise RuntimeError("simulated kill before os.replace")

    with pytest.raises(RuntimeError, match="simulated kill"):
        StateDb.open(sdir, "s_new", _before_publish_hook=_abort_publish)
    assert not db_path.exists()
    assert list(sdir.glob(f"{STATE_DB_FILENAME}.new-*"))

    with StateDb.open(sdir, "s_new") as db:
        assert list(sdir.glob(f"{STATE_DB_FILENAME}.new-*")) == []
        conn = db._require_conn()
        assert str(conn.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "wal"
        assert int(conn.execute("PRAGMA synchronous").fetchone()[0]) == 2  # FULL
        assert conn.execute("SELECT value FROM meta WHERE key = 'last_open_us'").fetchone() is not None

        # Concurrent reader holding an open read transaction must NOT block append_sync on first boot!
        reader = sqlite3.connect(f"{db_path.resolve().as_uri()}?mode=rw", uri=True, isolation_level=None)
        try:
            reader.execute("PRAGMA query_only = ON")
            reader.execute("BEGIN")
            _ = reader.execute("SELECT COUNT(*) FROM intents").fetchone()
            db.intents.append_sync(_intent("cid-first-boot"))
            reader.execute("COMMIT")
        finally:
            reader.close()
        assert [r.cid for r in db.intents.load_all()] == ["cid-first-boot"]


def test_orphan_sidecars_refused_until_all_three_removed(tmp_path: Path) -> None:
    sdir = tmp_path / "s_orphan"
    db_path = sdir / STATE_DB_FILENAME

    # Spawn child to write intent in WAL mode and get hard-killed so -wal/-shm are genuinely present.
    code = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "from qgw_strategy.statedb import IntentRecord, StateDb\n"
        "db = StateDb.open(Path(sys.argv[1]), 's_orphan')\n"
        "db.intents.append_sync(IntentRecord('cid-wal', 'e', '20261228', 'a', '510300.SH', 'BUY', 100, 13000, 1))\n"
        "print('READY', flush=True)\n"
        "time.sleep(30)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", code, str(sdir)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=_sub_env(),
    )
    try:
        assert proc.stdout is not None and proc.stdout.readline().strip() == "READY"
        proc.kill()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    # Remove ONLY state.db, leaving -wal (and -shm) behind -> MUST refuse without creating state.db.
    db_path.unlink()
    assert (sdir / f"{STATE_DB_FILENAME}-wal").exists()
    with pytest.raises(StateDbUnusableError, match=r"state\.db-wal"):
        StateDb.open(sdir, "s_orphan")
    assert not db_path.exists()

    # Test single leftover -shm and -journal as well.
    for suffix in ("-wal", "-shm", "-journal"):
        for p in sdir.glob(f"{STATE_DB_FILENAME}-*"):
            p.unlink(missing_ok=True)
        (sdir / f"{STATE_DB_FILENAME}{suffix}").write_bytes(b"leftover")
        with pytest.raises(StateDbUnusableError, match=suffix):
            StateDb.open(sdir, "s_orphan")
        assert not db_path.exists()

    # Once all sidecars are removed, opening creates a clean empty DB.
    for p in sdir.glob(f"{STATE_DB_FILENAME}-*"):
        p.unlink(missing_ok=True)
    with StateDb.open(sdir, "s_orphan") as db:
        assert db.intents.load_all() == []


def test_open_rejections_and_unmodified_bytes(tmp_path: Path) -> None:
    def _make_delete_db(path: Path, *, app_id: int, version: int, stmts: tuple[str, ...]) -> bytes:
        path.parent.mkdir(parents=True, exist_ok=True)
        c = sqlite3.connect(path, isolation_level=None)
        try:
            c.execute("PRAGMA journal_mode = DELETE")
            c.execute(f"PRAGMA application_id = {app_id}")
            c.execute(f"PRAGMA user_version = {version}")
            for s in stmts:
                c.execute(s)
        finally:
            c.close()
        return path.read_bytes()

    # 1. Zero-byte file.
    d_zero = tmp_path / "zero"
    d_zero.mkdir()
    (d_zero / STATE_DB_FILENAME).write_bytes(b"")
    with pytest.raises(StateDbUnusableError, match="empty"):
        StateDb.open(d_zero, "s1")
    assert (d_zero / STATE_DB_FILENAME).read_bytes() == b""

    # 2. user_version=0 empty DB, corrupt bytes, foreign app_id (DELETE mode), future user_version=99 (DELETE mode).
    cases: list[tuple[str, bytes]] = []
    p_uv0 = tmp_path / "uv0" / STATE_DB_FILENAME
    cases.append(("uv0", _make_delete_db(p_uv0, app_id=STATE_DB_APPLICATION_ID, version=0, stmts=())))
    d_corrupt = tmp_path / "corrupt"
    d_corrupt.mkdir()
    corrupt_bytes = b"not a sqlite database at all" * 16
    (d_corrupt / STATE_DB_FILENAME).write_bytes(corrupt_bytes)
    cases.append(("corrupt", corrupt_bytes))
    p_foreign = tmp_path / "foreign" / STATE_DB_FILENAME
    cases.append(
        ("foreign", _make_delete_db(p_foreign, app_id=0x12345678, version=1, stmts=("CREATE TABLE t(x INT)",)))
    )
    p_v99 = tmp_path / "v99" / STATE_DB_FILENAME
    cases.append(
        (
            "v99",
            _make_delete_db(p_v99, app_id=STATE_DB_APPLICATION_ID, version=99, stmts=("CREATE TABLE t(x INT)",)),
        )
    )

    for name, before in cases:
        sdir = tmp_path / name
        with pytest.raises(StateDbUnusableError):
            StateDb.open(sdir, "s1")
        assert (sdir / STATE_DB_FILENAME).read_bytes() == before, f"{name} bytes mutated"
        assert not (sdir / f"{STATE_DB_FILENAME}-wal").exists(), f"{name} left -wal"
        assert not (sdir / f"{STATE_DB_FILENAME}-shm").exists(), f"{name} left -shm"

    # 3. Missing table, wrong strategy_id, corrupt JSON in state_kv.
    for kind in ("missing_table", "wrong_sid", "bad_json"):
        sdir = tmp_path / kind
        with StateDb.open(sdir, "s1"):
            pass
        c = sqlite3.connect(sdir / STATE_DB_FILENAME, isolation_level=None)
        try:
            if kind == "missing_table":
                c.execute("DROP TABLE host_meta")
            elif kind == "wrong_sid":
                c.execute("UPDATE meta SET value = 'other_sid' WHERE key = 'strategy_id'")
            else:
                c.execute("INSERT INTO state_kv(key, value) VALUES ('k', '{broken')")
        finally:
            c.close()
        before_k = (sdir / STATE_DB_FILENAME).read_bytes()
        with pytest.raises(StateDbUnusableError):
            StateDb.open(sdir, "s1")
        assert (sdir / STATE_DB_FILENAME).read_bytes() == before_k, f"{kind} bytes mutated"


def test_write_probe_concurrency_timeout_close_and_permissions(tmp_path: Path) -> None:
    sdir = tmp_path / "s_conc"
    db_path = sdir / STATE_DB_FILENAME

    with StateDb.open(sdir, "s_conc") as db:
        if os.name == "posix":
            assert stat.S_IMODE(db_path.stat().st_mode) == 0o600
            for sfx in ("-wal", "-shm"):
                sp = sdir / f"{STATE_DB_FILENAME}{sfx}"
                if sp.exists():
                    assert stat.S_IMODE(sp.stat().st_mode) == 0o600

        # Concurrent writer holding write lock -> append_sync fails after busy_timeout budget, succeeds once released.
        blocker = sqlite3.connect(db_path, timeout=2.0, isolation_level=None)
        try:
            blocker.execute("BEGIN IMMEDIATE")
            blocker.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('probe_hold', '1')")
            db._require_conn().execute("PRAGMA busy_timeout = 150")
            t0 = time.monotonic()
            with pytest.raises(StateDbError):
                db.intents.append_sync(_intent("cid-blocked"))
            elapsed = time.monotonic() - t0
            assert elapsed >= 0.10
            assert elapsed < 3.0  # budget + scheduling headroom
            blocker.execute("ROLLBACK")
        finally:
            blocker.close()

        db._require_conn().execute("PRAGMA busy_timeout = 2000")
        db.intents.append_sync(_intent("cid-after-unlock"))
        assert [r.cid for r in db.intents.load_all()] == ["cid-after-unlock"]

    # After close(): only state.db remains (no -wal/-shm) and file can be renamed immediately.
    assert sorted(p.name for p in sdir.iterdir()) == [STATE_DB_FILENAME]
    renamed = sdir / "state.db.renamed"
    os.replace(db_path, renamed)
    os.replace(renamed, db_path)

    # Write-lock held at open time -> write probe rejects with StateDbUnusableError.
    blocker2 = sqlite3.connect(db_path, timeout=2.0, isolation_level=None)
    try:
        blocker2.execute("BEGIN IMMEDIATE")
        blocker2.execute("INSERT OR REPLACE INTO meta(key, value) VALUES ('hold2', '1')")
        with pytest.raises(StateDbUnusableError):
            StateDb.open(sdir, "s_conc", busy_timeout_ms=150)
        blocker2.execute("ROLLBACK")
    finally:
        blocker2.close()

    # Read-only file -> write probe rejects with StateDbUnusableError (skip if running as root on POSIX).
    if os.name == "posix" and getattr(os, "geteuid", lambda: 1)() != 0:
        os.chmod(db_path, 0o400)
        try:
            with pytest.raises(StateDbUnusableError):
                StateDb.open(sdir, "s_conc", busy_timeout_ms=200)
        finally:
            os.chmod(db_path, 0o600)


def test_hard_kill_preserves_transaction_atomicity(tmp_path: Path) -> None:
    sdir = tmp_path / "s_kill"
    worker = (
        "import sys\n"
        "from pathlib import Path\n"
        "from qgw_strategy.statedb import IntentRecord, StateDb\n"
        "db = StateDb.open(Path(sys.argv[1]), 's_kill')\n"
        "gen = int(sys.argv[2])\n"
        "print('READY', flush=True)\n"
        "for step in range(gen, gen + 200):\n"
        "    for k in ('k1', 'k2', 'k3', 'k4'):\n"
        "        db.state.set(k, step)\n"
        "    db.state.save()\n"
        "    batch = [\n"
        "        IntentRecord(f'c-{step}-{j}', 'e', '20261228', 'acc', '510300.SH', 'BUY', 100, 13000 + step, step)\n"
        "        for j in range(3)\n"
        "    ]\n"
        "    db.intents.compact_atomic(batch)\n"
        "db.close()\n"
    )
    rng = random.Random(20261228)
    for round_idx in range(4):
        proc = subprocess.Popen(
            [sys.executable, "-c", worker, str(sdir), str(round_idx * 1000 + 1)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=_sub_env(),
        )
        try:
            assert proc.stdout is not None and proc.stdout.readline().strip() == "READY"
            time.sleep(rng.uniform(0.015, 0.06))
            proc.kill()
            proc.wait(timeout=5)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)

        with StateDb.open(sdir, "s_kill") as db:
            vals: list[Any] = [db.state.get(k) for k in ("k1", "k2", "k3", "k4")]
            if any(v is not None for v in vals):
                assert len(set(vals)) == 1, f"torn state across keys: {vals!r}"
            intents = db.intents.load_all()
            if intents:
                assert len(intents) == 3
                assert len({r.ts_us for r in intents}) == 1, f"torn intent compact: {intents!r}"


def test_cli_state_dump_backup_locking_and_zero_side_effects(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sr = tmp_path / "state_root"

    # 1. Missing state dir & existing dir without state.db -> dump & backup fail with exit 2 & create NOTHING.
    missing_sid = "no_dir_sid"
    for argv in (
        ["state", "dump", missing_sid, "--state-root", str(sr)],
        ["state", "backup", missing_sid, str(tmp_path / "b1.db"), "--state-root", str(sr)],
    ):
        assert cli_main(argv) == 2
        capsys.readouterr()
    assert not (sr / missing_sid).exists()

    empty_dir = sr / "empty_sid"
    empty_dir.mkdir(parents=True)
    for argv in (
        ["state", "dump", "empty_sid", "--state-root", str(sr)],
        ["state", "backup", "empty_sid", str(tmp_path / "b2.db"), "--state-root", str(sr)],
    ):
        assert cli_main(argv) == 2
        capsys.readouterr()
    assert list(empty_dir.iterdir()) == []

    # 2. Live open connection: dump succeeds without blocking writer, leaves only ops.lock.
    sdir = sr / "s_ops"
    with StateDb.open(sdir, "s_ops") as db:
        db.state.set("step", 1)
        db.commit_start(seq_epoch="db-1111", config_rev=2, run_id="r1", ts_us=10)
        db.intents.append_sync(_intent("cid-1", ts_us=10))

        assert cli_main(["state", "dump", "s_ops", "--state-root", str(sr)]) == 0
        dumped = json.loads(capsys.readouterr().out)
        assert dumped["schema_version"] == 1 and dumped["strategy_id"] == "s_ops"
        assert "legacy_import" not in dumped
        assert dumped["state"] == {"step": 1}
        assert [x["cid"] for x in dumped["intents"]] == ["cid-1"]
        assert dumped["host"]["seq_epoch"] == "db-1111"

        # Writer can still write immediately after dump.
        db.intents.append_sync(_intent("cid-2", ts_us=20))

        # 3. Single-snapshot consistency: concurrent commit AFTER dump pins its read snapshot must not tear output!
        def _commit_newer() -> None:
            db.state.set("step", 2)
            db.state.save()
            db.intents.append_sync(_intent("cid-3", ts_us=30))

        snap = dump_state_db(sdir, "s_ops", _after_snapshot_hook=_commit_newer)
        assert snap["state"] == {"step": 1}
        assert [x["cid"] for x in snap["intents"]] == ["cid-1", "cid-2"]

        # 4. Online backup while writer is active -> quick_check passes, contains saved data; existing dest refused.
        bkp_path = tmp_path / "out" / "s_ops.bkp.db"
        assert cli_main(["state", "backup", "s_ops", str(bkp_path), "--state-root", str(sr)]) == 0
        capsys.readouterr()
        assert bkp_path.is_file()
        bc = sqlite3.connect(bkp_path, isolation_level=None)
        try:
            assert bc.execute("PRAGMA quick_check").fetchall() == [("ok",)]
            assert bc.execute("SELECT value FROM state_kv WHERE key = 'step'").fetchone() == ("2",)
            assert len(bc.execute("SELECT cid FROM intents").fetchall()) == 3
        finally:
            bc.close()
        assert cli_main(["state", "backup", "s_ops", str(bkp_path), "--state-root", str(sr)]) == 2
        capsys.readouterr()

        # Mid-backup failure leaves no dest file and cleans temp file.
        bkp_fail = tmp_path / "out" / "fail.bkp.db"
        with pytest.raises(StateDbUnusableError, match="abort_bkp"):
            backup_state_db(
                sdir,
                "s_ops",
                bkp_fail,
                _after_backup_hook=lambda _p: (_ for _ in ()).throw(OSError("abort_bkp")),
            )
        assert not bkp_fail.exists()
        assert list(bkp_fail.parent.glob("fail.bkp.db.tmp-*")) == []

    # 5. Wrong sid dump on cleanly closed DB -> exit 2, empty stdout.
    wrong_dir = sr / "wrong_name"
    wrong_dir.mkdir()
    shutil.copy2(sdir / STATE_DB_FILENAME, wrong_dir / STATE_DB_FILENAME)
    assert cli_main(["state", "dump", "wrong_name", "--state-root", str(sr)]) == 2
    out_w, err_w = capsys.readouterr()
    assert out_w == "" and "mismatch" in err_w

    # 6. Host closes BEFORE dump closes -> dump close cleans -wal/-shm, leaving only state.db.
    sdir_cross = sr / "s_cross"
    host_db = StateDb.open(sdir_cross, "s_cross")
    host_db.intents.append_sync(_intent("cid-x", ts_us=1))
    dump_state_db(sdir_cross, "s_cross", _after_snapshot_hook=host_db.close)
    assert sorted(p.name for p in sdir_cross.iterdir()) == [STATE_DB_FILENAME]

    # 7. Lock mutual exclusion: ops.lock blocks dump and backup cleanly.
    sdir_lock = sr / "s_lock"
    with StateDb.open(sdir_lock, "s_lock") as db_l:
        db_l.state.set("v", 1)
        db_l.state.save()
    olock = ProcessLock(sdir_lock / "ops.lock")
    olock.acquire()
    try:
        for argv in (
            ["state", "dump", "s_lock", "--state-root", str(sr)],
            ["state", "backup", "s_lock", str(tmp_path / "b3.db"), "--state-root", str(sr)],
        ):
            assert cli_main(argv) == 2
            capsys.readouterr()
        assert (sdir_lock / STATE_DB_FILENAME).is_file()
    finally:
        olock.release()
