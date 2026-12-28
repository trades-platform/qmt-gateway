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
    LEGACY_FILES,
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
    export_legacy,
)

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
LEGACY_FIXTURE_DIR = REPO_ROOT / "tests" / "fixtures" / "strategy_state_legacy"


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


def _copy_legacy_fixture(dst: Path) -> dict[str, bytes]:
    dst.mkdir(parents=True, exist_ok=True)
    orig: dict[str, bytes] = {}
    for name in LEGACY_FILES:
        data = (LEGACY_FIXTURE_DIR / name).read_bytes()
        (dst / name).write_bytes(data)
        orig[name] = data
    return orig


def test_legacy_import_archive_idempotence_and_partial_files(tmp_path: Path) -> None:
    # 1. Full import from fixed fixture + leftover temp files -> archived intact, no re-import on reopen.
    sdir = tmp_path / "s_imp"
    orig = _copy_legacy_fixture(sdir)
    (sdir / ".state.123.tmp").write_bytes(b"stale")
    (sdir / ".intents.123.tmp").write_bytes(b"stale")

    with StateDb.open(sdir, "s_imp") as db:
        rep = db.import_report
        assert rep.imported is True and rep.state_keys == 4 and rep.intents_count == 3
        assert rep.host_meta_imported is True and rep.skipped_trailing_fragments == 0
        assert rep.archive_dir is not None and rep.archive_dir.startswith("legacy-imported-")
        assert db.state.data == {
            "anchor": 1.3,
            "grid": {"levels": [1.25, 1.3, 1.35], "note": "网格状态"},
            "paused": False,
            "version": 2,
        }
        loaded_intents = db.intents.load_all()
        assert [(r.cid, r.state, r.price_e4) for r in loaded_intents] == [
            ("cid-1", "ABANDONED", 100_000),
            ("cid-2", "SENT", 12_680),
            ("cid-3", "SENT", 13_330),
        ]
        hm = db.load_host_meta()
        assert hm is not None and hm.seq_epoch == "db-11111111111111111111111111111111" and hm.config_rev == 3
        meta_raw = db._require_conn().execute("SELECT value FROM meta WHERE key = 'legacy_import'").fetchone()
        assert meta_raw is not None and json.loads(meta_raw[0])["archive_status"] == "done"

        # Original files & stale temps archived with exact original bytes; none left in state_dir root.
        for name in LEGACY_FILES:
            assert not (sdir / name).exists()
            assert (sdir / rep.archive_dir / name).read_bytes() == orig[name]
        assert (sdir / rep.archive_dir / ".state.123.tmp").read_bytes() == b"stale"
        assert (sdir / rep.archive_dir / ".intents.123.tmp").read_bytes() == b"stale"

        db.state.set("version", 99)
        db.state.save()

    # Reopen does NOT re-import.
    with StateDb.open(sdir, "s_imp") as db:
        assert db.import_report.imported is False and db.import_report.archive_resumed is False
        assert db.state.get("version") == 99

    # After archive_status == "done", putting back IDENTICAL or modified legacy file MUST refuse without moving it.
    for variant_bytes in (orig["state.json"], b'{"version":1}\n'):
        (sdir / "state.json").write_bytes(variant_bytes)
        with pytest.raises(StateDbUnusableError, match="legacy"):
            StateDb.open(sdir, "s_imp")
        assert (sdir / "state.json").read_bytes() == variant_bytes
        (sdir / "state.json").unlink()

    # 2. Partial legacy files & empty state.json.
    sdir_empty = tmp_path / "s_empty_json"
    sdir_empty.mkdir()
    (sdir_empty / "state.json").write_bytes(b"")
    with StateDb.open(sdir_empty, "s_empty_json") as db:
        assert db.import_report.imported is True and db.state.data == {}
        assert db.intents.load_all() == [] and db.load_host_meta() is None


def test_legacy_import_trailing_line_interruptions_and_rejections(tmp_path: Path) -> None:
    valid_line = (LEGACY_FIXTURE_DIR / "intents.jsonl").read_bytes().splitlines()[0]

    # 1. Complete last line without newline -> imported!
    d_nonl = tmp_path / "nonl"
    d_nonl.mkdir()
    (d_nonl / "intents.jsonl").write_bytes(valid_line)  # no trailing \n
    with StateDb.open(d_nonl, "nonl") as db:
        assert db.import_report.skipped_trailing_fragments == 0
        assert [r.cid for r in db.intents.load_all()] == ["cid-2"]

    # 2. Truncated trailing fragment without newline -> skipped & counted; prior lines imported!
    d_frag = tmp_path / "frag"
    d_frag.mkdir()
    (d_frag / "intents.jsonl").write_bytes(valid_line + b'\n{"cid":"half-written')
    with StateDb.open(d_frag, "frag") as db:
        assert db.import_report.skipped_trailing_fragments == 1
        assert [r.cid for r in db.intents.load_all()] == ["cid-2"]

    # 3. Publish failure before os.replace -> no state.db, old files intact, retry succeeds identically.
    d_pub = tmp_path / "pub_fail"
    orig_pub = _copy_legacy_fixture(d_pub)
    def _abort_pub(_p: Path) -> None:
        raise RuntimeError("abort_pub")

    with pytest.raises(RuntimeError, match="abort_pub"):
        StateDb.open(d_pub, "pub_fail", _before_publish_hook=_abort_pub)
    assert not (d_pub / STATE_DB_FILENAME).exists()
    for name, data in orig_pub.items():
        assert (d_pub / name).read_bytes() == data
    with StateDb.open(d_pub, "pub_fail") as db:
        assert db.import_report.imported is True and db.state.get("version") == 2 and len(db.intents.load_all()) == 3

    # 4. Mid-archive failure -> next open resumes archive and sets archive_status == "done".
    d_arch = tmp_path / "arch_fail"
    _copy_legacy_fixture(d_arch)
    moved_once: list[str] = []

    def _fail_second(fname: str) -> None:
        moved_once.append(fname)
        if len(moved_once) == 2:
            raise OSError("simulated mid-archive kill")

    with pytest.raises(StateDbUnusableError, match="simulated mid-archive kill"):
        StateDb.open(d_arch, "arch_fail", _before_archive_file_hook=_fail_second)
    assert (d_arch / STATE_DB_FILENAME).is_file()
    assert any((d_arch / name).exists() for name in LEGACY_FILES)
    with StateDb.open(d_arch, "arch_fail") as db:
        assert db.import_report.archive_resumed is True
        assert all(not (d_arch / name).exists() for name in LEGACY_FILES)
        meta_raw = db._require_conn().execute("SELECT value FROM meta WHERE key = 'legacy_import'").fetchone()
        assert meta_raw is not None and json.loads(meta_raw[0])["archive_status"] == "done"

    # 5. Legacy files + orphan state.db-wal -> refused without importing or archiving.
    d_orph = tmp_path / "orph_legacy"
    orig_orph = _copy_legacy_fixture(d_orph)
    (d_orph / f"{STATE_DB_FILENAME}-wal").write_bytes(b"orphan-wal")
    with pytest.raises(StateDbUnusableError, match="state.db-wal"):
        StateDb.open(d_orph, "orph_legacy")
    assert not (d_orph / STATE_DB_FILENAME).exists()
    for name, data in orig_orph.items():
        assert (d_orph / name).read_bytes() == data

    # 6. All invalid legacy file cases: refused with filename (+ line number), no state.db created, bytes intact.
    bad_cases: list[tuple[str, str, bytes, str]] = [
        ("trunc_state", "state.json", b'{"a": 1', "state.json"),
        ("list_state", "state.json", b"[1,2,3]\n", "state.json"),
        ("bad_host", "host.json", b"{broken", "host.json"),
        ("no_epoch_host", "host.json", b'{"run_id":"r1"}\n', "host.json"),
        ("mid_bad_intent", "intents.jsonl", valid_line + b"\n{broken\n" + valid_line + b"\n", "intents.jsonl:2"),
        ("concat_intent", "intents.jsonl", b'{"cid":"half' + valid_line + b"\n", "intents.jsonl:1"),
        (
            "missing_acc_nonl",
            "intents.jsonl",
            b'{"cid":"c1","seq_epoch":"e","trading_day":"20261228","symbol":"600000.SH",'
            b'"side":"BUY","qty":100,"price_e4":100000,"ts_us":1,"state":"SENT"}',
            "intents.jsonl:1",
        ),
        (
            "int64_overflow",
            "intents.jsonl",
            f'{{"cid":"c1","seq_epoch":"e","trading_day":"20261228","account_id":"a","symbol":"600000.SH",'
            f'"side":"BUY","qty":{1 << 64},"price_e4":100000,"ts_us":1,"state":"SENT"}}\n'.encode(),
            "intents.jsonl:1",
        ),
    ]
    for case_name, fname, payload, expected_match in bad_cases:
        cdir = tmp_path / f"bad_{case_name}"
        cdir.mkdir()
        (cdir / fname).write_bytes(payload)
        with pytest.raises(StateDbUnusableError, match=expected_match):
            StateDb.open(cdir, case_name)
        assert not (cdir / STATE_DB_FILENAME).exists(), case_name
        assert (cdir / fname).read_bytes() == payload, case_name


def test_export_legacy_roundtrip_wal_kill_exclusivity_and_interruptions(tmp_path: Path) -> None:
    # 1. Fixture -> import -> export -> exact byte parity (state.json & host.json) + re-import parity.
    sdir = tmp_path / "exp_rt"
    orig = _copy_legacy_fixture(sdir)
    with StateDb.open(sdir, "exp_rt") as db:
        expected_intents = db.intents.load_all()
        expected_state = dict(db.state.data)
        expected_host = db.load_host_meta()

    res = export_legacy(sdir, "exp_rt")
    assert res.exported_files == ("state.json", "intents.jsonl", "host.json")
    assert not (sdir / STATE_DB_FILENAME).exists()
    assert not (sdir / f"{STATE_DB_FILENAME}-wal").exists()
    assert res.archived_db_path.is_file() and res.archived_db_path.name.startswith("state.db.exported-")
    assert (sdir / "state.json").read_bytes() == orig["state.json"]
    assert (sdir / "host.json").read_bytes() == orig["host.json"]
    assert len((sdir / "intents.jsonl").read_bytes().splitlines()) == 3

    # Re-open imports exported legacy files identically.
    with StateDb.open(sdir, "exp_rt") as db2:
        assert db2.import_report.imported is True
        assert db2.state.data == expected_state
        assert db2.intents.load_all() == expected_intents
        assert db2.load_host_meta() == expected_host

    # 2. Export after Popen.kill() with uncheckpointed -wal preserves latest intents in BOTH exported file & renamed DB.
    d_kill = tmp_path / "exp_kill"
    code = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "from qgw_strategy.statedb import IntentRecord, StateDb\n"
        "db = StateDb.open(Path(sys.argv[1]), 'exp_kill')\n"
        "db.intents.append_sync(IntentRecord('cid-unckpt', 'e', '20261228', 'a', '510300.SH', 'BUY', 100, 13000, 7))\n"
        "print('READY', flush=True)\n"
        "time.sleep(30)\n"
    )
    proc = subprocess.Popen(
        [sys.executable, "-c", code, str(d_kill)],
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

    assert (d_kill / f"{STATE_DB_FILENAME}-wal").exists()
    res_k = export_legacy(d_kill, "exp_kill")
    assert b"cid-unckpt" in (d_kill / "intents.jsonl").read_bytes()
    c_arch = sqlite3.connect(res_k.archived_db_path, isolation_level=None)
    try:
        assert c_arch.execute("SELECT cid FROM intents").fetchall() == [("cid-unckpt",)]
    finally:
        c_arch.close()

    # 3. Another open connection (both idle after read AND inside read tx) blocks export cleanly.
    d_busy = tmp_path / "exp_busy"
    with StateDb.open(d_busy, "exp_busy") as db:
        db.state.set("x", 1)
        db.state.save()
    for hold_tx in (False, True):
        other = sqlite3.connect(d_busy / STATE_DB_FILENAME, isolation_level=None)
        try:
            other.execute("PRAGMA query_only = ON")
            if hold_tx:
                other.execute("BEGIN")
            _ = other.execute("SELECT value FROM meta").fetchall()
            with pytest.raises(StateDbUnusableError):
                export_legacy(d_busy, "exp_busy", busy_timeout_ms=100)
            assert (d_busy / STATE_DB_FILENAME).is_file()
            assert not (d_busy / "state.json").exists()
            if hold_tx:
                other.execute("COMMIT")
        finally:
            other.close()

    # 4. Empty intents/host -> only state.json written; pre-existing legacy file (even identical) rejected.
    d_min = tmp_path / "exp_min"
    with StateDb.open(d_min, "exp_min") as db:
        db.state.set("only", 1)
        db.state.save()
    for extra_name, extra_bytes in (("state.json", b'{"only":1}\n'), ("intents.jsonl", b"")):
        (d_min / extra_name).write_bytes(extra_bytes)
        with pytest.raises(StateDbUnusableError):
            export_legacy(d_min, "exp_min")
        assert (d_min / extra_name).read_bytes() == extra_bytes
        (d_min / extra_name).unlink()
    res_min = export_legacy(d_min, "exp_min")
    assert res_min.exported_files == ("state.json",)
    assert (d_min / "state.json").is_file()
    assert not (d_min / "intents.jsonl").exists() and not (d_min / "host.json").exists()

    # 5. Export after mid-archive crash resumes archive & exports DB content; tampered original rejects cleanly.
    for tamper in (False, True):
        d_pa = tmp_path / f"exp_pa_{tamper}"
        _copy_legacy_fixture(d_pa)
        seen: list[str] = []

        def _stop_arch(fn: str, _s: list[str] = seen) -> None:
            _s.append(fn)
            if len(_s) == 2:
                raise OSError("mid-archive stop")

        with pytest.raises(StateDbUnusableError):
            StateDb.open(d_pa, f"exp_pa_{tamper}", _before_archive_file_hook=_stop_arch)
        remaining = [n for n in LEGACY_FILES if (d_pa / n).exists()]
        assert remaining
        if tamper:
            (d_pa / remaining[0]).write_bytes(b'{"tampered":true}\n')
            with pytest.raises(StateDbUnusableError):
                export_legacy(d_pa, f"exp_pa_{tamper}")
            # Nothing moved and journal mode remains WAL!
            assert (d_pa / remaining[0]).read_bytes() == b'{"tampered":true}\n'
            c_chk = sqlite3.connect(d_pa / STATE_DB_FILENAME, isolation_level=None)
            try:
                assert str(c_chk.execute("PRAGMA journal_mode").fetchone()[0]).lower() == "wal"
            finally:
                c_chk.close()
        else:
            res_pa = export_legacy(d_pa, f"exp_pa_{tamper}")
            assert res_pa.exported_files == ("state.json", "intents.jsonl", "host.json")
            assert not (d_pa / STATE_DB_FILENAME).exists()

    # 6. Three interruption points: mid first file write, between files, before rename -> host refuses, retry succeeds.
    for stage_hit, target_file in (
        ("write_tmp", "state.json"),
        ("after_file", "state.json"),
        ("before_rename", None),
    ):
        d_int = tmp_path / f"exp_int_{stage_hit}"
        shutil.rmtree(d_int, ignore_errors=True)
        _copy_legacy_fixture(d_int)
        with StateDb.open(d_int, f"exp_int_{stage_hit}"):
            pass

        def _interrupt(stage: str, fname: str | None, _sh: str = stage_hit, _tf: str | None = target_file) -> None:
            if stage == _sh and (_tf is None or fname == _tf):
                raise OSError(f"interrupted at {stage}")

        with pytest.raises(StateDbUnusableError, match=f"interrupted at {stage_hit}"):
            export_legacy(d_int, f"exp_int_{stage_hit}", _hook=_interrupt)

        # No partial/corrupt legacy target file at official name; normal StateDb.open refuses & tells user to re-run!
        if stage_hit == "write_tmp":
            assert not (d_int / "state.json").exists()
        with pytest.raises(StateDbUnusableError, match="export-legacy"):
            StateDb.open(d_int, f"exp_int_{stage_hit}")

        if stage_hit == "after_file":
            saved_st = (d_int / "state.json").read_bytes()
            (d_int / "state.json").write_bytes(b'{"tampered":1}\n')
            with pytest.raises(StateDbUnusableError, match="digest"):
                export_legacy(d_int, f"exp_int_{stage_hit}")
            assert not (d_int / "intents.jsonl").exists()
            (d_int / "state.json").write_bytes(saved_st)

        # Re-running export_legacy completes cleanly; running a 2nd time after rename fails cleanly with no changes.
        res_ok = export_legacy(d_int, f"exp_int_{stage_hit}")
        assert res_ok.exported_files == ("state.json", "intents.jsonl", "host.json")
        assert not (d_int / STATE_DB_FILENAME).exists()
        before_names = sorted(p.name for p in d_int.iterdir())
        with pytest.raises(StateDbUnusableError, match="does not exist"):
            export_legacy(d_int, f"exp_int_{stage_hit}")
        assert sorted(p.name for p in d_int.iterdir()) == before_names


def test_cli_state_dump_backup_export_locking_and_zero_side_effects(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    sr = tmp_path / "state_root"

    # 1. Missing state dir & existing dir without state.db -> all 3 actions fail with exit 2 & create NOTHING.
    missing_sid = "no_dir_sid"
    for argv in (
        ["state", "dump", missing_sid, "--state-root", str(sr)],
        ["state", "backup", missing_sid, str(tmp_path / "b1.db"), "--state-root", str(sr)],
        ["state", "export-legacy", missing_sid, "--state-root", str(sr)],
    ):
        assert cli_main(argv) == 2
        capsys.readouterr()
    assert not (sr / missing_sid).exists()

    empty_dir = sr / "empty_sid"
    empty_dir.mkdir(parents=True)
    for argv in (
        ["state", "dump", "empty_sid", "--state-root", str(sr)],
        ["state", "backup", "empty_sid", str(tmp_path / "b2.db"), "--state-root", str(sr)],
        ["state", "export-legacy", "empty_sid", "--state-root", str(sr)],
    ):
        assert cli_main(argv) == 2
        capsys.readouterr()
    assert list(empty_dir.iterdir()) == []

    # 2. Live open connection: dump succeeds without blocking writer, rejects wrong sid, leaves only ops.lock.
    sdir = sr / "s_ops"
    with StateDb.open(sdir, "s_ops") as db:
        db.state.set("step", 1)
        db.commit_start(seq_epoch="db-1111", config_rev=2, run_id="r1", ts_us=10)
        db.intents.append_sync(_intent("cid-1", ts_us=10))

        assert cli_main(["state", "dump", "s_ops", "--state-root", str(sr)]) == 0
        dumped = json.loads(capsys.readouterr().out)
        assert dumped["schema_version"] == 1 and dumped["strategy_id"] == "s_ops"
        assert dumped["state"] == {"step": 1}
        assert [x["cid"] for x in dumped["intents"]] == ["cid-1"]
        assert dumped["host"]["seq_epoch"] == "db-1111"

        # Writer can still write immediately after dump.
        db.intents.append_sync(_intent("cid-2", ts_us=20))

        # Wrong strategy_id -> exit 2, empty stdout.
        wrong_dir = sr / "wrong_name"
        wrong_dir.mkdir()
        shutil.copy2(sdir / STATE_DB_FILENAME, wrong_dir / STATE_DB_FILENAME)
        # Ensure clean closed copy for wrong-sid check.
        assert cli_main(["state", "dump", "s_ops", "--state-root", str(sr)]) == 0
        capsys.readouterr()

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
    shutil.copy2(sdir / STATE_DB_FILENAME, sr / "wrong_name" / STATE_DB_FILENAME)
    assert cli_main(["state", "dump", "wrong_name", "--state-root", str(sr)]) == 2
    out_w, err_w = capsys.readouterr()
    assert out_w == "" and "mismatch" in err_w

    # 6. Host closes BEFORE dump closes -> dump close cleans -wal/-shm, leaving only state.db (+ ops.lock).
    sdir_cross = sr / "s_cross"
    host_db = StateDb.open(sdir_cross, "s_cross")
    host_db.intents.append_sync(_intent("cid-x", ts_us=1))
    dump_state_db(sdir_cross, "s_cross", _after_snapshot_hook=host_db.close)
    assert sorted(p.name for p in sdir_cross.iterdir()) == [STATE_DB_FILENAME]

    # 7. Lock mutual exclusion: ops.lock blocks all 3; run.lock blocks export-legacy WITHOUT creating ops.lock!
    sdir_lock = sr / "s_lock"
    with StateDb.open(sdir_lock, "s_lock") as db_l:
        db_l.state.set("v", 1)
        db_l.state.save()
    rlock = ProcessLock(sdir_lock / "run.lock")
    rlock.acquire()
    try:
        assert cli_main(["state", "export-legacy", "s_lock", "--state-root", str(sr)]) == 2
        capsys.readouterr()
        assert not (sdir_lock / "ops.lock").exists()
        assert (sdir_lock / STATE_DB_FILENAME).is_file()
    finally:
        rlock.release()

    olock = ProcessLock(sdir_lock / "ops.lock")
    olock.acquire()
    try:
        for argv in (
            ["state", "dump", "s_lock", "--state-root", str(sr)],
            ["state", "backup", "s_lock", str(tmp_path / "b3.db"), "--state-root", str(sr)],
            ["state", "export-legacy", "s_lock", "--state-root", str(sr)],
        ):
            assert cli_main(argv) == 2
            capsys.readouterr()
        assert (sdir_lock / STATE_DB_FILENAME).is_file()
    finally:
        olock.release()

    # 8. CLI export-legacy completes cleanly when unlocked.
    assert cli_main(["state", "export-legacy", "s_lock", "--state-root", str(sr)]) == 0
    exp_out = json.loads(capsys.readouterr().out)
    assert exp_out["ok"] is True and exp_out["exported_files"] == ["state.json"]
    assert not (sdir_lock / STATE_DB_FILENAME).exists()
    assert not (sdir_lock / f"{STATE_DB_FILENAME}-wal").exists()
    assert not (sdir_lock / f"{STATE_DB_FILENAME}-shm").exists()
    assert (sdir_lock / "state.json").read_text(encoding="utf-8") == '{"v":1}\n'
