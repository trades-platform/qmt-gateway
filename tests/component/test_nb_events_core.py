"""Event bus attach/replay split, watermark retention, seq-epoch guard, DB lifecycle lock and epoch rotation tool.

T-NB-EVT-01, T-NB-EVT-02, T-NB-EVT-03, T-NB-EVT-04, T-NB-EVT-05, T-NB-EVT-06, T-NB-EVT-27, T-NB-EVT-28,
T-NB-EVT-29, T-NB-EVT-30, T-NB-EVT-31, T-NB-EVT-36, T-NB-EVT-37, T-NB-EVT-38.

Most checks run at the service facade level; ``_hub_attach`` mirrors the per-account epoch/cursor decision table of
design D13 there. T-NB-EVT-03/06/27/37 additionally observe the ``resync`` frames on the wire of a real northbound
session (``tests/helpers/nb_harness.py``).
"""

from __future__ import annotations

import asyncio
import hashlib
import io
import os
import sqlite3
import subprocess
import sys
from collections.abc import Awaitable, Callable
from datetime import timedelta
from pathlib import Path
from typing import Any, Literal

import pytest

import qmt_gateway.app as app_mod
from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import GatewayConfig, load_config_text
from qmt_gateway.constants import E_FORBIDDEN
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.event_bus import StoredEvent, StreamState
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.northbound.events import StrategyEventSink
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import Database, DatabaseInUseError, UnitOfWork
from qmt_gateway.storage.migrate import SCHEMA_VERSION, read_schema_sql
from qmt_gateway.storage.repos import SEQ_GUARD_MISMATCH_MSG, check_seq_guard
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import NbHarness
from tests.unit.test_state_machine import _order
from tools import rotate_seq_epoch

REPO_ROOT = Path(__file__).resolve().parents[2]
TOK = "nb_events_core_token_must_be_at_least_32_chars_01"
ACC = "htsc_stock_01"
ACC2 = "htsc_credit_01"
# sha256 of the frozen schema.sql (LF line endings); the event retention/guard work must not change any DDL.
SCHEMA_SQL_SHA256 = "a24e1de148d3833d30e677e9625ef2619a835d5637a729c39385454507fadd3b"
CTX_ALL = CallerContext.internal("all")
DAY_US = 86_400 * 1_000_000

Item = tuple[str, str, int]


def _cfg(db_path: Path) -> GatewayConfig:
    return load_config_text(
        f"""
node_id: "1"
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK}"}}
accounts:
  {ACC}: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  {ACC2}: {{agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}}
quotes:
  source_agents: [htsc-01]
"""
    )


class _RecSub:
    """Recording EventSubscriber; ``on_wait`` runs inside ``wait_capacity`` (i.e. between replay batches)."""

    def __init__(
        self,
        ctx: CallerContext = CTX_ALL,
        *,
        name: str = "rec",
        on_wait: Callable[[], Awaitable[None]] | None = None,
        fail_after: int | None = None,
    ) -> None:
        self.subscriber_id = name
        self.ctx = ctx
        self.items: list[Item] = []
        self.detached: list[str] = []
        self.waits = 0
        self._on_wait = on_wait
        self._fail_after = fail_after
        self._streams: dict[str, StreamState] = {}

    def can_see(self, ev: StoredEvent) -> bool:
        return self.ctx.can_see_owner(ev.owner_strategy_id)

    def stream(self, account_id: str) -> StreamState:
        return self._streams.setdefault(account_id, StreamState())

    def is_live(self, account_id: str) -> bool:
        st = self._streams.get(account_id)
        return st is not None and st.mode == "LIVE"

    def deliver(self, ev: StoredEvent) -> bool:
        if self._fail_after is not None and len(self.evs()) >= self._fail_after:
            return False
        self.items.append(("ev", ev.account_id, ev.seq))
        return True

    def deliver_marker(self, kind: Literal["replay_done", "resync"], account_id: str, seq: int) -> None:
        self.items.append((kind, account_id, seq))

    def on_detach(self, reason: str) -> None:
        self.detached.append(reason)

    async def wait_capacity(self) -> None:
        self.waits += 1
        if self._on_wait is not None:
            await self._on_wait()
        await asyncio.sleep(0)

    def evs(self, acc: str | None = None) -> list[int]:
        return [s for k, a, s in self.items if k == "ev" and (acc is None or a == acc)]


def _emit(app: GatewayApp, acc: str, n: int, owners: tuple[str | None, ...] = ("s1",), per_uow: int = 50) -> None:
    snap = _order().snapshot()
    done = 0
    while done < n:
        with UnitOfWork(app.db) as uow:
            for _ in range(min(per_uow, n - done)):
                app.bus.emit(uow, acc, owners[done % len(owners)], "order_update", None, snap)
                done += 1


def _conn(db_path: Path) -> sqlite3.Connection:
    return sqlite3.connect(str(db_path), isolation_level=None)


def _meta(db_path: Path) -> dict[str, str]:
    c = _conn(db_path)
    try:
        return {str(k): str(v) for k, v in c.execute("SELECT key, value FROM meta")}
    finally:
        c.close()


def _set_meta(db_path: Path, key: str, value: str | None) -> None:
    c = _conn(db_path)
    try:
        if value is None:
            c.execute("DELETE FROM meta WHERE key = ?", (key,))
        else:
            c.execute("INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)", (key, value))
    finally:
        c.close()


def _exec(db_path: Path, sql: str, params: tuple[Any, ...] = ()) -> None:
    c = _conn(db_path)
    try:
        c.execute(sql, params)
    finally:
        c.close()


def _seqs(db_path: Path, acc: str) -> list[int]:
    c = _conn(db_path)
    try:
        return [int(r[0]) for r in c.execute("SELECT seq FROM account_events WHERE account_id=? ORDER BY seq", (acc,))]
    finally:
        c.close()


def _dump(db_path: Path) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    c = _conn(db_path)
    try:
        meta = sorted(tuple(r) for r in c.execute("SELECT key, value FROM meta"))
        evs = [tuple(r) for r in c.execute("SELECT * FROM account_events ORDER BY account_id, seq")]
        return meta, evs
    finally:
        c.close()


def _guard_violations(db_path: Path) -> list[Any]:
    c = _conn(db_path)
    try:
        return list(check_seq_guard(c))
    finally:
        c.close()


def _rotate(db_path: Path, **kw: Any) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    rc = rotate_seq_epoch.rotate(db_path, out=out, err=err, **kw)
    return rc, out.getvalue(), err.getvalue()


def _hub_attach(svc: GatewayService, sub: _RecSub, acc: str, n: int, epoch: str) -> str:
    """Per-account epoch/cursor decision of design D13 (northbound hub, Batch C) over the service facade."""
    head = svc.event_cursor(acc).head
    if n == -1:
        return svc.attach_event_subscriber_sync(sub.ctx, sub, acc, -1)
    if n == 0:
        return svc.attach_event_subscriber_sync(sub.ctx, sub, acc, 0)
    if n == -2 or n > head or epoch == "" or epoch != svc.seq_epoch:
        sub.deliver_marker("resync", acc, head + 1)
        return svc.attach_event_subscriber_sync(sub.ctx, sub, acc, -1)
    return svc.attach_event_subscriber_sync(sub.ctx, sub, acc, n)


async def _hub_connect(svc: GatewayService, acc: str, n: int, epoch: str) -> _RecSub:
    sub = _RecSub()
    if _hub_attach(svc, sub, acc, n, epoch) == "replaying":
        assert await svc.continue_event_replay(sub, acc) == "live"
    return sub


# Wire level (real hub session). The harness database is ``<tmp_path>/nb.db``; ``obs1`` observes every owner.
OBSERVER = {"obs1": {"observe_all": True}}


def _wire(cli: NbTestClient, acc: str) -> list[Item]:
    """Event / ``resync`` / ``replay_done`` frames of ``acc`` as received, in the ``_RecSub.items`` shape."""
    return [
        ("ev" if f.t in ("ack", "order_update", "trade") else f.t, acc, f.seq if f.seq is not None else -1)
        for f in cli.frames
        if f.acc == acc and f.t in ("ack", "order_update", "trade", "resync", "replay_done")
    ]


async def _wire_done(h: NbHarness, cli: NbTestClient, *accs: str) -> None:
    await h.wait_until(lambda: all(("replay_done", a) in {(f.t, f.acc) for f in cli.frames} for a in accs), 10)


async def _wire_close(h: NbHarness, cli: NbTestClient, sid: str = "obs1") -> None:
    cli.close()
    await h.wait_until(lambda: sid not in h.hub.active)


def _rewrite_events_as_old_version(db_path: Path, acc: str, seqs: list[int], ts_base: int) -> None:
    """Replace every event row of ``acc`` with freshly numbered rows written the way an old binary would
    (no seq_head / ev_low maintenance)."""
    c = _conn(db_path)
    try:
        payload, tday = c.execute("SELECT payload_json, trading_day FROM account_events LIMIT 1").fetchone()
        c.execute("BEGIN")
        c.execute("DELETE FROM account_events WHERE account_id = ?", (acc,))
        prev = 0
        for s in seqs:
            c.execute(
                "INSERT INTO account_events(account_id, seq, owner_strategy_id, owner_prev_seq, type, order_uid, "
                "trading_day, ts_us, payload_json) VALUES(?,?,?,?,?,?,?,?,?)",
                (acc, s, "s1", prev, "order_update", None, tday, ts_base + s, payload),
            )
            prev = s
        c.execute("COMMIT")
    finally:
        c.close()


async def test_nb_evt_01_begin_attach_registers_synchronously(tmp_path: Path) -> None:
    """T-NB-EVT-01: begin_attach registers the subscriber before returning; events committed in the same loop
    turn are delivered live (or by the replay for REPLAYING accounts) without gaps or duplicates; read_range
    pushes visibility + LIMIT into SQL."""
    app = GatewayApp(_cfg(tmp_path / "e01.db"), clock=FakeClock())
    svc = GatewayService(app)
    try:
        _emit(app, ACC, 3)
        _emit(app, ACC2, 2)

        # Same-turn attach of every session account, then a commit with no await in between.
        live, rep = _RecSub(name="live"), _RecSub(name="rep")
        assert svc.attach_event_subscriber_sync(CTX_ALL, live, ACC, -1) == "live"
        assert svc.attach_event_subscriber_sync(CTX_ALL, live, ACC2, -1) == "live"
        assert svc.attach_event_subscriber_sync(CTX_ALL, rep, ACC, 1) == "replaying"
        assert live in app.bus.subs[ACC] and live in app.bus.subs[ACC2] and rep in app.bus.subs[ACC]
        assert live.items == [("replay_done", ACC, 3), ("replay_done", ACC2, 2)]
        _emit(app, ACC, 1)
        assert live.items[-1] == ("ev", ACC, 4)
        assert rep.items == []  # REPLAYING: not pushed live, covered by the replay below
        assert await svc.continue_event_replay(rep, ACC) == "live"
        _emit(app, ACC, 1)
        assert rep.items == [("ev", ACC, 2), ("ev", ACC, 3), ("ev", ACC, 4), ("replay_done", ACC, 4), ("ev", ACC, 5)]
        assert live.evs(ACC) == [4, 5]
        assert svc.attach_event_subscriber_sync(CTX_ALL, _RecSub(), ACC, 5) == "live"  # cursor at head
        assert svc.event_cursor(ACC) == (5, 1) and svc.event_cursor("nobody") == (0, 1)
        assert svc.owner_head(ACC, "s1") == 5 and svc.owner_head(ACC, "zz") == 0

        # Authorisation happens before registration.
        denied = _RecSub(CallerContext.internal("x", allowed_accounts=frozenset({ACC2})))
        with pytest.raises(GatewayError) as ei:
            svc.attach_event_subscriber_sync(denied.ctx, denied, ACC, -1)
        assert ei.value.code == E_FORBIDDEN and denied not in app.bus.subs.get(ACC, set()) and denied.items == []

        # Round-robin stepping (max_batches=1) + pre-send byte budget: a frame that does not fit is left for the
        # next batch; an oversize frame is sent alone.
        _emit(app, ACC2, 20)  # ACC2 head 22
        app.bus.ring[ACC2].clear()
        sizes = {3: 900}
        step = _RecSub(name="step")
        assert app.bus.begin_attach(step, ACC2, 0) == "replaying"
        batches: list[list[int]] = []
        while True:
            before = len(step.evs())
            st = await app.bus.continue_replay(
                step, ACC2, max_batches=1, max_bytes=250, frame_size=lambda ev: sizes.get(ev.seq, 100)
            )
            batches.append(step.evs()[before:])
            if st == "live":
                break
        assert batches[:4] == [[1, 2], [3], [4, 5], [6, 7]]
        assert step.evs() == list(range(1, 23)) and step.items[-1] == ("replay_done", ACC2, 22)
        _emit(app, ACC2, 1180)  # ACC2 head 1202
        plain = _RecSub(name="plain")
        app.bus.begin_attach(plain, ACC2, 0)
        assert await app.bus.continue_replay(plain, ACC2, max_batches=1) == "replaying"
        assert plain.evs() == list(range(1, 501)) and plain.waits == 1

        # Overflow during replay detaches the subscriber.
        ovf = _RecSub(name="ovf", fail_after=10)
        app.bus.begin_attach(ovf, ACC2, 0)
        assert await svc.continue_event_replay(ovf, ACC2) == "detached"
        assert ovf.detached == ["overflow"] and ovf not in app.bus.subs[ACC2]
        svc.detach_event_subscriber(live)
        assert live.detached == ["closed"] and all(live not in s for s in app.bus.subs.values())

        # SQL pushdown: a sparse viewer materialises at most `limit` rows.
        _emit(app, ACC2, 600, owners=("s1", "s1", "s1", "s1", "s1", "s2"))
        app.bus.ring[ACC2].clear()
        fetched: list[int] = []
        orig = app.repo.read_events_range

        def _spy(*a: Any, **kw: Any) -> Any:
            rows = orig(*a, **kw)
            fetched.append(len(rows))
            return rows

        app.repo.read_events_range = _spy  # type: ignore[method-assign]
        ctx_s2 = CallerContext.internal("s2", allowed_owners=frozenset({"s2"}), observe_all=False)
        page = await svc.read_events(ctx_s2, ACC2, 0, limit=3)
        assert [r.owner_strategy_id for r in page] == ["s2"] * 3 and fetched == [3]
        sparse = _RecSub(ctx_s2, name="sparse")
        app.bus.begin_attach(sparse, ACC2, 1202)
        fetched.clear()
        assert await app.bus.continue_replay(sparse, ACC2) == "live"
        assert len(sparse.evs()) == 100 and sum(fetched) == 100
        none_ctx = CallerContext.internal("n", allowed_owners=None, observe_all=False)
        assert all(r.owner_strategy_id is not None for r in await svc.read_events(none_ctx, ACC2, 0, limit=5))
    finally:
        app.db.close()


async def test_nb_evt_02_full_prune_restart_continues_seq(tmp_path: Path) -> None:
    """T-NB-EVT-02: after pruning every event older than the cutoff and restarting, the next event continues at
    head + 1 with an unbroken pseq chain and the same db_uuid."""
    db = tmp_path / "e02.db"
    clock = FakeClock()
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(app, ACC, 500, owners=("s1", "s2"))
        uuid0 = app.db_uuid
        cutoff = (clock.trading_date() + timedelta(days=1)).strftime("%Y%m%d")
        clock.advance(10 * 86_400)
        deleted = await app.bus.prune_before_trading_day(cutoff, batch_size=64)
        assert deleted == 498 and _seqs(db, ACC) == [499, 500]  # watermark rows of s1 (499) and s2 (500) kept
        assert _meta(db)[f"ev_low:{ACC}"] == "499" and app.bus.retention_low[ACC] == 499
        assert await app.bus.prune_before_trading_day(cutoff) == 0
    finally:
        app.db.close()

    app2 = GatewayApp(_cfg(db), clock=clock)
    try:
        svc = GatewayService(app2)
        assert app2.db_uuid == uuid0 == svc.seq_epoch
        assert svc.event_cursor(ACC) == (500, 499)
        assert svc.owner_head(ACC, "s1") == 499 and svc.owner_head(ACC, "s2") == 500
        _emit(app2, ACC, 2, owners=("s1", "s2"))
        recs = await svc.read_events(CTX_ALL, ACC, 500)
        assert [(r.seq, r.pseq, r.owner_strategy_id) for r in recs] == [(501, 499, "s1"), (502, 500, "s2")]
        old_client = await _hub_connect(svc, ACC, 500, uuid0)
        assert old_client.items == [("ev", ACC, 501), ("ev", ACC, 502), ("replay_done", ACC, 502)]
    finally:
        app2.db.close()


async def test_nb_evt_03_concurrent_prune_past_replay_cursor_resyncs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-EVT-03: a prune committed while the replay waits for capacity and passing its cursor yields
    resync{new low} before any further event; each prune batch updates retention_low and the ring. On the wire, the
    client of a real session receives the ``resync{new low}`` frame right after the first replay batch."""
    clock = FakeClock()
    app = GatewayApp(_cfg(tmp_path / "e03.db"), clock=clock)
    try:
        _emit(app, ACC, 1200)
        clock.advance(86_400)
        _emit(app, ACC, 10)
        cutoff = clock.trading_day()
        app.bus.ring[ACC].clear()
        pruned: list[int] = []

        async def _prune_once() -> None:
            if not pruned:
                pruned.append(await app.bus.prune_before_trading_day(cutoff))

        sub = _RecSub(on_wait=_prune_once)
        assert app.bus.begin_attach(sub, ACC, 0) == "replaying"
        assert await app.bus.continue_replay(sub, ACC) == "live"
        assert pruned == [1200]
        expected: list[Item] = [("ev", ACC, s) for s in range(1, 501)]
        expected += [("resync", ACC, 1201)] + [("ev", ACC, s) for s in range(1201, 1211)] + [("replay_done", ACC, 1210)]
        assert sub.items == expected

        # Per-batch after_commit_state: retention_low and the ring advance before the next prune batch runs.
        _emit(app, ACC2, 900)
        clock.advance(86_400)
        _emit(app, ACC2, 1)
        assert len(app.bus.ring[ACC2]) == 901
        task = asyncio.get_running_loop().create_task(app.bus.prune_before_trading_day(clock.trading_day(), 300))
        lows: list[int] = []
        while not task.done():
            await asyncio.sleep(0)
            lows.append(app.bus.retention_low[ACC2])
            assert app.bus.ring[ACC2][0].seq == app.bus.retention_low[ACC2]
        assert await task == 909  # ACC2's 900 plus ACC's 9 non-watermark rows of the same day
        assert lows[0] == 301 and 601 in lows and lows[-1] == 901
    finally:
        app.db.close()

    # Wire level: the hub's replay pump waits for capacity after its first batch (500 rows); a prune committed there
    # moves the lower bound past the cursor, so the session receives resync{1201} before any further event.
    (tmp_path / "wire").mkdir()
    async with NbHarness(tmp_path / "wire", strategies=OBSERVER) as h:
        wapp = h.svc._app
        _emit(wapp, ACC, 1200)
        h.clock.advance(86_400)
        _emit(wapp, ACC, 10)
        wapp.bus.ring[ACC].clear()
        wire_pruned: list[int] = []
        real_wait = StrategyEventSink.wait_capacity

        async def wait_then_prune(sink: StrategyEventSink) -> None:
            if not wire_pruned:
                wire_pruned.append(await wapp.bus.prune_before_trading_day(h.clock.trading_day()))
            await real_wait(sink)

        monkeypatch.setattr(StrategyEventSink, "wait_capacity", wait_then_prune)
        cli = await h.connect("obs1", accounts=[ACC], last_seq_map={ACC: 0})
        await _wire_done(h, cli, ACC)
        assert wire_pruned == [1200]
        assert _wire(cli, ACC) == expected
        assert h.metric("nb_gap_resync_total{kind=retention}") == 1


async def test_nb_evt_04_read_events_hides_sparse_watermark_rows(tmp_path: Path) -> None:
    """T-NB-EVT-04: watermark rows kept below the retention lower bound are never returned by read_events,
    read_range or replay, also after a restart (load_event_heads prefers meta ev_low over MIN(seq))."""
    db = tmp_path / "e04.db"
    clock = FakeClock()
    ctx_s1 = CallerContext.internal("s1", allowed_owners=frozenset({"s1"}), observe_all=False)
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(app, ACC, 10, owners=("s1",))
        _emit(app, ACC, 20, owners=("s2",))
        clock.advance(86_400)
        _emit(app, ACC, 10, owners=("s2",))
        assert await app.bus.prune_before_trading_day(clock.trading_day()) == 29
        assert _seqs(db, ACC) == [10] + list(range(31, 41))
        assert [e.seq for e in app.bus.ring[ACC]] == list(range(31, 41))  # ring path
        assert [r.seq for r in app.bus.read_events(CTX_ALL, ACC, 0, limit=100)] == list(range(31, 41))
        assert app.bus.read_events(ctx_s1, ACC, 0) == []
    finally:
        app.db.close()

    app2 = GatewayApp(_cfg(db), clock=clock)
    try:
        svc = GatewayService(app2)
        assert svc.event_cursor(ACC) == (40, 31) and svc.owner_head(ACC, "s1") == 10
        assert not app2.bus.ring.get(ACC)  # SQLite path
        assert [r.seq for r in await svc.read_events(CTX_ALL, ACC, 0, limit=100)] == list(range(31, 41))
        assert await svc.read_events(ctx_s1, ACC, 0, limit=100) == []
        assert [e.seq for e in app2.bus.read_range(ACC, 1, 40)] == list(range(31, 41))
        _emit(app2, ACC, 2, owners=("s1",))
        recs = await svc.read_events(ctx_s1, ACC, 0)
        assert [(r.seq, r.pseq) for r in recs] == [(41, 10), (42, 41)]
        sub = await _hub_connect(svc, ACC, 0, "")
        assert sub.items[0] == ("resync", ACC, 31) and sub.evs() == list(range(31, 43))
    finally:
        app2.db.close()


async def test_nb_evt_05_schema_and_user_version_unchanged(tmp_path: Path) -> None:
    """T-NB-EVT-05: retention watermarks and the epoch guard need no DDL: schema.sql, PRAGMA user_version and the
    resulting sqlite_master are unchanged; only `meta` keys are added."""
    text = read_schema_sql().replace("\r\n", "\n")
    assert hashlib.sha256(text.encode("utf-8")).hexdigest() == SCHEMA_SQL_SHA256
    assert SCHEMA_VERSION == 1

    ref = sqlite3.connect(":memory:")
    ref.executescript(read_schema_sql())
    ref_master = sorted(ref.execute("SELECT type, name, tbl_name, sql FROM sqlite_master").fetchall())
    ref.close()

    db = tmp_path / "e05.db"
    clock = FakeClock()
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(app, ACC, 20)
        clock.advance(86_400)
        _emit(app, ACC, 1)
        await app.bus.prune_before_trading_day(clock.trading_day())
    finally:
        app.db.close()
    assert _rotate(db)[0] == 0
    app2 = GatewayApp(_cfg(db), clock=clock)
    try:
        assert int(app2.db.conn.execute("PRAGMA user_version").fetchone()[0]) == SCHEMA_VERSION
        master = sorted(
            tuple(r) for r in app2.db.conn.execute("SELECT type, name, tbl_name, sql FROM sqlite_master").fetchall()
        )
        assert master == ref_master
    finally:
        app2.db.close()
    keys = set(_meta(db))
    assert {f"ev_low:{ACC}", f"seq_head:{ACC}", "nb_seq_guard", "db_uuid"} <= keys
    assert all(
        k.startswith(("ev_low:", "seq_head:")) or k in {"nb_seq_guard", "db_uuid", "schema_version", "node_id"}
        for k in keys
    )


async def test_nb_evt_06_rotation_changes_epoch_and_stale_cursor_resyncs(tmp_path: Path) -> None:
    """T-NB-EVT-06: after tools/rotate_seq_epoch.py the next start has a new seq epoch (sent in ``hello_ack``); on a
    real session a client cursor of the old epoch gets an epoch resync{head+1} (then live), a current-epoch cursor
    resumes normally."""
    db = tmp_path / "nb.db"  # the harness database
    clock = FakeClock()
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(app, ACC, 50)
        old_epoch = GatewayService(app).seq_epoch
    finally:
        app.db.close()
    rc, out, _err = _rotate(db)
    assert rc == 0 and f"{ACC}: head=50" in out and "db_uuid removed" in out
    assert "db_uuid" not in _meta(db)

    async with NbHarness(tmp_path, strategies=OBSERVER, clock=clock) as h:
        svc = h.svc
        assert svc.seq_epoch != old_epoch and svc.seq_epoch == svc._app.db_uuid
        assert svc.clock is clock
        stale = await h.connect("obs1", accounts=[ACC], last_seq_map={ACC: 30}, seq_epoch=old_epoch)
        assert stale.hello_ack is not None and stale.hello_ack["seq_epoch"] == svc.seq_epoch
        await _wire_done(h, stale, ACC)
        assert _wire(stale, ACC) == [("resync", ACC, 51), ("replay_done", ACC, 50)]
        _emit(svc._app, ACC, 1)
        await h.wait_until(lambda: _wire(stale, ACC)[-1] == ("ev", ACC, 51))
        assert h.metric("nb_gap_resync_total{kind=epoch}") == 1
        await _wire_close(h, stale)
        fresh = await h.connect("obs1", accounts=[ACC], last_seq_map={ACC: 30}, seq_epoch=svc.seq_epoch)
        await _wire_done(h, fresh, ACC)
        assert _wire(fresh, ACC) == [("ev", ACC, s) for s in range(31, 52)] + [("replay_done", ACC, 51)]
        assert h.metric("nb_gap_resync_total{kind=epoch}") == 1


async def test_nb_evt_27_old_version_renumbering_fails_guard_until_rotation(tmp_path: Path) -> None:
    """T-NB-EVT-27: an old binary pruned every row and renumbered from seq=1 past the old head: startup fails
    with ConfigError before any listener opens (the northbound hub is never built); after the rotation tool it
    starts and a client reconnecting with its old cursor 100 receives an epoch resync{121} on the wire."""
    db = tmp_path / "nb.db"  # the harness database
    clock = FakeClock()
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(app, ACC, 100)
        old_epoch = app.db_uuid
    finally:
        app.db.close()
    _rewrite_events_as_old_version(db, ACC, list(range(1, 121)), clock.now_us() + 5 * DAY_US)
    before = _dump(db)
    with pytest.raises(ConfigError) as ei:
        GatewayApp(_cfg(db), clock=clock)
    assert str(ei.value) == SEQ_GUARD_MISMATCH_MSG
    with pytest.raises(ConfigError):
        await GatewayService.start(_cfg(db), clock=clock, run_ticker=False)  # fails before app.start()/listeners
    refused = NbHarness(tmp_path, strategies=OBSERVER, clock=clock)
    with pytest.raises(ConfigError):
        await refused.start()
    assert refused._handle is None  # no hub, no listener
    assert _dump(db) == before

    rc, out, _err = _rotate(db)  # the failed constructions released the lifecycle lock
    assert rc == 0 and f"{ACC}: head=120 ev_low - -> 1 no_longer_replayable=0" in out
    async with NbHarness(tmp_path, strategies=OBSERVER, clock=clock) as h:
        svc = h.svc
        assert svc.seq_epoch != old_epoch and svc.event_cursor(ACC) == (120, 1)
        stale = await h.connect("obs1", accounts=[ACC], last_seq_map={ACC: 100}, seq_epoch=old_epoch)
        await _wire_done(h, stale, ACC)
        assert _wire(stale, ACC) == [("resync", ACC, 121), ("replay_done", ACC, 120)]
        assert h.metric("nb_gap_resync_total{kind=epoch}") == 1


async def test_nb_evt_28_old_version_append_only_passes_guard(tmp_path: Path) -> None:
    """T-NB-EVT-28: an old binary that only appended events (no pruning) passes the guard, which is re-pointed at
    the new head; the seq epoch is unchanged."""
    db = tmp_path / "e28.db"
    clock = FakeClock()
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(app, ACC, 10)
        epoch = app.db_uuid
        assert _meta(db)[f"seq_head:{ACC}"] == f"10:{clock.now_us()}"
    finally:
        app.db.close()
    ts = clock.now_us() + DAY_US
    c = _conn(db)
    try:
        payload, tday = c.execute("SELECT payload_json, trading_day FROM account_events LIMIT 1").fetchone()
        for s in range(11, 16):
            c.execute(
                "INSERT INTO account_events VALUES(?,?,?,?,?,?,?,?,?)",
                (ACC, s, "s1", s - 1, "order_update", None, tday, ts + s, payload),
            )
    finally:
        c.close()
    app2 = GatewayApp(_cfg(db), clock=clock)
    try:
        assert app2.db_uuid == epoch and GatewayService(app2).seq_epoch == epoch
        assert _meta(db)[f"seq_head:{ACC}"] == f"15:{ts + 15}"
        assert app2.bus.head[ACC] == 15
        _emit(app2, ACC, 1)
        assert app2.bus.head[ACC] == 16 and _meta(db)[f"seq_head:{ACC}"] == f"16:{clock.now_us()}"
    finally:
        app2.db.close()


async def test_nb_evt_29_ev_low_above_head_or_gap_fails_guard(tmp_path: Path) -> None:
    """T-NB-EVT-29: ev_low > head + 1 (G2) or a missing seq inside [ev_low, head] (G3) fails startup with
    ConfigError; boundaries (ev_low == head + 1, holes below ev_low) pass."""
    db = tmp_path / "e29.db"
    clock = FakeClock()
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(app, ACC, 20)
    finally:
        app.db.close()

    def _starts() -> bool:
        try:
            GatewayApp(_cfg(db), clock=clock).db.close()
        except ConfigError as exc:
            assert str(exc) == SEQ_GUARD_MISMATCH_MSG
            return False
        return True

    for ev_low, ok in (("22", False), ("21", True), ("1", True)):
        _set_meta(db, f"ev_low:{ACC}", ev_low)
        assert _starts() is ok, ev_low
    _exec(db, "DELETE FROM account_events WHERE account_id=? AND seq=10", (ACC,))
    for ev_low, ok in (("5", False), (None, False), ("11", True)):  # None: G3 over [MIN(seq), head]
        _set_meta(db, f"ev_low:{ACC}", ev_low)
        assert _starts() is ok, ev_low
    _set_meta(db, f"ev_low:{ACC2}", "2")  # account without events: ev_low must be <= 1
    assert _starts() is False
    _set_meta(db, f"ev_low:{ACC2}", "1")
    assert _starts() is True


async def test_nb_evt_30_seq_head_shares_the_event_transaction(tmp_path: Path) -> None:
    """T-NB-EVT-30: seq_head is written in the event UoW (once per account, final value): rollback and commit
    failure leave both events and seq_head unchanged."""
    db = tmp_path / "e30.db"
    clock = FakeClock()
    app = GatewayApp(_cfg(db), clock=clock)
    snap = _order().snapshot()
    try:
        _emit(app, ACC, 1)
        ts1 = clock.now_us()
        assert _meta(db)[f"seq_head:{ACC}"] == f"1:{ts1}"
        clock.advance(1)
        with pytest.raises(RuntimeError):
            with UnitOfWork(app.db) as uow:
                app.bus.emit(uow, ACC, "s1", "order_update", None, snap)
                app.bus.emit(uow, ACC, "s1", "order_update", None, snap)
                raise RuntimeError("injected")
        app.db._inject_commit_error = sqlite3.OperationalError("disk full")
        with pytest.raises(sqlite3.OperationalError):
            with UnitOfWork(app.db) as uow:
                app.bus.emit(uow, ACC, "s1", "order_update", None, snap)
        assert _seqs(db, ACC) == [1] and _meta(db)[f"seq_head:{ACC}"] == f"1:{ts1}" and app.bus.head[ACC] == 1
        app.db.safe_mode = False

        stmts: list[str] = []
        app.db.conn.set_trace_callback(stmts.append)
        with UnitOfWork(app.db) as uow:
            for _ in range(3):
                app.bus.emit(uow, ACC, "s1", "order_update", None, snap)
            app.bus.emit(uow, ACC2, "s1", "order_update", None, snap)
        app.db.conn.set_trace_callback(None)
        meta_writes = [s for s in stmts if "INTO meta" in s]
        assert len(meta_writes) == 2
        assert _meta(db)[f"seq_head:{ACC}"] == f"4:{clock.now_us()}" and _meta(db)[f"seq_head:{ACC2}"].startswith("1:")
        assert _guard_violations(db) == []
    finally:
        app.db.close()


async def test_nb_evt_31_rotation_refused_while_gateway_running(tmp_path: Path) -> None:
    """T-NB-EVT-31: running the rotation tool against a running Gateway whose WAL writer is idle fails
    deterministically on the lifecycle lock and leaves the database unchanged."""
    db = tmp_path / "e31.db"
    clock = FakeClock()
    svc = await GatewayService.start(_cfg(db), clock=clock, run_ticker=False)
    try:
        _emit(svc._app, ACC, 5)
        before = _dump(db)
        env = dict(os.environ)
        env["PYTHONPATH"] = os.pathsep.join([str(REPO_ROOT / "src"), str(REPO_ROOT), env.get("PYTHONPATH", "")])
        # Off the loop thread: the Windows selector loop (tests/conftest.py) has no subprocess support.
        proc = await asyncio.to_thread(
            subprocess.run,
            [sys.executable, str(REPO_ROOT / "tools" / "rotate_seq_epoch.py"), str(db)],
            capture_output=True,
            env=env,
            timeout=30,
            check=False,
        )
        out, err = proc.stdout, proc.stderr
        assert proc.returncode == rotate_seq_epoch.EXIT_IN_USE, err
        assert b"database is in use" in err and out == b""
        assert _dump(db) == before
        assert _rotate(db)[0] == rotate_seq_epoch.EXIT_IN_USE
        if sys.platform != "win32":  # a symlink alias of the same file contends on the same <real_db_path>.lock
            alias = tmp_path / "alias.db"
            alias.symlink_to(db)
            assert _rotate(alias)[0] == rotate_seq_epoch.EXIT_IN_USE
            assert _dump(db) == before
        _emit(svc._app, ACC, 1)  # the running gateway is unaffected
    finally:
        await svc.stop()
    assert _rotate(db)[0] == 0


async def test_nb_evt_36_second_gateway_app_fails_db_in_use(tmp_path: Path) -> None:
    """T-NB-EVT-36: constructing a second GatewayApp on the same database file fails with "database is in use"
    and changes nothing; once the first one is closed the next construction succeeds."""
    db = tmp_path / "e36.db"
    clock = FakeClock()
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(app, ACC, 3)
        before = _dump(db)
        with pytest.raises(DatabaseInUseError) as ei:
            GatewayApp(_cfg(db), clock=clock)
        assert isinstance(ei.value, ConfigError) and "database is in use" in str(ei.value)
        with pytest.raises(DatabaseInUseError):
            await GatewayService.start(_cfg(db), clock=clock, run_ticker=False)
        if sys.platform != "win32":  # final-link and parent-link aliases of the same file share one lock
            alias_dir = tmp_path / "alias-dir"
            alias_dir.symlink_to(tmp_path, target_is_directory=True)
            alias = tmp_path / "alias.db"
            alias.symlink_to(db)
            for spelling in (alias, alias_dir / "e36.db"):
                with pytest.raises(DatabaseInUseError):
                    GatewayApp(_cfg(spelling), clock=clock)
        assert _dump(db) == before
        _emit(app, ACC, 1)
    finally:
        app.db.close()
    app2 = GatewayApp(_cfg(db), clock=clock)
    try:
        assert app2.bus.head[ACC] == 4
    finally:
        await app2.stop(grace_s=0.1)
        app2._db_lock.release()  # idempotent
    GatewayApp(_cfg(db), clock=clock).db.close()


async def test_nb_evt_37_rotation_recovers_every_guard_failure(tmp_path: Path) -> None:
    """T-NB-EVT-37: rotation tool formula ev_low' = max(s, min(L, head + 1)) over out-of-bound pruning gaps,
    ev_low > head + 1, a legal ev_low with only G1 failing and empty accounts; re-verification failure rolls back;
    after every successful run G1–G3 hold and the next start passes. On a real session after the main-case
    rotation, old-epoch cursors receive the epoch resync{101} and an ``earliest`` client replays from 81."""
    clock = FakeClock()

    # Main case: both accounts ev_low=41/head=100; old binary deletes 41–80 (ACC) and 61–80 (ACC2).
    db = tmp_path / "nb.db"  # the harness database
    app = GatewayApp(_cfg(db), clock=clock)
    try:
        for acc in (ACC, ACC2):
            _emit(app, acc, 40, owners=("s1",))
        clock.advance(86_400)
        for acc in (ACC, ACC2):
            _emit(app, acc, 15, owners=("s2",))
            _emit(app, acc, 45, owners=("s1",))
        await app.bus.prune_before_trading_day(clock.trading_day())
        old_epoch = app.db_uuid
    finally:
        app.db.close()
    assert _meta(db)[f"ev_low:{ACC}"] == "41" == _meta(db)[f"ev_low:{ACC2}"]
    _exec(db, "DELETE FROM account_events WHERE account_id=? AND seq BETWEEN 41 AND 80", (ACC,))
    _exec(db, "DELETE FROM account_events WHERE account_id=? AND seq BETWEEN 61 AND 80", (ACC2,))
    with pytest.raises(ConfigError):
        GatewayApp(_cfg(db), clock=clock)
    assert {v.check for v in _guard_violations(db)} == {"G3"}

    before = _dump(db)
    c = _conn(db)
    owner_before = {
        (str(a), str(o)): int(m)
        for a, o, m in c.execute(
            "SELECT account_id, owner_strategy_id, MAX(seq) FROM account_events GROUP BY account_id, owner_strategy_id"
        )
    }
    c.close()
    assert owner_before[(ACC2, "s2")] == 55 and (ACC, "s2") not in owner_before

    def _break(conn: sqlite3.Connection) -> None:
        conn.execute("DELETE FROM account_events WHERE account_id=? AND seq=90", (ACC,))

    rc, _out, err = _rotate(db, before_verify=_break)
    assert rc == rotate_seq_epoch.EXIT_VERIFY_FAILED and "G3" in err and "rolled back" in err
    assert _dump(db) == before

    rc, out, _err = _rotate(db)
    assert rc == 0
    assert f"{ACC}: head=100 ev_low 41 -> 81 no_longer_replayable=0" in out
    assert f"{ACC2}: head=100 ev_low 41 -> 81 no_longer_replayable=20" in out
    meta = _meta(db)
    assert meta[f"ev_low:{ACC}"] == "81" == meta[f"ev_low:{ACC2}"] and "db_uuid" not in meta
    assert _seqs(db, ACC2) == list(range(41, 61)) + list(range(81, 101))  # rows below the bound are kept
    assert _guard_violations(db) == []
    async with NbHarness(tmp_path, strategies=OBSERVER, clock=clock) as h:
        svc = h.svc
        assert svc.seq_epoch != old_epoch
        for acc in (ACC, ACC2):
            assert svc.event_cursor(acc) == (100, 81)
            for (a, o), m in owner_before.items():  # owner_last not regressed by the rotation
                assert svc.owner_head(a, o) == m
        # On the wire: the old-epoch cursor of both accounts gets resync{101}; an `earliest` client (N=0) replays
        # from the new lower bound 81 after resync{81}.
        stale = await h.connect("obs1", last_seq_map={ACC: 100, ACC2: 100}, seq_epoch=old_epoch)
        await _wire_done(h, stale, ACC, ACC2)
        for acc in (ACC, ACC2):
            assert _wire(stale, acc) == [("resync", acc, 101), ("replay_done", acc, 100)]
        await _wire_close(h, stale)
        earliest = await h.connect("obs1", last_seq_map={ACC: 0, ACC2: 0})
        await _wire_done(h, earliest, ACC, ACC2)
        for acc in (ACC, ACC2):
            assert _wire(earliest, acc) == (
                [("resync", acc, 81)] + [("ev", acc, s) for s in range(81, 101)] + [("replay_done", acc, 100)]
            )
        assert h.metric("nb_gap_resync_total{kind=epoch}") == 2
        assert h.metric("nb_gap_resync_total{kind=retention}") == 2

    # G2: 1..100 contiguous but ev_low=110 -> 101, nothing lost.
    db2 = tmp_path / "e37_g2.db"
    app = GatewayApp(_cfg(db2), clock=clock)
    try:
        _emit(app, ACC, 100)
    finally:
        app.db.close()
    _set_meta(db2, f"ev_low:{ACC}", "110")
    with pytest.raises(ConfigError):
        GatewayApp(_cfg(db2), clock=clock)
    rc, out, _err = _rotate(db2)
    assert rc == 0 and f"{ACC}: head=100 ev_low 110 -> 101 no_longer_replayable=0" in out
    assert _guard_violations(db2) == []
    app = GatewayApp(_cfg(db2), clock=clock)
    try:
        assert app.bus.retention_low[ACC] == 101
    finally:
        app.db.close()

    # Legal lower bound kept: 41..100 contiguous, ev_low=90, only G1 fails (guard ts_us altered); plus an empty
    # account with a stale ev_low/seq_head.
    db3 = tmp_path / "e37_g1.db"
    app = GatewayApp(_cfg(db3), clock=clock)
    try:
        _emit(app, ACC, 40)
        clock.advance(86_400)
        _emit(app, ACC, 60)
        await app.bus.prune_before_trading_day(clock.trading_day())
    finally:
        app.db.close()
    assert _seqs(db3, ACC) == list(range(41, 101))
    _set_meta(db3, f"ev_low:{ACC}", "90")
    seq_g, ts_g = _meta(db3)[f"seq_head:{ACC}"].split(":")
    _set_meta(db3, f"seq_head:{ACC}", f"{seq_g}:{int(ts_g) + 1}")
    assert {v.check for v in _guard_violations(db3)} == {"G1"}
    _set_meta(db3, f"ev_low:{ACC2}", "41")
    _set_meta(db3, f"seq_head:{ACC2}", "40:123")
    rc, out, _err = _rotate(db3)
    assert rc == 0 and f"{ACC}: head=100 ev_low 90 -> 90 no_longer_replayable=0" in out
    meta = _meta(db3)
    assert meta[f"ev_low:{ACC}"] == "90" and meta[f"seq_head:{ACC}"] == f"100:{ts_g}"
    assert meta[f"ev_low:{ACC2}"] == "1" and f"seq_head:{ACC2}" not in meta
    assert _guard_violations(db3) == []
    app = GatewayApp(_cfg(db3), clock=clock)
    try:
        assert app.bus.retention_low[ACC] == 90
    finally:
        app.db.close()


async def test_nb_evt_38_lock_taken_before_database_construction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-EVT-38: while GatewayApp.__init__ is paused inside migrate() the rotation tool fails and a second
    GatewayApp fails before constructing its Database, leaving file and meta unchanged; a construction that raises
    midway releases the lock so the next construction succeeds."""
    db = tmp_path / "e38.db"
    clock = FakeClock()
    first = GatewayApp(_cfg(db), clock=clock)
    try:
        _emit(first, ACC, 3)
    finally:
        first.db.close()

    constructed: list[Path] = []

    class _CountingDatabase(Database):
        def __init__(self, path: str | Path, **kw: Any) -> None:
            constructed.append(Path(path))
            super().__init__(path, **kw)

    monkeypatch.setattr(app_mod, "Database", _CountingDatabase)
    real_migrate = app_mod.migrate
    seen: dict[str, Any] = {}

    def _paused_migrate(dbo: Database, *, node_id: str) -> str:
        file_before = db.read_bytes()
        meta_before = sorted(tuple(r) for r in dbo.conn.execute("SELECT key, value FROM meta"))
        seen["tool"] = _rotate(db)
        n_before = len(constructed)
        try:
            GatewayApp(_cfg(db), clock=clock)
        except DatabaseInUseError as exc:
            seen["second"] = str(exc)
        seen["second_db_constructed"] = len(constructed) - n_before
        seen["file_same"] = db.read_bytes() == file_before
        seen["meta_same"] = sorted(tuple(r) for r in dbo.conn.execute("SELECT key, value FROM meta")) == meta_before
        return real_migrate(dbo, node_id=node_id)

    monkeypatch.setattr(app_mod, "migrate", _paused_migrate)
    app = GatewayApp(_cfg(db), clock=clock)
    app.db.close()
    assert seen["tool"][0] == rotate_seq_epoch.EXIT_IN_USE and "database is in use" in seen["tool"][2]
    assert "database is in use" in seen["second"]
    assert seen["second_db_constructed"] == 0 and seen["file_same"] and seen["meta_same"]

    def _failing_migrate(dbo: Database, *, node_id: str) -> str:
        raise RuntimeError("injected migrate failure")

    monkeypatch.setattr(app_mod, "migrate", _failing_migrate)
    with pytest.raises(RuntimeError, match="injected migrate failure"):
        GatewayApp(_cfg(db), clock=clock)

    class _FailingDatabase(Database):
        def __init__(self, path: str | Path, **kw: Any) -> None:
            raise sqlite3.OperationalError("injected open failure")

    monkeypatch.setattr(app_mod, "Database", _FailingDatabase)
    with pytest.raises(sqlite3.OperationalError):
        GatewayApp(_cfg(db), clock=clock)

    monkeypatch.setattr(app_mod, "Database", Database)
    monkeypatch.setattr(app_mod, "migrate", real_migrate)
    ok = GatewayApp(_cfg(db), clock=clock)
    try:
        assert ok.bus.head[ACC] == 3
    finally:
        ok.db.close()
    assert _rotate(db)[0] == 0
