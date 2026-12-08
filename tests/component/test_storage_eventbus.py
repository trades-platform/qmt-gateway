"""Component tests for SQLite WAL, UoW, EventBus seq/replay/LIVE, idempotency, and recovery."""

from __future__ import annotations

import asyncio
from pathlib import Path
import sqlite3
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import E_IDEMPOTENCY_CONFLICT, E_SAFE_MODE
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.event_bus import EventRecord, QueueEventSubscriber, StreamMarker
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.protocol.dto import BrokerOrderDTO
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.repos import GatewayRepo

TOK = "storage_test_token_must_be_at_least_32_chars_01"


def _cfg(db_path: Path, broker_account_id: str = "8880001", include_second: bool = False) -> Any:
    extra_acc = (
        '\n  htsc_credit_01: {agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}'
        if include_second
        else ""
    )
    return load_config_text(
        f"""
node_id: "1"
database:
  path: "{db_path.as_posix()}"
  event_retention_days: 5
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK}"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "{broker_account_id}", account_type: STOCK}}{extra_acc}
quotes:
  source_agents: [htsc-01]
"""
    )


def test_db_01_02_05_pragmas_rollback_and_safe_mode(tmp_path: Path) -> None:
    clock = FakeClock()
    db = Database(tmp_path / "t.db")
    try:
        migrate(db, node_id="1")
        ps = db.pragma_snapshot()
        assert ps["journal_mode"] == "wal"
        assert ps["synchronous"] == 1
        assert ps["busy_timeout"] == 5000
        assert ps["foreign_keys"] == 1

        # Verify cross-platform RFC 3986 read-only URI works cleanly
        ro = db.open_readonly()
        try:
            assert int(ro.execute("PRAGMA query_only").fetchone()[0]) == 1
        finally:
            ro.close()

        # T-DB-02: UoW rollback restores EventBus seq counter without holes
        from qmt_gateway.core.event_bus import EventBus
        from qmt_gateway.domain.accounts import AccountRef
        from qmt_gateway.domain.enums import AccountType

        repo = GatewayRepo(db)
        repo.sync_agents_and_accounts(
            {"htsc-01": "htsc"},
            [AccountRef("htsc_stock_01", "htsc", "htsc-01", "8880001", AccountType.STOCK)],
            now_us=clock.now_us(),
        )
        bus = EventBus(db, repo, clock=clock)
        # Build dummy snapshot via helper
        from tests.unit.test_state_machine import _order

        snap = _order().snapshot()
        with UnitOfWork(db) as uow:
            ev1 = bus.emit(uow, "htsc_stock_01", "s1", "order_update", None, snap)
        assert ev1.seq == 1

        with pytest.raises(RuntimeError):
            with UnitOfWork(db) as uow:
                ev_bad = bus.emit(uow, "htsc_stock_01", "s1", "order_update", None, snap)
                assert ev_bad.seq == 2
                raise RuntimeError("injected failure")
        assert bus.head["htsc_stock_01"] == 1

        with UnitOfWork(db) as uow:
            ev2 = bus.emit(uow, "htsc_stock_01", "s1", "order_update", None, snap)
        assert ev2.seq == 2

        # T-DB-05: COMMIT failure enters SAFE_MODE
        db._inject_commit_error = sqlite3.OperationalError("disk full")
        with pytest.raises(sqlite3.OperationalError):
            with UnitOfWork(db) as uow:
                uow.execute("SELECT 1")
        assert db.safe_mode is True
    finally:
        db.close()


def test_acc_03_account_remap_guard_and_disabled_retention(tmp_path: Path) -> None:
    db_path = tmp_path / "remap.db"
    app1 = GatewayApp(_cfg(db_path, broker_account_id="8880001", include_second=True))
    try:
        pass
    finally:
        app1.db.close()

    # Removing htsc_credit_01 marks it enabled=0 while preserving row
    app2 = GatewayApp(_cfg(db_path, broker_account_id="8880001", include_second=False))
    try:
        row = app2.db.conn.execute("SELECT enabled FROM accounts WHERE account_id='htsc_credit_01'").fetchone()
        assert int(row["enabled"]) == 0
    finally:
        app2.db.close()

    # Changing 4-tuple for htsc_stock_01 refuses startup without --allow-account-remap
    with pytest.raises(ConfigError):
        GatewayApp(_cfg(db_path, broker_account_id="9999999", include_second=False))

    # Allowed with allow_account_remap=True and writes audit_log
    app3 = GatewayApp(_cfg(db_path, broker_account_id="9999999", include_second=False), allow_account_remap=True)
    try:
        audits = app3.repo.list_audit_logs()
        assert any(a["action"] == "ACCOUNT_REMAP" for a in audits)
    finally:
        app3.db.close()


async def test_db_04_06_07_and_osm_12_13_14_and_tag_02(tmp_path: Path) -> None:
    clock = FakeClock()
    db_path = tmp_path / "oms.db"
    svc = await GatewayService.start(_cfg(db_path), clock=clock, run_ticker=False)
    app = svc._app
    ctx = CallerContext.internal("test")

    # Install a mock active AgentLink directly for deterministic component testing
    from qmt_gateway.core.agent_manager import AgentLink
    from qmt_gateway.protocol.rpc import RpcChannel
    from qmt_gateway.transport.spi import PeerSession, Prio, SessionStats

    class _DummySession(PeerSession):
        peer_id = "p1"
        remote_ip = "127.0.0.1"
        transport_name = "tcp"
        closed = False

        def __init__(self) -> None:
            self.sent: list[bytes] = []

        def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            self.sent.append(frame)
            return True

        def drop_lo(self, keys: object) -> int:
            return 0

        def pause_reading(self) -> None:
            pass

        def resume_reading(self) -> None:
            pass

        def set_max_frame_bytes(self, n: int) -> None:
            pass

        def close(self, reason: str) -> None:
            self.closed = True

        def hi_backlog_bytes(self) -> int:
            return 0

        async def wait_hi_below(self, nbytes: int) -> None:
            pass

        def stats(self) -> SessionStats:
            return SessionStats("p1", "127.0.0.1", "tcp", 0, 0, 0, 0, 0, 0, 0, 0)

    try:
        ds = _DummySession()
        link = AgentLink(
            agent_id="htsc-01",
            provider="htsc",
            instance_id="inst1",
            session_id="s1",
            link_epoch=1,
            instance_gen=1,
            codec="json",
            session=ds,
            rpc=RpcChannel(ds, link_epoch=1, clock=clock),
            ingest_last=0,
            active_quote_subs=set(),
            whole_quote_active=False,
            retx_overflow=False,
            last_rx_mono=clock.mono(),
            last_hb_sent_mono=clock.mono(),
        )
        app.agents._links["htsc-01"] = link
        app.agents.set_account_state("htsc_stock_01", AccountReadiness.READY)
        acct = app.router.get("htsc_stock_01")

        # T-DB-06: Place order idempotency & conflict
        cmd1 = PlaceOrderCmd("s1", "cid-1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000)
        r1 = await svc.place_order(ctx, cmd1)
        assert r1.duplicate is False and r1.ack_seq == 1
        assert len(ds.sent) == 1

        r1_dup = await svc.place_order(ctx, cmd1)
        assert r1_dup.duplicate is True and r1_dup.order.order_uid == r1.order.order_uid
        assert len(ds.sent) == 1  # Never resent!

        cmd1_conflict = PlaceOrderCmd(
            "s1", "cid-1", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=200, price_e4=100_000
        )
        with pytest.raises(GatewayError) as exc:
            await svc.place_order(ctx, cmd1_conflict)
        assert exc.value.code == E_IDEMPOTENCY_CONFLICT

        # T-DB-07: after_commit_io exception keeps memory indices intact so broker callback hits order
        app.oms._inject_after_commit_io_error = True
        cmd2 = PlaceOrderCmd("s1", "cid-2", "htsc_stock_01", OrderBiz.BUY, "000001.SZ", qty=100, price_e4=120_000)
        r2 = await svc.place_order(ctx, cmd2)
        assert r2.order.broker_tag in app.oms.by_tag

        # T-OSM-12: Both orders receive status 48 with broker_order_id="0" -> no UNIQUE index conflict!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    order_sys_id="0",
                    exchange="SH",
                    instrument="600000",
                    symbol="600000.SH",
                    status=48,
                    volume=100,
                    side="BUY",
                    remark=r1.order.broker_tag,
                ),
                ObsKey(1, 1, 0),
                "CALLBACK",
            )
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    order_sys_id="0",
                    exchange="SZ",
                    instrument="000001",
                    symbol="000001.SZ",
                    status=48,
                    volume=100,
                    side="BUY",
                    remark=r2.order.broker_tag,
                ),
                ObsKey(1, 2, 0),
                "CALLBACK",
            )

        # T-OSM-13: Same broker_order_id "SHARED1" on SH and SZ coexist!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    order_sys_id="SHARED1",
                    exchange="SH",
                    instrument="600000",
                    symbol="600000.SH",
                    status=50,
                    volume=100,
                    side="BUY",
                    remark=r1.order.broker_tag,
                ),
                ObsKey(1, 3, 0),
                "CALLBACK",
            )
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    order_sys_id="SHARED1",
                    exchange="SZ",
                    instrument="000001",
                    symbol="000001.SZ",
                    status=50,
                    volume=100,
                    side="BUY",
                    remark=r2.order.broker_tag,
                ),
                ObsKey(1, 4, 0),
                "CALLBACK",
            )
        assert (await svc.get_order(ctx, r1.order.order_uid)).broker_order_id == "SHARED1"
        assert (await svc.get_order(ctx, r2.order.order_uid)).broker_order_id == "SHARED1"

        # T-OSM-14: TagConflict writes broker_orders_external(conflict=1) + alert without rolling back UoW!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    account_type="STOCK",
                    order_sys_id="CONFLICT9",
                    exchange="SH",
                    instrument="600519",
                    symbol="600519.SH",
                    status=50,
                    volume=100,
                    side="BUY",
                    remark=r1.order.broker_tag,
                ),
                ObsKey(1, 5, 0),
                "CALLBACK",
            )
            app.repo.set_ingest_aseq(uow, "htsc-01", "inst1", 1, 5, clock.now_us())
        exts = app.repo.list_external_orders("htsc_stock_01")
        assert any(e["broker_order_id"] == "CONFLICT9" and int(e["conflict"]) == 1 for e in exts)
        assert any(a.code == "TAG_CONFLICT" for a in svc.health().recent_alerts)

        # Pause risk switch and check restart recovery (T-DB-04 & T-TAG-02)
        await svc.pause(ctx, "GLOBAL", "*", "maint")
        saved_head = app.bus.head["htsc_stock_01"]
        await svc.stop()

        svc2 = await GatewayService.start(_cfg(db_path), clock=clock, run_ticker=False)
        try:
            assert svc2._app.bus.head["htsc_stock_01"] == saved_head
            assert svc2._app.risk.is_paused("htsc_stock_01", "s1")[0] is True
            assert svc2._app.risk.get_contrib("htsc_stock_01").open_orders == 2
            # Tag allocator continues from 3
            with UnitOfWork(svc2._app.db) as uow:
                c3 = svc2._app.repo.allocate_tag_counter(uow, "1", clock.trading_day())
            assert c3 == 3
            # SAFE_MODE rejects new orders
            svc2._app.db.enter_safe_mode("test")
            with pytest.raises(GatewayError) as exc_sm:
                await svc2.place_order(
                    ctx,
                    PlaceOrderCmd("s1", "cid-3", "htsc_stock_01", OrderBiz.BUY, "600000.SH", qty=100, price_e4=100_000),
                )
            assert exc_sm.value.code == E_SAFE_MODE
        finally:
            await svc2.stop()
    finally:
        if app._running:
            await svc.stop()


async def test_seq_01_02_03_04_05_06_07_event_bus_streaming(tmp_path: Path) -> None:
    clock = FakeClock()
    svc = await GatewayService.start(_cfg(tmp_path / "seq.db"), clock=clock, run_ticker=False)
    app = svc._app
    from tests.unit.test_state_machine import _order

    snap = _order().snapshot()
    try:
        # Emit 600 events interleaved between two owners s1 & s2
        for i in range(1, 601):
            owner = "s1" if i % 2 == 1 else "s2"
            with UnitOfWork(app.db) as uow:
                ev = app.bus.emit(uow, "htsc_stock_01", owner, "order_update", None, snap)
            assert ev.seq == i

        # T-SEQ-07 & T-SEQ-05: read_events pagination & owner visibility
        ctx_s1 = CallerContext.internal("s1", allowed_owners=frozenset({"s1"}), observe_all=False)
        page = await svc.read_events(ctx_s1, "htsc_stock_01", after_seq=0, limit=50)
        assert len(page) == 50
        assert all(r.owner_strategy_id == "s1" for r in page)
        assert [r.seq for r in page] == list(range(1, 100, 2))

        # T-SEQ-03: Clear ring cache so replay must read from SQLite
        app.bus.ring["htsc_stock_01"].clear()

        # T-SEQ-02: Concurrent live writer + streaming catch-up -> exact sequence, 0 gaps, 0 duplicates!
        ctx_all = CallerContext.internal("all")
        received: list[int] = []
        replay_done_seq: list[int] = []

        async def _consumer() -> None:
            async for item in svc.stream_events(ctx_all, "htsc_stock_01", after_seq=100):
                if isinstance(item, StreamMarker):
                    if item.kind == "replay_done":
                        replay_done_seq.append(item.seq)
                        if received and received[-1] >= 700:
                            break
                else:
                    received.append(item.seq)
                    if item.seq == 700 and replay_done_seq:
                        break

        async def _producer() -> None:
            for _ in range(100):
                with UnitOfWork(app.db) as uow:
                    app.bus.emit(uow, "htsc_stock_01", "s1", "order_update", None, snap)
                await asyncio.sleep(0)

        await asyncio.gather(_consumer(), _producer())
        assert received == list(range(101, 701))
        assert len(replay_done_seq) == 1

        # T-SEQ-04: Retention truncation emits resync marker
        app.bus.retention_low["htsc_stock_01"] = 500
        markers: list[StreamMarker] = []
        async for item in svc.stream_events(ctx_all, "htsc_stock_01", after_seq=10):
            if isinstance(item, StreamMarker):
                markers.append(item)
                if item.kind == "replay_done":
                    break
        assert any(m.kind == "resync" and m.seq == 500 for m in markers)

        # T-SEQ-06: Overflow subscriber detached with E_BUSY, then resumes seamlessly from last seq
        sub = QueueEventSubscriber("tiny", ctx_all, maxsize=3)
        await app.bus.attach(sub, "htsc_stock_01", after_seq=-1)
        _ = await sub.next_item()  # replay_done
        for _ in range(5):
            with UnitOfWork(app.db) as uow:
                app.bus.emit(uow, "htsc_stock_01", "s1", "order_update", None, snap)
        got_seqs: list[int] = []
        with pytest.raises(GatewayError) as exc_ov:
            while True:
                it = await sub.next_item()
                if isinstance(it, EventRecord):
                    got_seqs.append(it.seq)
        assert exc_ov.value.code == "E_BUSY"
        resumed = await svc.read_events(ctx_all, "htsc_stock_01", after_seq=got_seqs[-1], limit=10)
        assert got_seqs + [r.seq for r in resumed] == list(range(701, 706))
    finally:
        await svc.stop()
