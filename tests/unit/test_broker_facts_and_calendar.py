"""Batch B2 unit tests: broker facts pure functions, missing-price overtake, unpriced trade &
conditional repricing, same-terminal explicit 0 release, ORPHAN claim parity, zero-fill fee,
overnight unproven_qty retention across reload & rollover, and three-state TradingCalendar.
"""

from __future__ import annotations

import asyncio
import datetime
from collections.abc import Iterable
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import CalendarConfig, load_config_text
from qmt_gateway.constants import (
    STATUS_CANCELED,
    STATUS_REPORTED,
    STATUS_SUCCEEDED,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.calendar import TradingCalendar
from qmt_gateway.core.exchange_calendar import ExchangeCalendar, hkex_fetcher, parse_hkex_year, parse_month
from qmt_gateway.core.oms import OMS
from qmt_gateway.core.reconciler import Reconciler
from qmt_gateway.core.risk import RiskEngine
from qmt_gateway.domain.accounts import AccountRouter
from qmt_gateway.domain.enums import (
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import (
    ObsKey,
    Order,
    fee_est_e4,
    order_day_buy_e4,
    order_eff_amount_e4,
    order_eff_qty,
    order_open_qty,
)
from qmt_gateway.domain.state_machine import (
    BrokerOrderObs,
    BrokerTradeObs,
    apply_order_obs_ex,
    apply_trade,
)
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerTradeDTO
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.repos import GatewayRepo
from qmt_gateway.transport.http_json import HttpJsonError, HttpsJsonClient

AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"


def _make_order(
    *,
    uid: int = 1,
    side: Side = Side.BUY,
    qty: int = 1000,
    ref_price_e4: int = 100_000,  # ¥10.0000
    state: OrderState = OrderState.ACCEPTED,
    state_source: StateSource = StateSource.BROKER,
    broker_order_id: str | None = "brk-1",
    broker_tag: str = "Q1A01000001",
    trading_day: str = "20261222",
    fee_ver: int | None = None,
) -> Order:
    return Order(
        order_uid=uid,
        strategy_id="s1",
        client_order_id=f"cid-{uid}-{broker_tag}",
        account_id="acc_stock",
        account_type=AccountType.STOCK,
        trading_day=trading_day,
        exchange="SH",
        symbol="600000.SH",
        biz=OrderBiz.BUY if side is Side.BUY else OrderBiz.SELL,
        risk_class=RiskClass.OPEN_LONG if side is Side.BUY else RiskClass.REDUCE,
        side=side,
        price_type=PriceType.LIMIT,
        price_e4=ref_price_e4,
        protect_price_e4=None,
        qty=qty,
        amount_e4=None,
        op_type=23 if side is Side.BUY else 24,
        order_type=1101,
        pr_type=11,
        ref_price_e4=ref_price_e4,
        notional_e4=ref_price_e4 * qty,
        broker_tag=broker_tag,
        broker_order_id=broker_order_id,
        state=state,
        state_source=state_source,
        broker_status=STATUS_REPORTED,
        filled_qty=0,
        filled_amount_e4=0,
        avg_price_e4=None,
        status_filled_qty=0,
        status_filled_amount_e4=0,
        trade_qty_sum=0,
        trade_amount_sum_e4=0,
        cancel_state=CancelState.NONE,
        reject_code=None,
        reject_msg=None,
        recon_flag=None,
        grace_enter_gen=None,
        grace_enter_aseq=None,
        grace_deadline_us=None,
        grace_misses=0,
        req_fingerprint=f"fp-{uid}",
        agent_id="htsc-01",
        agent_instance_id="inst-1",
        link_epoch=1,
        agent_req_id=uid,
        last_obs_gen=1,
        last_obs_aseq=1,
        last_obs_qseq=0,
        ack_seq=1,
        tags=None,
        created_us=1_700_000_000_000_000,
        sent_us=1_700_000_000_000_000,
        dispatched_us=1_700_000_000_000_000,
        broker_ack_us=1_700_000_000_000_000,
        updated_us=1_700_000_000_000_000,
        terminal_us=None,
        version=0,
        fee_ver=fee_ver,
    )


def _minimal_cfg() -> Any:
    return load_config_text(
        'node_id: "1"\n'
        'agent_listen:\n  endpoints: ["tcp://127.0.0.1:7101"]\n'
        f'agents:\n  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        'accounts:\n  acc_stock: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
    )


# ---- 1. Pure functions: missing-price overtake, Agent price=0 trade, zero-fill fee ----


def test_missing_price_order_update_overtakes_trade_buy_vs_sell() -> None:
    # BUY: order_update overtakes trade with status_filled_qty=500, status_filled_amount_e4=0
    buy_o = _make_order(side=Side.BUY, qty=1000, ref_price_e4=100_000)
    # First 200 priced trade arrives (@ ¥10.20 = 102_000)
    buy_o = apply_trade(buy_o, BrokerTradeObs(trade_id="t1", order_sys_id="brk-1", price_e4=102_000, volume=200))
    assert buy_o.filled_qty == 200 and buy_o.filled_amount_e4 == 20_400_000
    # Now status overtakes with traded_volume=500, traded_amount=0
    buy_o2, _ = apply_order_obs_ex(
        buy_o,
        BrokerOrderObs(order_sys_id="brk-1", status=STATUS_REPORTED, traded_volume=500, traded_amount_e4=0),
        ObsKey(1, 2, 0),
        now_us=2,
    )
    assert buy_o2 is not None
    assert buy_o2.filled_qty == 500
    # filled_amount_e4 never regresses to 0
    assert buy_o2.filled_amount_e4 == 20_400_000
    # Conservative BUY eff_amount holds 20_400_000 + 300 * 100_000 = 50_400_000!
    assert order_eff_qty(buy_o2) == 500
    assert order_eff_amount_e4(buy_o2) == 50_400_000
    # Total day_buy = 500 * 100_000 (open) + 50_400_000 (eff_amount) = 100_400_000 (no double-spend!)
    assert order_day_buy_e4(buy_o2) == 100_400_000

    # SELL: missing price gap MUST NOT over-credit!
    sell_o = _make_order(side=Side.SELL, qty=1000, ref_price_e4=100_000)
    sell_o = apply_trade(sell_o, BrokerTradeObs(trade_id="s1", order_sys_id="brk-1", price_e4=102_000, volume=200))
    sell_o2, _ = apply_order_obs_ex(
        sell_o,
        BrokerOrderObs(order_sys_id="brk-1", status=STATUS_REPORTED, traded_volume=500, traded_amount_e4=0),
        ObsKey(1, 2, 0),
        now_us=2,
    )
    assert sell_o2 is not None
    assert order_eff_amount_e4(sell_o2) == 20_400_000  # SELL never over-credits missing 300 shares!


def test_agent_zero_price_trade_and_fee_est_pure_functions() -> None:
    o = _make_order(side=Side.BUY, qty=500, ref_price_e4=100_000)
    o = apply_trade(o, BrokerTradeObs(trade_id="t0", order_sys_id="brk-1", price_e4=0, volume=300, amount_e4=0))
    assert o.unpriced_qty == 300
    assert order_eff_amount_e4(o) == 30_000_000  # BUY holds gap * ref_price
    assert order_day_buy_e4(o) == 50_000_000

    # Zero-fill fee MUST be 0 (never ¥5 min commission on 0 fill!)
    assert fee_est_e4(Side.BUY, 0) == 0
    assert fee_est_e4(Side.SELL, 0) == 0
    # Min commission ¥5 (50_000 e4) applied once on small BUY; xfer = ceil(1_000_000 * 10 / 1e6) = 10
    assert fee_est_e4(Side.BUY, 1_000_000) == 50_010
    # SELL adds stamp duty: ceil(1_000_000 * 500 / 1e6) = 500
    assert fee_est_e4(Side.SELL, 1_000_000) == 50_510
    # Large fill above min commission (¥100,000 = 1_000_000_000 e4): comm=250_000, xfer=10_000, stamp=500_000
    assert fee_est_e4(Side.BUY, 1_000_000_000) == 260_000
    assert fee_est_e4(Side.SELL, 1_000_000_000) == 760_000


# ---- 2. Same-terminal explicit 0 release & unproven_qty monotonicity ----


def test_same_terminal_explicit_zero_releases_unproven_qty() -> None:
    o = _make_order(qty=1000, ref_price_e4=100_000)
    # 1. CANCELLED arrives with traded_volume=None -> unproven_qty = 1000
    o1, _ = apply_order_obs_ex(
        o,
        BrokerOrderObs(order_sys_id="brk-1", status=STATUS_CANCELED, traded_volume=None),
        ObsKey(1, 2, 0),
        now_us=10,
    )
    assert o1 is not None
    assert o1.state is OrderState.CANCELLED
    assert o1.unproven_qty == 1000 and o1.unproven_reason == "FILL_QTY_MISSING"
    assert order_open_qty(o1) == 1000

    # 2. Same-terminal CANCELLED arrives with EXPLICIT traded_volume=0 -> MUST release unproven_qty!
    o2, _ = apply_order_obs_ex(
        o1,
        BrokerOrderObs(order_sys_id="brk-1", status=STATUS_CANCELED, traded_volume=0),
        ObsKey(1, 3, 0),
        now_us=20,
    )
    assert o2 is not None  # NOT silently dropped!
    assert o2.version == o1.version + 1
    assert o2.unproven_qty == 0 and o2.unproven_reason is None
    assert order_open_qty(o2) == 0

    # 3. Later missing-volume CANCELLED report MUST NOT re-freeze unproven_qty!
    o3, _ = apply_order_obs_ex(
        o2,
        BrokerOrderObs(order_sys_id="brk-1", status=STATUS_CANCELED, traded_volume=None),
        ObsKey(1, 4, 0),
        now_us=30,
    )
    assert o3 is None  # no regression, no visible diff

    # 4. FILLED with filled < qty -> unproven_qty = rem; late trade releases it
    f0 = _make_order(qty=500, ref_price_e4=100_000)
    f1, _ = apply_order_obs_ex(
        f0,
        BrokerOrderObs(order_sys_id="brk-1", status=STATUS_SUCCEEDED, traded_volume=200, traded_amount_e4=20_000_000),
        ObsKey(1, 2, 0),
        now_us=40,
    )
    assert f1 is not None and f1.unproven_qty == 300 and f1.unproven_reason == "FILL_QTY_MISSING"
    f2 = apply_trade(f1, BrokerTradeObs(trade_id="tf", order_sys_id="brk-1", price_e4=100_000, volume=500))
    assert f2.unproven_qty == 0 and f2.unproven_reason is None


# ---- 3. Conditional repricing (once only, RECON not dropping unpriced key, ORPHAN claim parity) ----


def test_conditional_repricing_seen_trades_and_orphan_claim_parity(tmp_path: Path) -> None:
    cfg = _minimal_cfg()
    clock = FakeClock()
    db = Database(tmp_path / "reprice.db")
    try:
        migrate(db, node_id="1")
        repo = GatewayRepo(db)
        router = AccountRouter(cfg.build_account_refs())
        repo.sync_agents_and_accounts({"htsc-01": "htsc"}, router.all_accounts(), now_us=clock.now_us())
        from qmt_gateway.core.account_cache import AccountCache
        from qmt_gateway.core.event_bus import EventBus
        from qmt_gateway.core.quotes import QuoteHub

        alerts = AlertSink(clock=clock)
        cache = AccountCache(clock=clock, alerts=alerts)
        bus = EventBus(db, repo, clock=clock)
        risk = RiskEngine(cfg.risk, db, repo, cache, clock=clock, alerts=alerts)
        quotes = QuoteHub(cfg.quotes, alerts, clock=clock)
        oms = OMS(cfg, router, db, repo, bus, risk, agents=None, quotes=quotes, alerts=alerts, clock=clock)  # type: ignore[arg-type]
        acct = router.get("acc_stock")

        # 3a. Direct unpriced trade -> NOT in seen_trades -> conditional reprice ONCE ONLY!
        o1 = _make_order(uid=0, broker_order_id="brk-101", broker_tag="Q1A01000001", trading_day=clock.trading_day())
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o1)
            uow.after_commit_state(lambda: oms._index_order(o1))

        unpriced_dto = BrokerTradeDTO(
            broker_account_id="8880001",
            trade_id="TR-1",
            order_sys_id="brk-101",
            exchange="SH",
            symbol="600000.SH",
            price=0.0,
            volume=300,
            amount=0.0,
            trade_date=clock.trading_day(),
        )
        with UnitOfWork(db) as uow:
            oms.ingest_trade(uow, acct, unpriced_dto, "CALLBACK")
        tkey = (acct.account_id, clock.trading_day(), "SH", "TR-1", "brk-101")
        assert tkey not in oms.seen_trades  # RECON must NOT skip unpriced key!
        assert oms.orders[o1.order_uid].unpriced_qty == 300
        assert oms.orders[o1.order_uid].trade_amount_sum_e4 == 0

        # Now RECON delivers repriced version of TR-1
        priced_dto = BrokerTradeDTO(
            broker_account_id="8880001",
            trade_id="TR-1",
            order_sys_id="brk-101",
            exchange="SH",
            symbol="600000.SH",
            price=10.5,
            volume=300,
            amount=3150.0,
            trade_date=clock.trading_day(),
        )
        with UnitOfWork(db) as uow:
            oms.ingest_trade(uow, acct, priced_dto, "RECON")
        assert tkey in oms.seen_trades
        assert oms.orders[o1.order_uid].unpriced_qty == 0
        assert oms.orders[o1.order_uid].trade_amount_sum_e4 == 31_500_000

        # Replay AGAIN after simulating restart (clear seen_trades) -> MUST NOT double-credit!
        oms.seen_trades.clear()
        with UnitOfWork(db) as uow:
            oms.ingest_trade(uow, acct, priced_dto, "RECON")
        assert oms.orders[o1.order_uid].trade_amount_sum_e4 == 31_500_000

        # 3b. ORPHAN unpriced trade claimed later -> shares identical unpriced_qty + repricing!
        from qmt_gateway.domain.broker_tag import make_tag

        tag2 = make_tag("Q", "1", clock.trading_date(), 2)
        o2 = _make_order(uid=0, broker_order_id=None, broker_tag=tag2, trading_day=clock.trading_day())
        o2.state = OrderState.SUBMITTED
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, o2)
            uow.after_commit_state(lambda: oms._index_order(o2))

        orphan_unpriced = BrokerTradeDTO(
            broker_account_id="8880001",
            trade_id="TR-ORPH",
            order_sys_id="brk-202",
            exchange="SH",
            symbol="600000.SH",
            price=0.0,
            volume=400,
            amount=0.0,
            trade_date=clock.trading_day(),
        )
        with UnitOfWork(db) as uow:
            oms.ingest_trade(uow, acct, orphan_unpriced, "CALLBACK")
        # Now order_update claims brk-202 by tag -> claims orphan trade!
        claim_dto = BrokerOrderDTO(
            broker_account_id="8880001",
            order_sys_id="brk-202",
            exchange="SH",
            symbol="600000.SH",
            status=STATUS_REPORTED,
            volume=1000,
            remark=tag2,
            insert_date=clock.trading_day(),
        )
        with UnitOfWork(db) as uow:
            oms.ingest_order(uow, acct, claim_dto, ObsKey(1, 5, 0), "CALLBACK")
        assert oms.orders[o2.order_uid].trade_qty_sum == 400
        assert oms.orders[o2.order_uid].unpriced_qty == 400

        # Conditional reprice on the now-LINKED orphan trade!
        orphan_priced = BrokerTradeDTO(
            broker_account_id="8880001",
            trade_id="TR-ORPH",
            order_sys_id="brk-202",
            exchange="SH",
            symbol="600000.SH",
            price=11.0,
            volume=400,
            amount=4400.0,
            trade_date=clock.trading_day(),
        )
        with UnitOfWork(db) as uow:
            oms.ingest_trade(uow, acct, orphan_priced, "RECON")
        assert oms.orders[o2.order_uid].unpriced_qty == 0
        assert oms.orders[o2.order_uid].trade_amount_sum_e4 == 44_000_000
    finally:
        db.close()


# ---- 4. Overnight unproven_qty retention across reload & day rollover + EOD raw-query check ----


def test_overnight_unproven_qty_preserved_across_reload_and_rollover(tmp_path: Path) -> None:
    cfg = _minimal_cfg()
    day1 = datetime.datetime(2026, 12, 22, 15, 45, tzinfo=datetime.timezone(datetime.timedelta(hours=8)))
    clock = FakeClock(now_us=int(day1.timestamp() * 1_000_000))
    db = Database(tmp_path / "overnight.db")
    try:
        migrate(db, node_id="1")
        repo = GatewayRepo(db)
        router = AccountRouter(cfg.build_account_refs())
        repo.sync_agents_and_accounts({"htsc-01": "htsc"}, router.all_accounts(), now_us=clock.now_us())
        # Seed a fee_ver row for the shared-account order
        db.conn.execute(
            "INSERT INTO alloc_fee_schedules(params_json, created_us) VALUES('{\"schema\":1}', ?)",
            (clock.now_us(),),
        )
        fv = int(db.conn.execute("SELECT fee_ver FROM alloc_fee_schedules LIMIT 1").fetchone()[0])

        from qmt_gateway.core.account_cache import AccountCache
        from qmt_gateway.core.event_bus import EventBus
        from qmt_gateway.core.quotes import QuoteHub

        alerts = AlertSink(clock=clock)
        cache = AccountCache(clock=clock, alerts=alerts)
        bus = EventBus(db, repo, clock=clock)
        risk = RiskEngine(cfg.risk, db, repo, cache, clock=clock, alerts=alerts)
        quotes = QuoteHub(cfg.quotes, alerts, clock=clock)
        oms = OMS(cfg, router, db, repo, bus, risk, agents=None, quotes=quotes, alerts=alerts, clock=clock)  # type: ignore[arg-type]
        recon = Reconciler(
            cfg, router, db, repo, bus, oms, agents=None, cache=cache, quotes=quotes, alerts=alerts, clock=clock  # type: ignore[arg-type]
        )
        acct = router.get("acc_stock")

        # 3 orders on day1:
        # o_shared_unseen: fee_ver=fv, NOT returned by EOD raw_orders -> unproven_qty=1000 (EXPIRED_UNSEEN)
        # o_shared_seen:   fee_ver=fv, returned by EOD raw_orders with traded_volume=0 -> unproven_qty=0
        # o_excl_unseen:   fee_ver=None, NOT returned -> unproven_qty=1000, NOT loaded overnight on day2!
        o_shared_unseen = _make_order(
            uid=0, broker_order_id="b-1", broker_tag="Q1A01000001", trading_day="20261222", fee_ver=fv
        )
        o_shared_seen = _make_order(
            uid=0, broker_order_id="b-2", broker_tag="Q1A01000002", trading_day="20261222", fee_ver=fv
        )
        o_excl_unseen = _make_order(
            uid=0, broker_order_id="b-3", broker_tag="Q1A01000003", trading_day="20261222", fee_ver=None
        )
        with UnitOfWork(db) as uow:
            for o in (o_shared_unseen, o_shared_seen, o_excl_unseen):
                repo.insert_order(uow, o)
                uow.after_commit_state(lambda ord_=o: oms._index_order(ord_))

        raw_orders = [
            BrokerOrderDTO(
                broker_account_id="8880001",
                order_sys_id="b-2",
                exchange="SH",
                symbol="600000.SH",
                status=STATUS_REPORTED,
                traded_volume=0,
            )
        ]
        with UnitOfWork(db) as uow:
            recon._eod_finalize(uow, acct, "20261222", raw_orders=raw_orders)

        assert oms.orders[o_shared_unseen.order_uid].unproven_qty == 1000
        assert oms.orders[o_shared_unseen.order_uid].unproven_reason == "EXPIRED_UNSEEN"
        assert oms.orders[o_shared_seen.order_uid].unproven_qty == 0
        assert oms.orders[o_excl_unseen.order_uid].unproven_qty == 1000

        # Advance to day2 (20261223) and test BOTH clear_day_caches AND load_from_db!
        clock.advance(86_400)
        assert clock.trading_day() == "20261223"
        oms.clear_day_caches("20261223")
        assert o_shared_unseen.order_uid in oms.orders
        assert o_shared_seen.order_uid not in oms.orders
        assert o_excl_unseen.order_uid not in oms.orders

        oms.load_from_db()
        assert o_shared_unseen.order_uid in oms.orders
        assert oms.orders[o_shared_unseen.order_uid].unproven_qty == 1000
        assert o_shared_seen.order_uid not in oms.orders
        assert o_excl_unseen.order_uid not in oms.orders
    finally:
        db.close()


# ---- 5. Three-state TradingCalendar: empty response NOT cached, left-closed right-open windows ----


async def test_trading_calendar_three_state_and_windows() -> None:
    # 2026-12-22 is a Tuesday
    tue_open = datetime.datetime(2026, 12, 22, 9, 15, tzinfo=datetime.timezone(datetime.timedelta(hours=8)))
    clock = FakeClock(now_us=int(tue_open.timestamp() * 1_000_000))
    alerts = AlertSink(clock=clock)
    calls: list[dict[str, Any]] = []
    responses: list[dict[str, Any]] = [
        {"dates": []},  # 1st call: empty list -> MUST NOT cache!
        {"dates": ["20261221"]},  # 2nd call: only dates < D -> UNKNOWN!
        {"dates": ["20261221", "20261222"]},  # 3rd call: includes D -> True!
    ]

    async def _fake_rpc(
        agent_id: str, method: str, params: dict[str, Any], *, timeout_s: float | None = None
    ) -> dict[str, Any]:
        calls.append({"agent_id": agent_id, "method": method, "params": params})
        return responses.pop(0)

    cal = TradingCalendar(
        CalendarConfig(
            order_windows=["09:15-11:30", "13:00-15:00"],
            no_cancel_windows=["09:20-09:25", "14:57-15:00"],
        ),
        clock=clock,
        alerts=alerts,
        rpc_caller=_fake_rpc,
        source_selector=lambda: "htsc-01",
    )

    assert cal.is_trading_day("20261227") is False  # Sunday

    # Initially unknown on Tuesday -> fail-closed
    assert cal.is_trading_day("20261222") is None
    assert cal.can_place_order(tue_open)[0] is False

    # Call 1: empty list -> still unknown, alert emitted, NOT cached for 1h!
    assert await cal.refresh("20261222") is None
    assert cal.is_trading_day("20261222") is None
    assert any(a.code == "CALENDAR_UNKNOWN" for a in alerts.recent(10))

    # Call 2: only earlier date -> still unknown
    assert await cal.refresh("20261222") is None
    assert cal.is_trading_day("20261222") is None
    unknown = cal.revision

    # Call 3: includes 20261222 -> confirmed trading day!
    assert await cal.refresh("20261222") is True
    assert cal.revision != unknown
    assert cal.is_trading_day("20261222") is True
    assert len(calls) == 3

    # Left-closed, right-open order windows: [09:15, 11:30) and [13:00, 15:00)
    tz = datetime.timezone(datetime.timedelta(hours=8))
    assert cal.can_place_order(datetime.datetime(2026, 12, 22, 9, 14, tzinfo=tz))[0] is False
    assert cal.can_place_order(datetime.datetime(2026, 12, 22, 9, 15, tzinfo=tz))[0] is True
    assert cal.can_place_order(datetime.datetime(2026, 12, 22, 11, 29, tzinfo=tz))[0] is True
    assert cal.can_place_order(datetime.datetime(2026, 12, 22, 11, 30, tzinfo=tz))[0] is False
    assert cal.can_place_order(datetime.datetime(2026, 12, 22, 13, 0, tzinfo=tz))[0] is True
    assert cal.can_place_order(datetime.datetime(2026, 12, 22, 15, 0, tzinfo=tz))[0] is False

    # Left-closed, right-open no-cancel windows: [09:20, 09:25) and [14:57, 15:00)
    assert cal.is_in_no_cancel_window(datetime.datetime(2026, 12, 22, 9, 20, tzinfo=tz)) is True
    assert cal.is_in_no_cancel_window(datetime.datetime(2026, 12, 22, 9, 25, tzinfo=tz)) is False
    assert cal.is_in_no_cancel_window(datetime.datetime(2026, 12, 22, 14, 57, tzinfo=tz)) is True
    assert cal.is_in_no_cancel_window(datetime.datetime(2026, 12, 22, 15, 0, tzinfo=tz)) is False

    # Effective calendar DTO snapshot
    eff = cal.effective_calendar(tue_open)
    assert eff.trading_day == "20261222" and eff.is_trading_day is True
    assert eff.order_windows == ("09:15-11:30", "13:00-15:00")


# ---- 6. B2 R1 regressions (B2-01 sysid reuse, #4 calendar alert spam, #5 status amount preservation) ----


def test_next_day_sysid_reuse_does_not_clear_prior_day_unproven_qty(tmp_path: Path) -> None:
    """B2-01: exchange order_sys_id reused on day2 must NOT clear day1's unproven_qty."""
    cfg = _minimal_cfg()
    day2 = datetime.datetime(2026, 12, 23, 9, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=8)))
    clock = FakeClock(now_us=int(day2.timestamp() * 1_000_000))
    db = Database(tmp_path / "sysid_reuse.db")
    try:
        migrate(db, node_id="1")
        repo = GatewayRepo(db)
        router = AccountRouter(cfg.build_account_refs())
        repo.sync_agents_and_accounts({"htsc-01": "htsc"}, router.all_accounts(), now_us=clock.now_us())
        from qmt_gateway.core.account_cache import AccountCache
        from qmt_gateway.core.event_bus import EventBus
        from qmt_gateway.core.quotes import QuoteHub

        alerts = AlertSink(clock=clock)
        cache = AccountCache(clock=clock, alerts=alerts)
        bus = EventBus(db, repo, clock=clock)
        risk = RiskEngine(cfg.risk, db, repo, cache, clock=clock, alerts=alerts)
        quotes = QuoteHub(cfg.quotes, alerts, clock=clock)
        oms = OMS(cfg, router, db, repo, bus, risk, agents=None, quotes=quotes, alerts=alerts, clock=clock)  # type: ignore[arg-type]
        recon = Reconciler(
            cfg, router, db, repo, bus, oms, agents=None, cache=cache, quotes=quotes, alerts=alerts, clock=clock  # type: ignore[arg-type]
        )
        acct = router.get("acc_stock")

        # Yesterday's open order with broker_order_id="123"
        old_o = _make_order(
            uid=0, broker_order_id="123", broker_tag="Q1A01000010", trading_day="20261222", qty=1000
        )
        with UnitOfWork(db) as uow:
            repo.insert_order(uow, old_o)
            uow.after_commit_state(lambda: oms._index_order(old_o))

        # Today's broker list has an unrelated external order that reuses order_sys_id="123" (no insert_date -> today)
        today_raw = [
            BrokerOrderDTO(
                broker_account_id="8880001",
                order_sys_id="123",
                exchange="SH",
                symbol="600000.SH",
                status=STATUS_REPORTED,
                traded_volume=0,
                insert_date="20261223",
            ),
            BrokerOrderDTO(
                broker_account_id="8880001",
                order_sys_id="123",
                exchange="SH",
                symbol="600000.SH",
                status=STATUS_REPORTED,
                traded_volume=0,
                insert_date=None,  # defaults to today (20261223)
            ),
        ]
        with UnitOfWork(db) as uow:
            recon._finalize_prior_days(uow, acct, "20261223", raw_orders=today_raw)

        expired = oms.orders[old_o.order_uid]
        assert expired.state is OrderState.EXPIRED
        assert expired.unproven_qty == 1000
        assert expired.unproven_reason == "EXPIRED_UNSEEN"
    finally:
        db.close()


def test_status_amount_preserved_when_unpriced_trade_arrives() -> None:
    """Finding #5: visible filled_amount_e4 keeps status_filled_amount_e4 while an unpriced trade gap exists."""
    o = _make_order(side=Side.BUY, qty=1000, ref_price_e4=100_000)
    o1, _ = apply_order_obs_ex(
        o,
        BrokerOrderObs(
            order_sys_id="brk-1",
            status=STATUS_SUCCEEDED,
            traded_volume=1000,
            traded_amount_e4=99_000_000,
        ),
        ObsKey(1, 2, 0),
        now_us=10,
    )
    assert o1 is not None and o1.filled_amount_e4 == 99_000_000

    # Price=0 trade arrives before repricing -> visible filled_amount_e4 MUST stay 99_000_000 (never drop to 0!)
    o2 = apply_trade(o1, BrokerTradeObs(trade_id="t0", order_sys_id="brk-1", price_e4=0, volume=1000, amount_e4=0))
    assert o2.unpriced_qty == 1000
    assert o2.filled_amount_e4 == 99_000_000
    assert order_eff_amount_e4(o2) == 99_000_000


async def test_calendar_unknown_alerts_once_per_day_and_silent_when_guard_off() -> None:
    """Finding #4: CALENDAR_UNKNOWN alerts at most once per day, and tick() is silent when Rule 0 is off."""
    tue = datetime.datetime(2026, 12, 22, 10, 0, tzinfo=datetime.timezone(datetime.timedelta(hours=8)))
    clock = FakeClock(now_us=int(tue.timestamp() * 1_000_000))
    alerts = AlertSink(clock=clock)
    spawned: list[str] = []

    async def _empty_rpc(
        _aid: str, _m: str, _p: dict[str, Any], *, timeout_s: float | None = None
    ) -> dict[str, Any]:
        return {"dates": []}

    # 1. With should_enforce=False (session_guard='off', no shared accounts): tick() does NOT spawn or alert
    cal_off = TradingCalendar(
        CalendarConfig(),
        clock=clock,
        alerts=alerts,
        rpc_caller=_empty_rpc,
        source_selector=lambda: "htsc-01",
        spawn=lambda _coro, name: spawned.append(name),
        should_enforce=lambda: False,
    )
    for _ in range(10):
        cal_off.tick()
        clock.advance(60.0)
    assert spawned == []
    assert [a for a in alerts.recent(50) if a.code == "CALENDAR_UNKNOWN"] == []

    # 2. Repeated refresh() calls over 10 minutes on an unknown weekday emit CALENDAR_UNKNOWN ONCE only!
    for _ in range(10):
        assert await cal_off.refresh("20261222") is None
        clock.advance(60.0)
    cal_alerts = [a for a in alerts.recent(50) if a.code == "CALENDAR_UNKNOWN"]
    assert len(cal_alerts) == 1


# ---- 7. Official calendar synced from the exchange, cached in ``meta`` ----

_HOLIDAYS = {"01-01", "02-16", "02-17", "02-18", "02-19", "02-20", "05-01"} | {f"10-0{d}" for d in range(1, 8)}


def _official_month(month: str, *, closed: Iterable[str] = ()) -> dict[str, Any]:
    first = datetime.date.fromisoformat(f"{month}-01")
    days = [first + datetime.timedelta(days=i) for i in range(31)]
    shut = _HOLIDAYS | set(closed)
    return {
        "data": [
            {"jyrq": d.isoformat(), "jybz": "0" if d.weekday() >= 5 or f"{d:%m-%d}" in shut else "1"}
            for d in days
            if d.month == first.month
        ]
    }


class _Exchange:
    """The exchange's website; ``months`` overrides single answers, an exception is raised instead."""

    def __init__(self) -> None:
        self.months: dict[str, Any] = {}
        self.asked: list[str] = []

    async def __call__(self, month: str) -> Any:
        self.asked.append(month)
        answer = self.months.get(month, _official_month(month))
        if isinstance(answer, Exception):
            raise answer
        return answer


async def _run_sync(cal: ExchangeCalendar) -> None:
    cal.tick()
    if cal._task is not None:
        await cal._task


def _beijing(clock: FakeClock, text: str) -> None:
    clock.set_dt(datetime.datetime.strptime(text, "%Y-%m-%d %H:%M"))


async def test_official_calendar_is_synced_cached_and_refreshed_every_morning(tmp_path: Path) -> None:
    clock, web = FakeClock(), _Exchange()
    _beijing(clock, "2026-10-20 09:00")
    db = Database(tmp_path / "gw.db")
    try:
        migrate(db, node_id="1")
        official = ExchangeCalendar(db, clock=clock, fetch=web)
        changes: list[bool | None] = []
        official.on_change = lambda: changes.append(official.is_open("20261001"))
        assert official.is_open("20261020") is None and not official.settled()
        await _run_sync(official)
        assert web.asked == ["2026-10", *(f"2026-{m:02}" for m in range(1, 13) if m != 10)]
        assert official.settled() and changes == [False, False]
        await _run_sync(official)
        assert len(web.asked) == 12  # nothing is due

        # The broker is not asked about a covered day, not even one it would call a trading day.
        cal = TradingCalendar(CalendarConfig(), clock=clock, exchange=official)
        cal._confirmed_trading_days.add("20261001")
        assert [cal.is_trading_day(d) for d in ("20261001", "20261010", "20261020")] == [False, False, True]

        # A short-notice closure arrives with the refresh at 06:00, which reads just the current month.
        revision = cal.revision
        web.asked.clear()
        web.months["2026-10"] = _official_month("2026-10", closed=["10-22"])
        _beijing(clock, "2026-10-21 05:59")
        await _run_sync(official)
        assert web.asked == [] and official.is_open("20261022") is True and cal.revision == revision
        _beijing(clock, "2026-10-21 06:00")
        await _run_sync(official)
        assert web.asked == ["2026-10"] and official.is_open("20261022") is False
        assert cal.revision != revision

        # From November on the next year is looked for daily until it is announced.
        web.months["2027-01"] = {"data": []}
        for day, known in (("2026-11-02", None), ("2026-11-03", False)):
            web.asked.clear()
            _beijing(clock, f"{day} 08:00")
            await _run_sync(official)
            assert web.asked[:2] == ["2026-11", "2027-01"] and official.is_open("20270101") is known
            web.months["2027-01"] = _official_month("2027-01")

        # A restart without network has everything.
        offline = ExchangeCalendar(db, clock=clock, fetch=None)
        assert offline.settled()
        assert [offline.is_open(d) for d in ("20261022", "20270101", "20270104", "20280103")] == [
            False, False, True, None,
        ]  # fmt: skip
    finally:
        db.close()


async def test_implausible_official_data_is_refused_and_the_cache_kept(tmp_path: Path) -> None:
    def every_weekday_open(month: str) -> dict[str, Any]:
        rows = _official_month(month)["data"]
        return {"data": [r | {"jybz": str(int(datetime.date.fromisoformat(r["jyrq"]).weekday() < 5))} for r in rows]}

    good = _official_month("2026-10")["data"]
    for bad in (
        "<html>",
        {"data": None},
        every_weekday_open("2026-10"),
        {"data": [r | {"jybz": "0"} for r in good]},
        {"data": [r | {"jybz": "1"} for r in good]},
        {"data": good[:-3]},
        {"data": [*good, good[0]]},
        {"data": _official_month("2026-12")["data"]},
        {"data": [good[0] | {"jybz": 1}, *good[1:]]},
    ):
        with pytest.raises(ValueError):
            parse_month(bad, "2026-10")
    assert parse_month({"data": [r for r in good if r["jyrq"] != "2026-10-04"]}, "2026-10")  # just a Sunday

    clock, web = FakeClock(), _Exchange()
    _beijing(clock, "2026-10-20 09:00")
    db = Database(tmp_path / "gw.db")
    try:
        migrate(db, node_id="1")
        # Each of these months looks fine alone, but a year without the Spring Festival is not the real calendar.
        web.months["2026-02"] = every_weekday_open("2026-02")
        official = ExchangeCalendar(db, clock=clock, fetch=web)
        await _run_sync(official)
        assert official.is_open("20261020") is True and official.is_open("20260217") is None

        web.months = {"2026-10": {"data": []}}
        clock.advance(3600)
        await _run_sync(official)
        assert official.is_open("20261020") is True
        web.months.clear()
        clock.advance(3600)
        await _run_sync(official)
        assert official.is_open("20260217") is False
    finally:
        db.close()


async def test_unreachable_exchange_falls_back_to_the_broker_and_unknown_still_blocks_orders(tmp_path: Path) -> None:
    clock, web = FakeClock(), _Exchange()
    _beijing(clock, "2026-10-20 10:00")
    web.months["2026-10"] = HttpJsonError("offline")
    answers: list[list[str]] = [[], ["20261019", "20261020"]]
    spawned: list[Any] = []

    async def broker(_a: str, _m: str, _p: dict[str, Any], *, timeout_s: float | None = None) -> dict[str, Any]:
        return {"dates": answers.pop(0)}

    db = Database(tmp_path / "gw.db")
    try:
        migrate(db, node_id="1")
        official = ExchangeCalendar(db, clock=clock, fetch=web)
        cal = TradingCalendar(
            CalendarConfig(), clock=clock, rpc_caller=broker, source_selector=lambda: "a",
            spawn=lambda coro, _name: spawned.append(coro), exchange=official,
        )  # fmt: skip
        official.tick()
        cal.tick()
        assert spawned == []  # the first sync is still running
        await _run_sync(official)
        cal.tick()
        await spawned.pop()
        assert cal.is_trading_day() is None and cal.can_place_order()[0] is False
        clock.advance(61)
        cal.tick()
        await spawned.pop()
        assert cal.is_trading_day() is True and cal.can_place_order()[0] is True

        # A hanging first request holds nothing up for more than 30 seconds.
        async def hang(_month: str) -> Any:
            await asyncio.Event().wait()

        slow = ExchangeCalendar(db, clock=clock, fetch=hang)
        slow.tick()
        clock.advance(29)
        assert not slow.settled()
        clock.advance(1)
        assert slow.settled()
        await slow.shutdown()
    finally:
        db.close()


async def test_official_calendar_that_cannot_be_stored_never_enters_safe_mode(tmp_path: Path) -> None:
    clock, web = FakeClock(), _Exchange()
    _beijing(clock, "2026-10-20 10:00")
    safe_mode: list[str] = []
    db = Database(tmp_path / "gw.db", on_safe_mode=safe_mode.append)
    try:
        migrate(db, node_id="1")
        db.conn.execute("CREATE TRIGGER full BEFORE INSERT ON meta BEGIN SELECT RAISE(ABORT, 'disk full'); END")
        official = ExchangeCalendar(db, clock=clock, fetch=web)
        await _run_sync(official)
        assert official.is_open("20261020") is True
        assert safe_mode == [] and not db.safe_mode and not db.in_tx
        stored = "SELECT COUNT(*) FROM meta WHERE key = 'trading_calendar'"
        assert db.conn.execute(stored).fetchone()[0] == 0
        db.conn.execute("DROP TRIGGER full")
        clock.advance(61)
        official.tick()
        assert db.conn.execute(stored).fetchone()[0] == 1
    finally:
        db.close()


def _hkex_file(year: int) -> str:
    """As published: weekdays only, lone carriage returns, notes on top, and Hong Kong's own holidays."""
    lines = [
        f"Trading Calendar of Stock Connect (Jan {year} - Dec {year})",
        "^: Non-trading day in respective markets, see the calendar of SSE & SZSE",
        "Date,Day of Week,Hong Kong,Shanghai & Shenzhen,Northbound Trading,Southbound Trading",
    ]
    for day in (datetime.date(year, 1, 1) + datetime.timedelta(days=i) for i in range(365)):
        if day.weekday() < 5:
            shut = f"{day:%m-%d}" in _HOLIDAYS
            mainland = ("Non-trading Day^" if day.month == 2 else "Holiday") if shut else ""
            hong_kong = "Holiday" if f"{day:%m-%d}" == "12-25" else ""
            lines.append(f"{day},{day:%a},{hong_kong},{mainland},{'Closed' if shut or hong_kong else ''},")
    return "\r".join(lines) + "\r"


async def test_hkex_file_is_read_like_the_primary_source(monkeypatch: pytest.MonkeyPatch) -> None:
    asked: list[str] = []

    async def exchange(_self: Any, _method: str, path: str, *_a: Any) -> tuple[int, dict[str, str], bytes]:
        asked.append(path.rsplit("/", 1)[1])
        if "2028" in path:
            return 404, {}, b""
        if "2029" in path:
            return 503, {}, b""
        return 200, {}, b"\xef\xbb\xbf" + _hkex_file(2026).encode()

    monkeypatch.setattr(HttpsJsonClient, "_exchange", exchange)
    fetch = hkex_fetcher()
    for month in (f"2026-{m:02}" for m in range(1, 13)):
        assert parse_month(await fetch(month), month) == parse_month(_official_month(month), month), month
    assert [parse_month(await fetch(month), month) for month in ("2028-01", "2028-02")] == [None, None]
    assert asked == ["2026-Calendar_csv_e.csv", "2028-Calendar_csv_e.csv"]  # one download per year
    with pytest.raises(HttpJsonError):
        await fetch("2029-01")

    for bad in ("", "<html></html>", _hkex_file(2026).replace("Shanghai", "SH"), _hkex_file(2026)[:-3]):
        with pytest.raises(ValueError):
            parse_hkex_year(bad)


async def test_backup_source_only_fills_what_the_primary_left_missing(tmp_path: Path) -> None:
    clock, web, backup = FakeClock(), _Exchange(), _Exchange()
    _beijing(clock, "2026-10-20 09:00")
    db = Database(tmp_path / "gw.db")
    try:
        migrate(db, node_id="1")
        official = ExchangeCalendar(db, clock=clock, fetch=web, backup_fetch=backup)
        # The current month comes from the primary source, with a closure the backup knows nothing about.
        web.months = {"2026-10": _official_month("2026-10", closed=["10-22"]), "2026-01": HttpJsonError("offline")}
        await _run_sync(official)
        assert backup.asked == [f"2026-{m:02}" for m in range(1, 13) if m != 10]
        assert official.is_open("20260217") is False and official.is_open("20261022") is False

        # Nothing is missing now: a failing refresh keeps the closure and does not even ask the backup.
        backup.asked.clear()
        web.asked.clear()
        web.months["2026-10"] = HttpJsonError("offline")
        await _run_sync(official)
        assert web.asked == []  # the primary source is only tried again after an hour
        clock.advance(3600)
        await _run_sync(official)
        assert web.asked == ["2026-10"] and backup.asked == [] and official.is_open("20261022") is False

        # A next year that is just not announced is no failure.
        clock.advance(3600)
        _beijing(clock, "2026-11-02 08:00")
        web.months = {"2027-01": {"data": []}}
        await _run_sync(official)
        assert backup.asked == [] and official.is_open("20270104") is None
    finally:
        db.close()


async def test_backup_source_covers_an_unreachable_or_empty_primary(tmp_path: Path) -> None:
    for i, answer in enumerate((HttpJsonError("offline"), {"data": []})):
        clock, web, backup = FakeClock(), _Exchange(), _Exchange()
        _beijing(clock, "2026-12-01 09:00")
        web.months["2026-12"] = answer
        backup.months["2027-01"] = {"data": []}
        db = Database(tmp_path / f"{i}.db")
        try:
            migrate(db, node_id="1")
            official = ExchangeCalendar(db, clock=clock, fetch=web, backup_fetch=backup)
            await _run_sync(official)
            assert web.asked == ["2026-12"] and official.settled()
            assert [official.is_open(d) for d in ("20261001", "20261201", "20270104")] == [False, True, None]
            clock.advance(3600)
            web.months.clear()
            await _run_sync(official)
            assert official.is_open("20270104") is True
        finally:
            db.close()
