"""Batch B2 component tests: Rule 0 session guard (never blocks cancels), Rule 6a control_groups
cross-account self-trade (reject_any vs reject_crossable), Rule 7 conservative daily-buy under
missing-price window, hot strategy_limits updates preserving usage & breaker counters, persistent
strategy_breaker out-of-order reject + restart + 10th reject auto-pause + PAUSE cancel_job in same UoW,
and persistent account_daily_actions (including KILL/DISCONNECT cancels).
"""

from __future__ import annotations

import datetime
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_AGENT_OFFLINE,
    E_BUSY,
    E_MARKET_CLOSED,
    E_NOT_DELIVERED,
    E_RISK_BLACKLIST,
    E_RISK_DAILY_ACTIONS,
    E_RISK_DAILY_BUY,
    E_RISK_OPEN_ORDERS,
    E_RISK_PAUSED,
    E_RISK_SELF_TRADE,
    STATUS_CANCELED,
    STATUS_JUNK,
    STATUS_REPORTED,
    STATUS_SUCCEEDED,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.cancel_jobs import list_live_cancel_jobs
from qmt_gateway.core.strategy_registry import StrategyRevConfig
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerOrderErrorDTO
from qmt_gateway.storage.db import UnitOfWork

AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"


class _FakeRpc:
    def __init__(self) -> None:
        self._next_id = 1
        self.sent: list[tuple[str, dict[str, Any]]] = []

    def has_capacity(self) -> bool:
        return True

    def reserve_req_id(self) -> int:
        rid = self._next_id
        self._next_id += 1
        return rid

    def send_request(
        self,
        method: str,
        params: dict[str, Any],
        *,
        timeout_s: float,
        req_id: int | None = None,
        deliver_late: bool = False,
    ) -> tuple[int, Any]:
        import asyncio

        rid = req_id if req_id is not None else self.reserve_req_id()
        self.sent.append((method, params))
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        return rid, fut


class _FakeSession:
    closed: bool = False


class _FakeLink:
    def __init__(self, agent_id: str = "htsc-01") -> None:
        self.agent_id = agent_id
        self.instance_id = "inst-1"
        self.instance_gen = 1
        self.link_epoch = 1
        self.session = _FakeSession()
        self.rpc = _FakeRpc()

    def p_acc(self, acct: Any) -> dict[str, Any]:
        return {"broker_account_id": acct.broker_account_id, "account_type": acct.account_type.value}


def _cmd(
    sid: str,
    cid: str,
    acc: str,
    sym: str,
    biz: OrderBiz,
    pt: PriceType,
    px: int,
    qty: int,
) -> PlaceOrderCmd:
    return PlaceOrderCmd(
        strategy_id=sid,
        client_order_id=cid,
        account_id=acc,
        biz=biz,
        symbol=sym,
        qty=qty,
        price_type=pt,
        price_e4=px,
    )


def _attach_fake_ready_agent(app: GatewayApp) -> _FakeLink:
    link = _FakeLink("htsc-01")
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    for acct in app.router.all_accounts():
        app.agents.set_account_state(acct.account_id, AccountReadiness.READY, reason="test")
    return link


def _base_yaml(db_path: Path, *, risk_extra: str = "", calendar_extra: str = "") -> str:
    return (
        'node_id: "1"\n'
        f'database:\n  path: "{db_path.as_posix()}"\n'
        'agent_listen:\n  endpoints: ["tcp://127.0.0.1:0"]\n'
        f'agents:\n  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_1: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_2: {agent_id: htsc-01, broker_account_id: "8880002", account_type: STOCK}\n'
        '  acc_3: {agent_id: htsc-01, broker_account_id: "8880003", account_type: STOCK}\n'
        f"{risk_extra}"
        f"{calendar_extra}"
    )


def _ctx(sid: str, *accounts: str) -> CallerContext:
    return CallerContext(
        caller_id=f"strategy:{sid}",
        caller_kind="strategy",
        allowed_accounts=frozenset(accounts),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
    )


def _clock_at(hour: int, minute: int = 0) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, 22, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


# ---- 1. Rule 0 session guard (E_MARKET_CLOSED 4017) & cancels never blocked ----


async def test_b2_rule0_session_guard_blocks_place_never_blocks_cancel(tmp_path: Path) -> None:
    # Tuesday 10:00 -> advance to 12:00 (lunch break -> outside order_windows)
    clock = _clock_at(10, 0)
    cfg = load_config_text(
        _base_yaml(
            tmp_path / "r0.db",
            risk_extra='risk:\n  session_guard: "enforce"\n',
            calendar_extra='calendar:\n  open_days: ["20261222"]\n',
        )
    )
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_fake_ready_agent(app)
        ctx = _ctx("s1", "acc_1")
        # Inside [09:15, 11:30) -> place succeeds
        res = app.oms.place_order(
            ctx,
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="c-open",
                account_id="acc_1",
                symbol="600000.SH",
                biz=OrderBiz.BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert res.order.state is OrderState.SUBMITTING

        # Advance 2 hours to 12:00 (lunch break) -> place fails with E_MARKET_CLOSED (transient, not persisted!)
        clock.advance(7200)
        with pytest.raises(GatewayError) as ei:
            app.oms.place_order(
                ctx,
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id="c-lunch",
                    account_id="acc_1",
                    symbol="600000.SH",
                    biz=OrderBiz.BUY,
                    price_type=PriceType.LIMIT,
                    price_e4=100_000,
                    qty=100,
                ),
            )
        assert ei.value.code == E_MARKET_CLOSED
        assert app.repo.find_uid_by_cid("s1", "c-lunch") is None  # NOT persisted!
        assert app.risk.breaker_counts.get("s1", 0) == 0  # Transient error NEVER increments breaker!

        # Cancel is NEVER blocked by Rule 0!
        cres = app.oms.cancel_order(ctx, "acc_1", order_uid=res.order.order_uid)
        assert cres.cancel_uid > 0
    finally:
        app.db.close()


# ---- 2. Rule 6a control_groups cross-account self-trade (reject_any vs reject_crossable) ----


async def test_b2_rule6a_control_groups_self_trade_reject_any_and_crossable(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)

    # 2a. reject_any with explicit control_groups: [acc_1, acc_2] together; acc_3 isolated!
    cfg_any = load_config_text(
        _base_yaml(
            tmp_path / "st_any.db",
            risk_extra=(
                "risk:\n"
                "  self_trade:\n"
                '    mode: "reject_any"\n'
                '    control_groups: [["acc_1", "acc_2"]]\n'
            ),
        )
    )
    app = GatewayApp(cfg_any, clock=clock)
    try:
        _attach_fake_ready_agent(app)
        # Open BUY on acc_1 @ ¥10.00
        r1 = app.oms.place_order(
            _ctx("s1", "acc_1"),
            _cmd("s1", "buy-1", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100),
        )
        assert r1.order.state is OrderState.SUBMITTING

        # Opposite SELL on acc_2 (same group) even at ¥20.00 -> REJECTED E_RISK_SELF_TRADE!
        r2 = app.oms.place_order(
            _ctx("s2", "acc_2"),
            _cmd("s2", "sell-2", "acc_2", "600000.SH", OrderBiz.SELL, PriceType.LIMIT, 200_000, 100),
        )
        assert r2.order.state is OrderState.REJECTED and r2.order.reject_code == E_RISK_SELF_TRADE

        # Opposite SELL on acc_3 (NOT in [acc_1, acc_2] group) -> ALLOWED!
        r3 = app.oms.place_order(
            _ctx("s3", "acc_3"),
            _cmd("s3", "sell-3", "acc_3", "600000.SH", OrderBiz.SELL, PriceType.LIMIT, 200_000, 100),
        )
        assert r3.order.state is OrderState.SUBMITTING
    finally:
        app.db.close()

    # 2b. reject_crossable (empty control_groups = all accounts in one group)
    cfg_cross = load_config_text(
        _base_yaml(
            tmp_path / "st_cross.db",
            risk_extra='risk:\n  self_trade:\n    mode: "reject_crossable"\n    control_groups: []\n',
        )
    )
    app2 = GatewayApp(cfg_cross, clock=clock)
    try:
        _attach_fake_ready_agent(app2)
        # Open BUY on acc_1 @ ¥10.00
        app2.oms.place_order(
            _ctx("s1", "acc_1"),
            _cmd("s1", "b1", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100),
        )
        # SELL on acc_2 @ ¥10.50 (non-crossing: buy 10.00 < sell 10.50) -> ALLOWED!
        ok_sell = app2.oms.place_order(
            _ctx("s2", "acc_2"),
            _cmd("s2", "s-ok", "acc_2", "600000.SH", OrderBiz.SELL, PriceType.LIMIT, 105_000, 100),
        )
        assert ok_sell.order.state is OrderState.SUBMITTING
        # SELL on acc_2 @ ¥10.00 (crossing: buy 10.00 >= sell 10.00) -> REJECTED E_RISK_SELF_TRADE!
        bad_sell = app2.oms.place_order(
            _ctx("s2", "acc_2"),
            _cmd("s2", "s-bad", "acc_2", "600000.SH", OrderBiz.SELL, PriceType.LIMIT, 100_000, 100),
        )
        assert bad_sell.order.state is OrderState.REJECTED and bad_sell.order.reject_code == E_RISK_SELF_TRADE
    finally:
        app2.db.close()


# ---- 3. Rule 7 conservative daily-buy under missing-price window (2nd owner cannot reuse quota!) ----


async def test_b2_rule7_conservative_daily_buy_blocks_second_owner_during_missing_price(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(
        _base_yaml(
            tmp_path / "r7.db",
            risk_extra='risk:\n  accounts:\n    acc_1:\n      max_daily_buy_notional_yuan: "10000"\n',
        )
    )
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_fake_ready_agent(app)
        acct = app.router.get("acc_1")
        # Owner 1 places BUY 1000 @ ¥10.00 = ¥10,000 (full daily budget)
        r1 = app.oms.place_order(
            _ctx("owner1", "acc_1"),
            _cmd("owner1", "o1-buy", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 1000),
        )
        assert r1.order.state is OrderState.SUBMITTING

        # order_update overtakes trade: FILLED with traded_volume=1000, traded_amount=0!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="brk-1",
                    exchange="SH",
                    symbol="600000.SH",
                    status=STATUS_SUCCEEDED,
                    volume=1000,
                    traded_volume=1000,
                    traded_amount=0.0,
                    remark=r1.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 1, 0),
                "CALLBACK",
            )
        assert app.oms.orders[r1.order.order_uid].state is OrderState.FILLED

        # Owner 2 MUST NOT be able to reuse Owner 1's quota during missing-price window!
        r2 = app.oms.place_order(
            _ctx("owner2", "acc_1"),
            _cmd("owner2", "o2-buy", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100),
        )
        assert r2.order.state is OrderState.REJECTED and r2.order.reject_code == E_RISK_DAILY_BUY
    finally:
        app.db.close()


# ---- 4. Hot strategy_limits update preserving usage & breaker counters ----


async def test_b2_hot_strategy_limits_preserve_usage_and_trip_breaker_when_lowered(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(
        _base_yaml(
            tmp_path / "hotlim.db",
            risk_extra='risk:\n  global:\n    blacklist: ["600999.SH"]\n',
        )
    )
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_fake_ready_agent(app)
        app.strategy_registry.create_strategy(
            "s1",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_1", "acc_2"), can_trade=True),
            request_id="c-s1",
            actor="op",
            publish=True,
        )
        ctx = _ctx("s1", "acc_1", "acc_2")

        # Place BUY 300 @ ¥10 on acc_1 + BUY 200 @ ¥10 on acc_2 -> cross-account daily buy = ¥5,000, open=2
        r1 = app.oms.place_order(
            ctx, _cmd("s1", "b1", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 300)
        )
        r2 = app.oms.place_order(
            ctx, _cmd("s1", "b2", "acc_2", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 200)
        )
        assert r1.order.state is OrderState.SUBMITTING and r2.order.state is OrderState.SUBMITTING

        # Accumulate 3 consecutive rejects (blacklist)
        for i in range(3):
            rj = app.oms.place_order(
                ctx, _cmd("s1", f"bl-{i}", "acc_1", "600999.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
            )
            assert rj.order.reject_code == E_RISK_BLACKLIST
        assert app.risk.breaker_counts["s1"] == 3

        # Hot-lower max_daily_buy to ¥4,000 (below current ¥5,000!) & max_open_orders to 1 (below 2)
        app.strategy_registry.update_limits(
            "s1",
            max_daily_buy_notional_e4=40_000_000,  # ¥4,000
            max_open_orders=1,
            max_consecutive_rejects=10,
            expected_limits_version=1,
            actor="op",
        )
        # Usage & breaker counters NOT reset; existing orders NOT cancelled!
        assert app.risk.get_strategy_contrib("s1").day_buy_open_e4 == 50_000_000
        assert app.risk.breaker_counts["s1"] == 3
        # New BUY deterministically blocked by strategy daily buy limit!
        r_blk = app.oms.place_order(
            ctx, _cmd("s1", "b3", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
        )
        assert r_blk.order.state is OrderState.REJECTED and r_blk.order.reject_code == E_RISK_DAILY_BUY
        # New SELL (exempt from daily buy) deterministically blocked by strategy max_open_orders=1!
        r_open = app.oms.place_order(
            ctx, _cmd("s1", "sell-1", "acc_1", "600001.SH", OrderBiz.SELL, PriceType.LIMIT, 100_000, 100)
        )
        assert r_open.order.state is OrderState.REJECTED and r_open.order.reject_code == E_RISK_OPEN_ORDERS
        assert app.risk.breaker_counts["s1"] == 5

        # Hot-lowering max_consecutive_rejects to 5 (<= current 5) trips breaker + PAUSE job in SAME UoW!
        app.strategy_registry.update_limits(
            "s1",
            max_daily_buy_notional_e4=40_000_000,
            max_open_orders=1,
            max_consecutive_rejects=5,
            expected_limits_version=2,
            actor="op",
        )
        paused, reason = app.risk.is_paused("acc_1", "s1")
        assert paused is True and "STRATEGY_REJECT_STORM" in reason
        jobs = list_live_cancel_jobs(app.db.conn)
        assert any(j.kind == "PAUSE" and j.scope == "STRATEGY" and j.scope_id == "s1" for j in jobs)
    finally:
        app.db.close()


# ---- 5. strategy_breaker: out-of-order reject + restart persistence + 9 more rejects -> auto-pause + PAUSE job ----


async def test_b2_strategy_breaker_out_of_order_restart_persistence_and_auto_pause(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    db_path = tmp_path / "breaker.db"
    cfg = load_config_text(
        _base_yaml(
            db_path,
            risk_extra='risk:\n  global:\n    blacklist: ["600999.SH"]\n',
        )
    )

    # Boot 1: create strategy with max_consecutive_rejects=10, trigger 1 out-of-order broker reject + offline transient
    app1 = GatewayApp(cfg, clock=clock)
    try:
        _attach_fake_ready_agent(app1)
        app1.strategy_registry.create_strategy(
            "s_brk",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_1",), can_trade=True),
            request_id="c-brk",
            actor="op",
            publish=True,
        )
        app1.strategy_registry.update_limits(
            "s_brk",
            max_daily_buy_notional_e4=None,
            max_open_orders=None,
            max_consecutive_rejects=10,
            expected_limits_version=1,
            actor="op",
        )
        ctx = _ctx("s_brk", "acc_1")
        r1 = app1.oms.place_order(
            ctx, _cmd("s_brk", "o-1", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
        )
        # Broker rejects order 1 out-of-order via STATUS_JUNK
        acct = app1.router.get("acc_1")
        with UnitOfWork(app1.db) as uow:
            app1.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="brk-rej-1",
                    exchange="SH",
                    symbol="600000.SH",
                    status=STATUS_JUNK,
                    volume=100,
                    traded_volume=0,
                    remark=r1.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 1, 0),
                "CALLBACK",
            )
        assert app1.risk.breaker_counts["s_brk"] == 1
        assert app1.oms.orders[r1.order.order_uid].breaker_mark == 1

        # Duplicate order_error on same already-rejected order MUST NOT double-increment!
        with UnitOfWork(app1.db) as uow:
            app1.oms.ingest_order_error(
                uow, acct, BrokerOrderErrorDTO(remark=r1.order.broker_tag, err_msg="dup err", raw={})
            )
        assert app1.risk.breaker_counts["s_brk"] == 1

        # Transient offline error MUST NOT increment breaker!
        app1.agents._links.clear()
        with pytest.raises(GatewayError) as e_off:
            app1.oms.place_order(
                ctx, _cmd("s_brk", "o-off", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
            )
        assert e_off.value.code == E_AGENT_OFFLINE
        assert app1.risk.breaker_counts["s_brk"] == 1
    finally:
        app1.db.close()

    # Boot 2 (restart): breaker_counts["s_brk"] == 1 persisted -> 9 more rejects trigger auto-pause + PAUSE job!
    app2 = GatewayApp(cfg, clock=clock)
    try:
        _attach_fake_ready_agent(app2)
        assert app2.risk.breaker_counts["s_brk"] == 1
        ctx = _ctx("s_brk", "acc_1")
        for i in range(9):
            rj = app2.oms.place_order(
                ctx, _cmd("s_brk", f"rej-{i}", "acc_1", "600999.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
            )
            assert rj.order.reject_code == E_RISK_BLACKLIST

        assert app2.risk.breaker_counts["s_brk"] == 10
        paused, reason = app2.risk.is_paused("acc_1", "s_brk")
        assert paused is True and "STRATEGY_REJECT_STORM" in reason
        jobs = list_live_cancel_jobs(app2.db.conn)
        assert (
            len(jobs) == 1
            and jobs[0].kind == "PAUSE"
            and jobs[0].scope == "STRATEGY"
            and jobs[0].scope_id == "s_brk"
        )
        assert any(a.code == "STRATEGY_REJECT_STORM" and a.level == "CRITICAL" for a in app2.alerts.recent(20))

        # Subsequent place blocked by E_RISK_PAUSED
        with pytest.raises(GatewayError) as e_p:
            app2.oms.place_order(
                ctx, _cmd("s_brk", "after-pause", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
            )
        assert e_p.value.code == E_RISK_PAUSED

        # resume(GLOBAL) does NOT reset s_brk's counter; resume(STRATEGY, s_brk) resets ONLY s_brk!
        with UnitOfWork(app2.db) as uow:
            app2.risk.set_switch(uow, scope="GLOBAL", scope_id="*", paused=False, reason="ok", actor="op")
        assert app2.risk.breaker_counts["s_brk"] == 10
        with UnitOfWork(app2.db) as uow:
            app2.risk.set_switch(uow, scope="STRATEGY", scope_id="s_brk", paused=False, reason="ok", actor="op")
        assert app2.risk.breaker_counts["s_brk"] == 0

        # Also verify broker ACCEPTED resets breaker counter cleanly
        rj2 = app2.oms.place_order(
            ctx, _cmd("s_brk", "rej-after", "acc_1", "600999.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
        )
        assert rj2.order.reject_code == E_RISK_BLACKLIST and app2.risk.breaker_counts["s_brk"] == 1
        ok_ord = app2.oms.place_order(
            ctx, _cmd("s_brk", "ok-1", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
        )
        with UnitOfWork(app2.db) as uow:
            app2.oms.ingest_order(
                uow,
                app2.router.get("acc_1"),
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="brk-ok-1",
                    exchange="SH",
                    symbol="600000.SH",
                    status=STATUS_REPORTED,
                    volume=100,
                    remark=ok_ord.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0),
                "CALLBACK",
            )
        assert app2.risk.breaker_counts["s_brk"] == 0
    finally:
        app2.db.close()


# ---- 6. Persistent daily_action_counts across restart + KILL/DISCONNECT included + cancels never blocked ----


async def test_b2_daily_action_counts_persist_across_restart_and_include_kill_disconnect(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    db_path = tmp_path / "actions.db"
    cfg = load_config_text(
        _base_yaml(
            db_path,
            risk_extra=(
                "risk:\n"
                "  accounts:\n"
                "    acc_1:\n"
                "      warn_daily_actions: 2\n"
                "      max_daily_actions: 3\n"
                "      warn_cancel_ratio_pct: 50\n"
            ),
        )
    )

    # Boot 1: 1 PLACE + 1 KILL cancel = 2 actions (persisted + warn emitted)
    app1 = GatewayApp(cfg, clock=clock)
    try:
        _attach_fake_ready_agent(app1)
        ctx = _ctx("s1", "acc_1")
        r1 = app1.oms.place_order(
            ctx, _cmd("s1", "p1", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
        )
        # Claim broker_order_id so cancel dispatches immediately as SENT
        with UnitOfWork(app1.db) as uow:
            app1.oms.ingest_order(
                uow,
                app1.router.get("acc_1"),
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="brk-p1",
                    exchange="SH",
                    symbol="600000.SH",
                    status=STATUS_REPORTED,
                    volume=100,
                    remark=r1.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 1, 0),
                "CALLBACK",
            )
        app1.oms.cancel_order(ctx, "acc_1", order_uid=r1.order.order_uid, source="KILL")
        assert app1.risk.daily_action_counts("acc_1") == (1, 1)
        assert any(a.code == "DAILY_ACTIONS_WARN" for a in app1.alerts.recent(20))
        assert any(a.code == "CANCEL_RATIO_WARN" for a in app1.alerts.recent(20))
    finally:
        app1.db.close()

    # Boot 2 (restart): counts=(1, 1) reloaded -> 1 more PLACE hits max_daily_actions=3 -> next PLACE rejected 4019,
    # while DISCONNECT cancel is STILL allowed and increments CANCEL count to 2!
    app2 = GatewayApp(cfg, clock=clock)
    try:
        _attach_fake_ready_agent(app2)
        assert app2.risk.daily_action_counts("acc_1") == (1, 1)
        ctx = _ctx("s1", "acc_1")
        r2 = app2.oms.place_order(
            ctx, _cmd("s1", "p2", "acc_1", "600001.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
        )
        assert app2.risk.daily_action_total("acc_1") == 3

        # 4th action (PLACE) blocked with E_RISK_DAILY_ACTIONS (4019)
        with pytest.raises(GatewayError) as ei:
            app2.oms.place_order(
                ctx, _cmd("s1", "p3", "acc_1", "600002.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
            )
        assert ei.value.code == E_RISK_DAILY_ACTIONS

        # Claim brk-p2 and send DISCONNECT cancel -> NOT blocked by max_daily_actions and counted!
        with UnitOfWork(app2.db) as uow:
            app2.oms.ingest_order(
                uow,
                app2.router.get("acc_1"),
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="brk-p2",
                    exchange="SH",
                    symbol="600001.SH",
                    status=STATUS_REPORTED,
                    volume=100,
                    remark=r2.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0),
                "CALLBACK",
            )
        app2.oms.cancel_order(ctx, "acc_1", order_uid=r2.order.order_uid, source="DISCONNECT")
        assert app2.risk.daily_action_counts("acc_1") == (2, 2)
    finally:
        app2.db.close()


# ---- 7. B2 R1 regressions (B2-02 infra rejects excluded; #3 CANCELLED with broker_order_id clears breaker) ----


async def test_b2_02_and_r1_03_infra_rejects_excluded_and_cancelled_with_sysid_clears_breaker(
    tmp_path: Path,
) -> None:
    """B2-02: E_NOT_DELIVERED, E_BUSY, E_MANUAL_RESOLVED never trip breaker;
    #3: non-REJECTED order carrying broker_order_id (e.g. first seen as CANCELLED) clears breaker."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(
        _base_yaml(
            tmp_path / "b2_02.db",
            risk_extra='risk:\n  global:\n    blacklist: ["600999.SH"]\n',
        )
    )
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_fake_ready_agent(app)
        app.strategy_registry.create_strategy(
            "s_inf",
            StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_1",), can_trade=True),
            request_id="c-inf",
            actor="op",
            publish=True,
        )
        app.strategy_registry.update_limits(
            "s_inf",
            max_daily_buy_notional_e4=None,
            max_open_orders=None,
            max_consecutive_rejects=3,
            expected_limits_version=1,
            actor="op",
        )
        ctx = _ctx("s_inf", "acc_1")

        # 3x E_NOT_DELIVERED + 3x E_BUSY via RPC error -> MUST NOT count or pause!
        for i, code in enumerate(
            (E_NOT_DELIVERED, E_NOT_DELIVERED, E_NOT_DELIVERED, E_BUSY, E_BUSY, E_BUSY)
        ):
            r = app.oms.place_order(
                ctx, _cmd("s_inf", f"inf-{i}", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
            )
            app.oms._apply_place_rpc_result(r.order.order_uid, ok=False, err_code=code, err_msg="infra")
            assert app.oms.orders[r.order.order_uid].reject_code == code

        # 1x operator E_MANUAL_RESOLVED -> MUST NOT count!
        r_man = app.oms.place_order(
            ctx, _cmd("s_inf", "man-1", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
        )
        app.oms.resolve_order_reject(ctx, r_man.order.order_uid, "operator resolved")

        assert app.risk.breaker_counts.get("s_inf", 0) == 0
        assert app.risk.is_paused("acc_1", "s_inf")[0] is False
        assert list_live_cancel_jobs(app.db.conn) == []

        # Finding #3: accumulate 2 business rejects, then an order is first seen as CANCELLED with broker_order_id
        for i in range(2):
            rj = app.oms.place_order(
                ctx, _cmd("s_inf", f"bl-{i}", "acc_1", "600999.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
            )
            assert rj.order.reject_code == E_RISK_BLACKLIST
        assert app.risk.breaker_counts["s_inf"] == 2

        r_can = app.oms.place_order(
            ctx, _cmd("s_inf", "can-1", "acc_1", "600000.SH", OrderBiz.BUY, PriceType.LIMIT, 100_000, 100)
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                app.router.get("acc_1"),
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="brk-can-1",
                    exchange="SH",
                    symbol="600000.SH",
                    status=STATUS_CANCELED,
                    volume=100,
                    traded_volume=0,
                    remark=r_can.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 5, 0),
                "CALLBACK",
            )
        assert app.oms.orders[r_can.order.order_uid].state is OrderState.CANCELLED
        assert app.risk.breaker_counts["s_inf"] == 0
    finally:
        app.db.close()
