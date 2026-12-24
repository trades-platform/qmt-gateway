"""Batch E3 tests: SA-4 single-flight credit fact projector (credit_facts.py), pre-existing WAIT
33/34 backfill, C3 zero-fill broker-terminal auto-FINAL (excl. 32; STOCK & exclusive CREDIT
byte-identical), cross-day/ambiguous CONTRACT_DISPUTED & REPAY_CONFLICT handling, audited
POST .../credit/facts & POST .../credit/settle-order Web APIs, and unsettled_orders summary.
"""

from __future__ import annotations

import datetime
from pathlib import Path
from typing import Any

import httpx
import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import STATUS_CANCELED, STATUS_JUNK, STATUS_PART_SUCC, STATUS_SUCCEEDED
from qmt_gateway.core.allocation import UNASSIGNED_OWNER
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.credit_allocation import list_credit_blocks, list_credit_contracts
from qmt_gateway.core.credit_snapshot import CREDIT_ENABLE_ACK_BROKER
from qmt_gateway.core.strategy_registry import AllocConfig, FeeSchedule, StrategyRevConfig
from qmt_gateway.core.takeover import TakeoverConfirmRequest
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey, StockAsset
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerTradeDTO
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.web.app import create_app

AGENT_TOKEN = "credit_e3_agent_token_0123456789_abcdef_012345"
WEB_TOKEN = "credit_e3_web_token_0123456789_abcdef_01234567"


class _DummyFuture:
    def add_done_callback(self, _cb: Any) -> None:
        return None


class _FakeSession:
    closed: bool = False

    def send(self, *_args: Any, **_kwargs: Any) -> bool:
        return True

    def close(self, *_args: Any, **_kwargs: Any) -> None:
        self.closed = True


class _ScriptedRpc:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self._next_id = 1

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
        _ = (method, params, timeout_s, deliver_late)
        rid = req_id if req_id is not None else self.reserve_req_id()
        return rid, _DummyFuture()

    async def call(self, method: str, params: dict[str, Any], *, timeout_s: float = 5.0) -> dict[str, Any]:
        _ = timeout_s
        res: dict[str, Any] = self._handler(method, params)
        return res

    def fail_all(self, *_args: Any, **_kwargs: Any) -> None:
        return None


class _FakeLink:
    def __init__(self, rpc: _ScriptedRpc, *, agent_id: str = "htsc-01", link_epoch: int = 1) -> None:
        self.agent_id = agent_id
        self.instance_id = "inst-e3"
        self.instance_gen = 1
        self.link_epoch = link_epoch
        self.codec = "json"
        self.session = _FakeSession()
        self.rpc = rpc

    def p_acc(self, acct: Any) -> dict[str, Any]:
        return {"broker_account_id": acct.broker_account_id, "account_type": acct.account_type.value}


def _clock_at(day: int = 21, hour: int = 10, minute: int = 0) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "Origin": "http://test",
        "Content-Type": "application/json",
    }


def _caller(sid: str = "s1") -> CallerContext:
    return CallerContext(
        caller_id=sid,
        caller_kind="strategy",
        allowed_accounts=frozenset({"acc_credit", "acc_credit_excl", "acc_stock"}),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
    )


def _broker_caps() -> dict[str, Any]:
    def _e(val: Any) -> dict[str, Any]:
        return {"value": val, "evidence_key": "BROKER:2026-12-21:op", "evidence_class": "BROKER", "valid_until": None}

    return {
        "cash_formula": _e("available"),
        "cash_flow_atomic": _e(False),
        "asset_trade_atomic": _e(False),
        "maint_scale_verified": _e(1.0),
        "maint_zero_debt_sentinel_bp": _e(999_999),
        "margin_ratio_source": _e("broker"),
        "debt_includes_interest": _e(True),
        "auto_repay_34": _e("NEVER"),
        "contract_link_key": _e("single_flight"),
        "repay_cash_encoding": _e("amount_float_1102"),
        "fee_mode": _e("CASH"),
        "repay_sell_order": _e("fifo"),
        "flow_mode": _e("snapshot_diff"),
        "flow_retention_days": _e(30),
        "external_identify": _e(True),
        "exclusive_broker_entry": _e(True),
        "recovery_retention_days": _e(30),
    }


def _make_e3_env(tmp_path: Path, state: dict[str, Any]) -> tuple[GatewayApp, FakeClock, GatewayService]:
    clock = _clock_at(21, 10, 0)
    db_path = tmp_path / "gw_e3.db"
    cfg = load_config_text(
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        f'  backup_dir: "{(tmp_path / "backups").as_posix()}"\n'
        "logging:\n"
        f'  strategy_log_root: "{(tmp_path / "slogs").as_posix()}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_credit: {agent_id: htsc-01, broker_account_id: "9990001", account_type: CREDIT}\n'
        '  acc_credit_excl: {agent_id: htsc-01, broker_account_id: "9990002", account_type: CREDIT}\n'
        '  acc_stock: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        'calendar:\n  open_days: ["20261221", "20261222"]\n'
        "northbound:\n"
        '  gateway_id: "gw-e3"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
    )
    app = GatewayApp(cfg, clock=clock)
    app.strategy_registry.create_strategy(
        "s1",
        StrategyRevConfig(
            kind="unmanaged_sdk",
            allowed_accounts=("acc_credit", "acc_credit_excl", "acc_stock"),
            can_trade=True,
            exclusive_accounts=False,
            cancel_on_disconnect=True,
            takeover_required=True,
        ),
        request_id="cr-s1",
        actor="op",
        publish=True,
    )
    with UnitOfWork(app.db) as uow:
        uow.execute(
            "INSERT INTO alloc_fee_schedules(fee_ver, params_json, created_us) VALUES(1, ?, ?)",
            (FeeSchedule(fee_ver=1).params_json(), clock.now_us()),
        )
    app.strategy_registry.load_from_db()

    def _handler(method: str, _params: dict[str, Any]) -> dict[str, Any]:
        if method == "query_orders":
            return {"orders": list(state.get("orders", [])), "aseq_at": 1}
        if method == "query_trades":
            return {"trades": list(state.get("trades", []))}
        if method == "query_positions":
            return {"positions": list(state.get("positions", []))}
        if method == "sys.dispatch_status":
            return {"instance_id": "inst-e3", "boot_us": 0, "evicted": 0, "entries": {}}
        if method == "query_account":
            debts = list(state.get("debts", []))
            tot_debt = sum(
                float(d.get("real_compact_balance", 0.0)) + float(d.get("real_compact_interest", 0.0)) for d in debts
            )
            avail = float(state.get("available", 200_000.0))
            return {
                "account": {
                    "broker_account_id": "9990001",
                    "account_type": "CREDIT",
                    "total_asset": avail + tot_debt + 100_000.0,
                    "available": avail,
                    "frozen": 0.0,
                    "total_debt": tot_debt,
                    "fin_debt": tot_debt,
                    "slo_debt": 0.0,
                    "maintenance_ratio": 99.9999 if tot_debt == 0 else (avail + tot_debt + 100_000.0) / tot_debt,
                    "available_margin": avail,
                    "fin_quota_max": 300_000.0,
                    "fin_quota_enable": 200_000.0,
                },
                "debts": debts,
                "debts_source": "get_unclosed_compacts",
            }
        return {}

    rpc = _ScriptedRpc(_handler)
    link = _FakeLink(rpc)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    for aid in ("acc_credit", "acc_credit_excl", "acc_stock"):
        app.agents.set_account_state(aid, AccountReadiness.READY, reason="test")

    async def _cache_rpc(acct: Any, method: str, params: dict[str, Any]) -> dict[str, Any]:
        return await rpc.call(method, {**link.p_acc(acct), **params})

    app.cache.set_rpc_caller(_cache_rpc, link_epoch_lookup=lambda _aid: 1)

    # Confirm takeover for s1
    app.takeover.on_session_active("s1", "sess-e3")
    snap = app.strategy_registry.generation.strategies["s1"]
    assert app.takeover.confirm_takeover(
        TakeoverConfirmRequest(
            carrying_session_id="sess-e3",
            strategy_id="s1",
            session_id="sess-e3",
            takeover_id="tk-e3",
            basis={"effective_rev": snap.effective_rev},
            adopt_uids=[],
        )
    ).accepted
    return app, clock, GatewayService(app)


async def _enable_and_fund_credit(
    app: GatewayApp,
    clock: FakeClock,
    svc: GatewayService,
    *,
    cash_e4: int = 1_000_000_000,
    limit_e4: int = 1_000_000_000,
) -> None:
    acct = app.router.get("acc_credit")
    await app.reconciler.reconcile(acct, "reconnect")
    svc.enable_credit_allocation_web(
        "acc_credit",
        payload={
            "request_id": "e3-en-1",
            "owners": ["s1"],
            "debt_owner": "s1",
            "fee_ver": 1,
            "caps": _broker_caps(),
            "ack_text": CREDIT_ENABLE_ACK_BROKER,
        },
        actor="op",
    )
    clock.advance_ms(1000)
    await app.reconciler.reconcile(acct, "periodic")
    ps = app.cache.build_physical_snapshot("acc_credit")
    assert ps is not None
    app.allocation.transfer_cash(
        "acc_credit",
        from_owner=UNASSIGNED_OWNER,
        to_owner="s1",
        amount_e4=cash_e4,
        request_id="e3-fund-cash",
        actor="op",
        snap=ps,
        has_orphans=False,
        has_unproven_cash=False,
        now_us=clock.now_us() + 10,
    )
    svc.alloc_credit_limit_transfer_web(
        "acc_credit",
        payload={
            "request_id": "e3-fund-lim",
            "from_owner": UNASSIGNED_OWNER,
            "to_owner": "s1",
            "amount_e4": limit_e4,
        },
        actor="op",
    )


def _lock_row(app: GatewayApp) -> Any:
    return app.db.conn.execute(
        "SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id = 'acc_credit'"
    ).fetchone()


# ---- 1. 33/34 auto-FINAL & pre-existing WAIT backfill ----


@pytest.mark.asyncio
async def test_e3_collateral_33_34_auto_final_and_preexisting_wait_backfill(tmp_path: Path) -> None:
    state: dict[str, Any] = {"orders": [], "trades": [], "positions": [], "debts": []}
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        await _enable_and_fund_credit(app, clock, svc)
        acct = app.router.get("acc_credit")

        # Place COLLATERAL_BUY(33) and fill it through real OMS -> stays WAIT until projector runs
        r33 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-33-1",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-e3",
            ),
        )
        uid33 = r33.order.order_uid
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-33-1",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=100,
                    traded_amount=1000.0,
                    broker_op_type=33,
                    remark=r33.order.broker_tag,
                ),
                ObsKey(1, 2, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-33-1",
                    order_sys_id="SYS-33-1",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=100,
                    amount=1000.0,
                    op_type=33,
                    remark=r33.order.broker_tag,
                ),
                source="CALLBACK",
            )
        # Pre-projection: order is filled & still WAIT (same state as pre-existing E1/E2 WAIT orders!)
        assert app.oms.orders[uid33].credit_phase == "WAIT"
        web_before = svc.get_account_allocations_web("acc_credit")
        assert any(o["order_uid"] == uid33 for o in web_before["credit"]["unsettled_orders"])

        # Reconcile triggers SA-4 projector -> automatically finalizes 33 -> SETTLED!
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        assert app.oms.orders[uid33].credit_phase == "SETTLED"
        assert app.oms.orders[uid33].settle_fact_id is not None
        assert svc.get_account_allocations_web("acc_credit")["credit"]["unsettled_orders"] == []

        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()


# ---- 2. C3: Zero-fill broker-terminal auto-FINAL (excl. 32) & STOCK/exclusive CREDIT byte-identical ----


@pytest.mark.asyncio
async def test_e3_c3_zero_fill_auto_final_excludes_32_and_preserves_stock_and_exclusive_credit(
    tmp_path: Path,
) -> None:
    state: dict[str, Any] = {"orders": [], "trades": [], "positions": [], "debts": []}
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        await _enable_and_fund_credit(app, clock, svc)
        acct_c = app.router.get("acc_credit")

        # (a) Shared CREDIT MARGIN_BUY(27) cancelled with 0 fill -> auto-FINAL in SAME UoW, lock released!
        r27 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-27-cancel",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-e3",
            ),
        )
        uid27 = r27.order.order_uid
        assert _lock_row(app)[1] == uid27
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct_c,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-27-C",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_CANCELED,
                    traded_volume=0,
                    broker_op_type=27,
                    remark=r27.order.broker_tag,
                ),
                ObsKey(1, 3, 0),
                source="CALLBACK",
            )
        assert app.oms.orders[uid27].credit_phase == "SETTLED"
        assert _lock_row(app) is None

        # (b) DIRECT_REPAY(32) broker-cancelled with 0 fill -> NEVER auto-settled, lock stays held!
        # Seed a small open contract via 27 first so 32 is admissible
        r27_open = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-27-for-32",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,
                takeover_id="tk-e3",
            ),
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct_c,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-27-F",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=1000,
                    traded_amount=10_000.0,
                    broker_op_type=27,
                    remark=r27_open.order.broker_tag,
                ),
                ObsKey(1, 4, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct_c,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-27-F",
                    order_sys_id="SYS-27-F",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=1000,
                    amount=10_000.0,
                    op_type=27,
                    remark=r27_open.order.broker_tag,
                ),
                source="CALLBACK",
            )
        state["debts"] = [
            {
                "compact_id": "K-OPEN-1",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261221",
                "business_balance": 10_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 10_000.0,
                "real_compact_interest": 0.0,
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct_c, "periodic")
        assert _lock_row(app) is None

        r32 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-32-cancel",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=10_000_000,
                takeover_id="tk-e3",
            ),
        )
        uid32 = r32.order.order_uid
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct_c,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-32-C",
                    exchange="NA",
                    symbol="",
                    status=STATUS_CANCELED,
                    traded_volume=0,
                    remark=r32.order.broker_tag,
                ),
                ObsKey(1, 5, 0),
                source="CALLBACK",
            )
        assert app.oms.orders[uid32].credit_phase == "WAIT"  # 32 NEVER auto-settled!
        assert _lock_row(app)[1] == uid32

        # (c) Exclusive CREDIT & STOCK shared orders NEVER write credit facts on zero-fill terminal (C3!)
        acct_excl = app.router.get("acc_credit_excl")
        r_excl = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-excl-junk",
                account_id="acc_credit_excl",
                symbol="600519.SH",
                biz=OrderBiz.BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-e3",
            ),
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct_excl,
                BrokerOrderDTO(
                    broker_account_id="9990002",
                    order_sys_id="SYS-EXCL-J",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_JUNK,
                    traded_volume=0,
                    remark=r_excl.order.broker_tag,
                ),
                ObsKey(1, 6, 0),
                source="CALLBACK",
            )
        assert app.oms.orders[r_excl.order.order_uid].credit_phase is None
        assert (
            app.db.conn.execute(
                "SELECT COUNT(*) FROM alloc_credit_fact WHERE account_id = 'acc_credit_excl'"
            ).fetchone()[0]
            == 0
        )

        # Shared STOCK account zero-fill cancel writes ZERO credit facts!
        app.strategy_registry.enable_allocation(
            "acc_stock",
            owners=["s1"],
            fee_ver=1,
            alloc_cfg=AllocConfig(),
            account_day="20261221",
            request_id="e3-stock-en",
            actor="op",
        )
        app.cache.set_snapshot_direct(
            "acc_stock",
            asset=StockAsset(
                account_id="acc_stock",
                account_type="STOCK",
                available_cash_e4=1_000_000_000,
                frozen_cash_e4=0,
                obs_us=clock.now_us(),
            ),
            positions=[],
            req_start_us=clock.now_us(),
            link_epoch=1,
        )
        ps_s = app.cache.build_physical_snapshot("acc_stock")
        assert ps_s is not None
        app.allocation.transfer_cash(
            "acc_stock",
            from_owner=UNASSIGNED_OWNER,
            to_owner="s1",
            amount_e4=500_000_000,
            request_id="e3-stock-fund",
            actor="op",
            snap=ps_s,
            has_orphans=False,
            has_unproven_cash=False,
            now_us=clock.now_us() + 10,
        )
        r_stk = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-stk-cancel",
                account_id="acc_stock",
                symbol="600519.SH",
                biz=OrderBiz.BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-e3",
            ),
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                app.router.get("acc_stock"),
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="SYS-STK-C",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_CANCELED,
                    traded_volume=0,
                    remark=r_stk.order.broker_tag,
                ),
                ObsKey(1, 7, 0),
                source="CALLBACK",
            )
        assert app.oms.orders[r_stk.order.order_uid].credit_phase is None
        assert (
            app.db.conn.execute(
                "SELECT COUNT(*) FROM alloc_credit_fact WHERE account_id = 'acc_stock'"
            ).fetchone()[0]
            == 0
        )
    finally:
        app.db.close()


# ---- 3. SA-4 full same-day 27 -> OPEN+FINAL -> 32 REPAY+FINAL -> 0 lock + self-audit PASS ----


@pytest.mark.asyncio
async def test_e3_sa4_same_day_27_and_32_full_cycle_releases_lock_and_passes_self_audit(
    tmp_path: Path,
) -> None:
    state: dict[str, Any] = {"orders": [], "trades": [], "positions": [], "debts": []}
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        await _enable_and_fund_credit(app, clock, svc)
        acct = app.router.get("acc_credit")

        # Step A: Place MARGIN_BUY(27) for 10,000 yuan -> fills -> broker reports new compact K-27-1
        r27 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-27-full",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,  # 10,000 yuan
                takeover_id="tk-e3",
            ),
        )
        uid27 = r27.order.order_uid
        assert _lock_row(app)[1] == uid27
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-27-1",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=1000,
                    traded_amount=10_000.0,
                    broker_op_type=27,
                    remark=r27.order.broker_tag,
                ),
                ObsKey(1, 2, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-27-1",
                    order_sys_id="SYS-27-1",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=1000,
                    amount=10_000.0,
                    op_type=27,
                    remark=r27.order.broker_tag,
                ),
                source="CALLBACK",
            )

        state["debts"] = [
            {
                "compact_id": "K-27-1",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261221",
                "business_balance": 10_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 10_000.0,
                "real_compact_interest": 0.0,
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")

        # 27 projected OPEN + FINAL, lock released, zero false EXTERNAL_ACTIVITY / DEBT_DRIFT!
        assert app.oms.orders[uid27].credit_phase == "SETTLED"
        assert _lock_row(app) is None
        assert list_credit_blocks(app.db.conn, "acc_credit") == []
        contracts = list_credit_contracts(app.db.conn, "acc_credit")
        assert len(contracts) == 1 and contracts[0]["contract_key"] == "K-27-1"
        assert contracts[0]["principal_e4"] == 100_000_000

        # Step B: Place DIRECT_REPAY(32) for full 10,000 yuan -> broker reduces compact to 0 -> REPAY + FINAL + CLOSED!
        r32 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-32-full",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=100_000_000,
                takeover_id="tk-e3",
            ),
        )
        uid32 = r32.order.order_uid
        assert _lock_row(app)[1] == uid32

        state["debts"] = []  # Compact fully repaid & closed on broker
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")

        assert app.oms.orders[uid32].credit_phase == "SETTLED"
        assert _lock_row(app) is None
        assert list_credit_contracts(app.db.conn, "acc_credit", include_closed=False) == []
        closed_c = list_credit_contracts(app.db.conn, "acc_credit", include_closed=True)
        assert len(closed_c) == 1 and closed_c[0]["state"] == "CLOSED"

        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()


# ---- 4. Cross-day interest / multi-compact ambiguity -> DISPUTED -> audited Web APIs resolve & unlock ----


@pytest.mark.asyncio
async def test_e3_disputed_cross_day_and_audited_web_facts_settle_order_apis(tmp_path: Path) -> None:
    state: dict[str, Any] = {"orders": [], "trades": [], "positions": [], "debts": []}
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        await _enable_and_fund_credit(app, clock, svc)
        acct = app.router.get("acc_credit")

        # Place MARGIN_BUY(27) for 10,000 yuan -> broker unexpectedly returns TWO new compacts -> CONTRACT_DISPUTED!
        r27 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-27-ambig",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,
                takeover_id="tk-e3",
            ),
        )
        uid27 = r27.order.order_uid
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-27-AMB",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=1000,
                    traded_amount=10_000.0,
                    broker_op_type=27,
                    remark=r27.order.broker_tag,
                ),
                ObsKey(1, 2, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-27-AMB",
                    order_sys_id="SYS-27-AMB",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=1000,
                    amount=10_000.0,
                    op_type=27,
                    remark=r27.order.broker_tag,
                ),
                source="CALLBACK",
            )

        state["debts"] = [
            {
                "compact_id": "K-AMB-A",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261221",
                "business_balance": 6_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 6_000.0,
                "real_compact_interest": 0.0,
            },
            {
                "compact_id": "K-AMB-B",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261221",
                "business_balance": 4_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 4_000.0,
                "real_compact_interest": 0.0,
            },
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")

        # Ambiguity raised CONTRACT_DISPUTED and KEPT ORDER lock!
        assert any(b["reason"] == "CONTRACT_DISPUTED" for b in list_credit_blocks(app.db.conn, "acc_credit"))
        assert _lock_row(app)[1] == uid27

        # Resolve cleanly via audited Web APIs: POST /credit/facts (2 OPEN facts) + POST /credit/settle-order (FINAL)!
        web_app = create_app(svc, token=WEB_TOKEN)
        transport = httpx.ASGITransport(app=web_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            for req_id, fk, ck, amt, qty in [
                ("e3-web-open-a", "man-open-a", "K-AMB-A", 60_000_000, 600),
                ("e3-web-open-b", "man-open-b", "K-AMB-B", 40_000_000, 400),
            ]:
                r_f = await client.post(
                    "/api/v1/accounts/acc_credit/allocations/credit/facts",
                    headers=_headers(),
                    json={
                        "confirm_account_id": "acc_credit",
                        "request_id": req_id,
                        "fact_key": fk,
                        "kind": "OPEN",
                        "order_uid": uid27,
                        "note": f"operator confirmed split compact {ck}",
                        "new_contract": {
                            "contract_key": ck,
                            "owner": "s1",
                            "symbol": "600519.SH",
                            "open_day": "20261221",
                            "margin_bp": 10000,
                        },
                        "legs": [
                            {
                                "contract_key": ck,
                                "owner": "s1",
                                "order_uid": uid27,
                                "principal_delta_e4": amt,
                                "financed_delta_e4": amt,
                                "financed_qty_delta": qty,
                            }
                        ],
                    },
                )
                assert r_f.status_code == 200, r_f.text

            # Now POST /credit/settle-order -> settles 27 & releases ORDER lock atomically!
            r_s = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/settle-order",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "e3-web-settle-27",
                    "order_uid": uid27,
                    "note": "both split compacts proved, releasing lock",
                },
            )
            assert r_s.status_code == 200, r_s.text
            assert r_s.json()["credit_phase"] == "SETTLED"

        assert _lock_row(app) is None
        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()


# ---- 5. Open Q#3: Cross-day interest under repay lock raises CONTRACT_DISPUTED (never guesses rate_bp) ----


def test_e3_sa4_cross_day_repay_interest_raises_contract_disputed() -> None:
    from qmt_gateway.core.credit_facts import ProjectedContract, derive_credit_facts
    from qmt_gateway.domain.enums import AccountType, CancelState, OrderState, RiskClass, Side, StateSource
    from qmt_gateway.domain.models import CreditDebt, Order

    o32 = Order(
        order_uid=99,
        strategy_id="s1",
        client_order_id="cid-32-xday",
        account_id="acc_credit",
        account_type=AccountType.CREDIT,
        trading_day="20261221",
        exchange="NA",
        symbol="",
        biz=OrderBiz.DIRECT_REPAY,
        risk_class=RiskClass.NON_TRADE,
        side=Side.NONE,
        price_type=PriceType.LIMIT,
        price_e4=0,
        protect_price_e4=None,
        qty=0,
        amount_e4=50_000_000,
        op_type=32,
        order_type=1102,
        pr_type=11,
        ref_price_e4=0,
        notional_e4=50_000_000,
        broker_tag="QGW1_XDAY",
        broker_order_id="SYS-32-X",
        state=OrderState.ACCEPTED,
        state_source=StateSource.BROKER,
        broker_status=50,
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
        req_fingerprint="fp-xday",
        agent_id="htsc-01",
        agent_instance_id="inst-e3",
        link_epoch=1,
        agent_req_id=1,
        last_obs_gen=1,
        last_obs_aseq=1,
        last_obs_qseq=1,
        ack_seq=1,
        tags=None,
        created_us=1,
        sent_us=1,
        dispatched_us=1,
        broker_ack_us=1,
        updated_us=1,
        terminal_us=None,
        version=1,
        fee_ver=1,
        credit_terms_json='{"fee_mode":"CASH","margin_bp":10000}',
        credit_phase="WAIT",
    )
    proj = {
        "K-X": ProjectedContract(
            contract_key="K-X",
            owner="s1",
            symbol="600519.SH",
            open_day="20261220",
            due_day="20270620",
            state="OPEN",
            principal_e4=100_000_000,
            interest_e4=0,
            fee_e4=0,
            margin_bp=10_000,
        )
    }
    # Next day: principal dropped by 5000 yuan AND overnight interest accrued +12 yuan -> MUST raise CONTRACT_DISPUTED!
    broker_debts = [
        CreditDebt(
            compact_id="K-X",
            kind="FIN",
            symbol="600519.SH",
            remaining_amount_e4=50_000_000,
            interest_e4=120_000,
        )
    ]
    acts = derive_credit_facts(
        account_id="acc_credit",
        today="20261222",
        snapshot_key="sk-xday",
        unsettled_orders=[o32],
        schedule=FeeSchedule(fee_ver=1),
        pending_net_by_uid={},
        projected_contracts=proj,
        broker_debts=broker_debts,
        lock_holder_uid=99,
    )
    assert len(acts) == 1
    assert acts[0].kind == "BLOCK" and acts[0].block is not None
    assert acts[0].block[0] == "CONTRACT_DISPUTED"
    assert acts[0].block[1] == "order:99"


# ---- 6. SA-4 same-day SELL_TO_REPAY(31) full attribution & ORDER lock release ----


@pytest.mark.asyncio
async def test_e3_sa4_same_day_31_sell_to_repay_reduces_compact_and_releases_lock(tmp_path: Path) -> None:
    state: dict[str, Any] = {
        "orders": [],
        "trades": [],
        "positions": [
            {
                "broker_account_id": "9990001",
                "exchange": "SH",
                "instrument": "600519",
                "symbol": "600519.SH",
                "volume": 1000,
                "can_use_volume": 1000,
            }
        ],
        "debts": [],
        "available": 200_000.0,
    }
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        await _enable_and_fund_credit(app, clock, svc)
        acct = app.router.get("acc_credit")
        # Give s1 1000 sellable shares of 600519.SH via position transfer
        ps = app.cache.build_physical_snapshot("acc_credit")
        assert ps is not None
        app.allocation.transfer_position(
            "acc_credit",
            from_owner=UNASSIGNED_OWNER,
            to_owner="s1",
            symbol="600519.SH",
            sellable_qty=1000,
            cost_e4=100_000_000,
            request_id="seed-pos-31",
            actor="op",
            snap=ps,
            has_open_orders=False,
            now_us=clock.now_us() + 20,
        )
        # Open a 10,000 yuan compact via MARGIN_BUY(27)
        r27 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-31-open-27",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,
                takeover_id="tk-e3",
            ),
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-27-31",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=1000,
                    traded_amount=10_000.0,
                    broker_op_type=27,
                    remark=r27.order.broker_tag,
                ),
                ObsKey(1, 2, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-27-31",
                    order_sys_id="SYS-27-31",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=1000,
                    amount=10_000.0,
                    op_type=27,
                    remark=r27.order.broker_tag,
                ),
                source="CALLBACK",
            )
        state["positions"] = [
            {
                "broker_account_id": "9990001",
                "exchange": "SH",
                "instrument": "600519",
                "symbol": "600519.SH",
                "volume": 2000,
                "can_use_volume": 1000,
            }
        ]
        state["debts"] = [
            {
                "compact_id": "K-31-1",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261221",
                "business_balance": 10_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 10_000.0,
                "real_compact_interest": 0.0,
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        assert _lock_row(app) is None

        # Place SELL_TO_REPAY(31) for 500 shares @ 10 yuan -> gross 5000 yuan; compute exact pending_net
        r31 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-31-repay",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.SELL_TO_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=500,
                takeover_id="tk-e3",
            ),
        )
        uid31 = r31.order.order_uid
        assert _lock_row(app)[1] == uid31
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-31-1",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=500,
                    traded_amount=5_000.0,
                    broker_op_type=31,
                    remark=r31.order.broker_tag,
                ),
                ObsKey(1, 3, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-31-1",
                    order_sys_id="SYS-31-1",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=500,
                    amount=5_000.0,
                    op_type=31,
                    remark=r31.order.broker_tag,
                ),
                source="CALLBACK",
            )
        pending_row = app.db.conn.execute(
            "SELECT net_generated_e4 FROM alloc_order_posted WHERE order_uid = ?",
            (uid31,),
        ).fetchone()
        assert pending_row is not None and int(pending_row[0]) > 0
        net_repaid_yuan = int(pending_row[0]) / 10_000.0
        rem_yuan = 10_000.0 - net_repaid_yuan
        state["positions"] = [
            {
                "broker_account_id": "9990001",
                "exchange": "SH",
                "instrument": "600519",
                "symbol": "600519.SH",
                "volume": 1500,
                "can_use_volume": 500,
            }
        ]
        state["debts"] = [
            {
                "compact_id": "K-31-1",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261221",
                "business_balance": 10_000.0,
                "repaid_balance": net_repaid_yuan,
                "real_compact_balance": rem_yuan,
                "real_compact_interest": 0.0,
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")

        assert app.oms.orders[uid31].credit_phase == "SETTLED"
        assert _lock_row(app) is None
        assert list_credit_blocks(app.db.conn, "acc_credit") == []
        contracts = list_credit_contracts(app.db.conn, "acc_credit")
        assert len(contracts) == 1 and contracts[0]["principal_e4"] == 100_000_000 - int(pending_row[0])
        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()


# ---- 7. R1 H1 regression: daily INTEREST_ACCRUE persistence + projector failure isolation ----


@pytest.mark.asyncio
async def test_e3_r1_h1_daily_interest_accrual_and_projector_failure_isolation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    state: dict[str, Any] = {
        "orders": [],
        "trades": [],
        "positions": [],
        "debts": [],
        "available": 200_000.0,
    }
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        await _enable_and_fund_credit(app, clock, svc)
        acct = app.router.get("acc_credit")
        r27 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-h1-27",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,
                takeover_id="tk-e3",
            ),
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-H1-27",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=1000,
                    traded_amount=10_000.0,
                    broker_op_type=27,
                    remark=r27.order.broker_tag,
                ),
                ObsKey(1, 2, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-H1-27",
                    order_sys_id="SYS-H1-27",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=1000,
                    amount=10_000.0,
                    op_type=27,
                    remark=r27.order.broker_tag,
                ),
                source="CALLBACK",
            )
        state["positions"] = [
            {
                "broker_account_id": "9990001",
                "exchange": "SH",
                "instrument": "600519",
                "symbol": "600519.SH",
                "volume": 1000,
                "can_use_volume": 0,
            }
        ]
        state["debts"] = [
            {
                "compact_id": "K-27-1",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261221",
                "business_balance": 10_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 10_000.0,
                "real_compact_interest": 0.0,
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        assert _lock_row(app) is None

        # Daily interest accrual: 0.0 -> 1.5 yuan (15_000 e4) must persist INTEREST_ACCRUE cleanly
        state["debts"][0]["real_compact_interest"] = 1.5
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")

        contracts = list_credit_contracts(app.db.conn, "acc_credit")
        assert len(contracts) == 1
        assert contracts[0]["interest_e4"] == 15_000
        assert list_credit_blocks(app.db.conn, "acc_credit") == []
        fact_row = app.db.conn.execute(
            "SELECT kind, fact_key FROM alloc_credit_fact "
            "WHERE account_id = 'acc_credit' AND kind = 'INTEREST_ACCRUE'"
        ).fetchone()
        assert fact_row is not None
        assert str(fact_row[0]) == "INTEREST_ACCRUE"

        # Repeated recon with unchanged interest is idempotent
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        cnt = int(
            app.db.conn.execute(
                "SELECT COUNT(*) FROM alloc_credit_fact "
                "WHERE account_id = 'acc_credit' AND kind = 'INTEREST_ACCRUE'"
            ).fetchone()[0]
        )
        assert cnt == 1
        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures

        # Isolation: even if credit_facts projector raises, post-snapshot EXTERNAL check MUST still run!
        import qmt_gateway.core.credit_facts as cf_mod

        def _boom(*_args: Any, **_kwargs: Any) -> list[Any]:
            raise RuntimeError("injected projector failure")

        monkeypatch.setattr(cf_mod, "project_credit_facts_for_account", _boom)
        state["orders"] = [
            {
                "broker_account_id": "9990001",
                "order_sys_id": "EXT-MANUAL-99",
                "exchange": "SH",
                "symbol": "600519.SH",
                "status": STATUS_SUCCEEDED,
                "traded_volume": 100,
                "traded_amount": 1000.0,
                "broker_op_type": 33,
                "remark": "",
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")
        blocks = list_credit_blocks(app.db.conn, "acc_credit")
        assert any(b["reason"] == "EXTERNAL_ACTIVITY" for b in blocks), blocks
    finally:
        app.db.close()


# ---- 8. R1 H2 regression: MARGIN_BUY(27) partial fill across VALID snapshots appends & releases lock ----


@pytest.mark.asyncio
async def test_e3_r1_h2_margin_buy_partial_fill_across_snapshots_appends_and_releases_lock(
    tmp_path: Path,
) -> None:
    state: dict[str, Any] = {
        "orders": [],
        "trades": [],
        "positions": [],
        "debts": [],
        "available": 200_000.0,
    }
    app, clock, svc = _make_e3_env(tmp_path, state)
    try:
        await _enable_and_fund_credit(app, clock, svc)
        acct = app.router.get("acc_credit")
        r27 = app.oms.place_order(
            _caller(),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="e3-h2-27-partial",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,
                takeover_id="tk-e3",
            ),
        )
        uid27 = r27.order.order_uid
        assert _lock_row(app)[1] == uid27

        # Snapshot 1: partial fill 500 shares = 5,000 yuan; broker opens K-27-1 at 5,000 yuan
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-H2-27",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_PART_SUCC,
                    traded_volume=500,
                    traded_amount=5_000.0,
                    broker_op_type=27,
                    remark=r27.order.broker_tag,
                ),
                ObsKey(1, 2, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-H2-27-1",
                    order_sys_id="SYS-H2-27",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=500,
                    amount=5_000.0,
                    op_type=27,
                    remark=r27.order.broker_tag,
                ),
                source="CALLBACK",
            )
        state["positions"] = [
            {
                "broker_account_id": "9990001",
                "exchange": "SH",
                "instrument": "600519",
                "symbol": "600519.SH",
                "volume": 500,
                "can_use_volume": 0,
            }
        ]
        state["debts"] = [
            {
                "compact_id": "K-27-1",
                "compact_type": 48,
                "compact_status": 48,
                "symbol": "600519.SH",
                "open_date": "20261221",
                "business_balance": 5_000.0,
                "repaid_balance": 0.0,
                "real_compact_balance": 5_000.0,
                "real_compact_interest": 0.0,
            }
        ]
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")

        assert app.oms.orders[uid27].credit_phase == "WAIT"
        assert _lock_row(app)[1] == uid27
        assert list_credit_blocks(app.db.conn, "acc_credit") == []
        c1 = list_credit_contracts(app.db.conn, "acc_credit")
        assert len(c1) == 1 and c1[0]["principal_e4"] == 50_000_000

        # Snapshot 2: remaining 500 shares fill (total 1,000 shares = 10,000 yuan); K-27-1 grows 5,000 -> 10,000
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-H2-27",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=1000,
                    traded_amount=10_000.0,
                    broker_op_type=27,
                    remark=r27.order.broker_tag,
                ),
                ObsKey(1, 3, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-H2-27-2",
                    order_sys_id="SYS-H2-27",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=500,
                    amount=5_000.0,
                    op_type=27,
                    remark=r27.order.broker_tag,
                ),
                source="CALLBACK",
            )
        state["positions"][0]["volume"] = 1000
        state["debts"][0]["business_balance"] = 10_000.0
        state["debts"][0]["real_compact_balance"] = 10_000.0
        clock.advance_ms(2000)
        await app.reconciler.reconcile(acct, "periodic")

        assert app.oms.orders[uid27].credit_phase == "SETTLED"
        assert _lock_row(app) is None
        assert list_credit_blocks(app.db.conn, "acc_credit") == []
        c2 = list_credit_contracts(app.db.conn, "acc_credit")
        assert len(c2) == 1 and c2[0]["principal_e4"] == 100_000_000
        assert app.oms.orders[uid27].proved_financed_e4 == 100_000_000
        assert app.oms.orders[uid27].proved_financed_qty == 1000

        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()
