"""Batch B4 component/integration tests: AllocationEngine wired into OMS, RiskEngine, Reconciler,
AccountCache (pre-RPC req_start_us), AccountDiscovery (permanent physical binding), Web order_loop
(preflight + race), full member lifecycle (add/retire/restart/archive/disable/late-fill),
startup 5-check SAFE_MODE, OpsJournal (intent-before-commit + 0600), 3 carry-over regressions
(add_alloc_owner weak-owner check, accepted_by_broker SUBMITTING/SUBMITTED/UNKNOWN exclusion,
sellable-reduction U_locked cap), and place_order p99 sanity benchmark.
"""

from __future__ import annotations

import asyncio
import os
import stat
import time
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_ALLOC_CASH,
    E_ALLOC_QTY,
    E_CONFLICT,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_RISK_BLACKLIST,
    E_RISK_SELF_TRADE,
    STATUS_CANCELED,
    STATUS_REPORTED,
    STATUS_UNREPORTED,
)
from qmt_gateway.core.allocation import UNASSIGNED_OWNER, UnassignedView, derive_unassigned
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.ops_journal import OpsJournal, OpsJournalError
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig
from qmt_gateway.core.takeover import TakeoverConfirmRequest
from qmt_gateway.domain.broker_tag import make_tag
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey, Position, StockAsset
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerTradeDTO
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.web.order_loop import OrderLoopManager
from qmt_gateway.web.views import WORKBENCH_CALLER, WORKBENCH_STRATEGY_ID, LoopStartReq
from tests.helpers.b_series_kit import FakeLink as _FakeLink
from tests.helpers.b_series_kit import clock_at as _clock_at
from tests.helpers.b_series_kit import seed_owner_ledger

pytestmark = pytest.mark.trading_days("20261222", "20261223")

AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"


def _yaml(db_path: Path, backup_dir: Path | None = None, *, extra: str = "") -> str:
    bline = f'  backup_dir: "{backup_dir.as_posix()}"\n' if backup_dir is not None else ""
    return (
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path.as_posix()}"\n'
        f"{bline}"
        'agent_listen:\n  endpoints: ["tcp://127.0.0.1:0"]\n'
        f'agents:\n  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_shared: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_excl:   {agent_id: htsc-01, broker_account_id: "8880002", account_type: STOCK}\n'
        f"{extra}"
    )


def _attach_ready(
    app: GatewayApp, *, cash_e4: int = 5_000_000_000, positions: list[Position] | None = None
) -> _FakeLink:
    link = _FakeLink("htsc-01", link_epoch=1)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    for acct in app.router.all_accounts():
        app.agents.set_account_state(acct.account_id, AccountReadiness.READY, reason="test")
        app.cache.set_snapshot_direct(
            acct.account_id,
            asset=StockAsset(
                account_id=acct.account_id,
                account_type="STOCK",
                available_cash_e4=cash_e4,
                frozen_cash_e4=0,
                obs_us=app.clock.now_us(),
            ),
            positions=positions if (positions is not None and acct.account_id == "acc_shared") else [],
            req_start_us=app.clock.now_us(),
            link_epoch=link.link_epoch,
        )
    return link


def _ctx(sid: str, *accs: str) -> CallerContext:
    return CallerContext(
        caller_id=f"strategy:{sid}",
        caller_kind="strategy",
        allowed_accounts=frozenset(accs),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
        takeover_id=f"tk-{sid}",
    )


def _cmd(sid: str, cid: str, acc: str, sym: str, biz: OrderBiz, px: int, qty: int) -> PlaceOrderCmd:
    return PlaceOrderCmd(
        strategy_id=sid,
        client_order_id=cid,
        account_id=acc,
        biz=biz,
        symbol=sym,
        qty=qty,
        price_type=PriceType.LIMIT,
        price_e4=px,
    )


def _setup_shared_two_owners(app: GatewayApp) -> int:
    reg = app.strategy_registry
    fs = reg.get_or_create_fee_schedule()
    for sid in ("s1", "s2"):
        reg.create_strategy(
            sid,
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_shared",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                duplicate_session="reject",
            ),
            request_id=f"cr-{sid}",
            actor="op",
            publish=True,
        )
    reg.enable_allocation(
        "acc_shared",
        owners=["s1", "s2"],
        alloc_cfg=AllocConfig(),
        fee_ver=fs.fee_ver,
        account_day=app.clock.trading_day(),
        request_id="en-shared",
        actor="op",
    )
    for sid in ("s1", "s2"):
        app.takeover.on_session_active(sid, f"sess-{sid}")
        res = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id=f"sess-{sid}",
                strategy_id=sid,
                session_id=f"sess-{sid}",
                takeover_id=f"tk-{sid}",
            )
        )
        assert res.accepted is True
    return fs.fee_ver


# ---- 1. Dual-owner same-symbol trading, self-trade, fills, orphan claim, synchronous=FULL, read-only paper ----


async def test_dual_owner_same_symbol_isolation_fills_and_paper_coexistence(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "dual.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        fv = _setup_shared_two_owners(app)
        # Enabling shared account upgrades SQLite synchronous to FULL (=2)
        assert app.db.pragma_snapshot()["synchronous"] == 2

        # Read-only paper strategy on same shared account is allowed without being an owner (§2)!
        app.strategy_registry.create_strategy(
            "s_paper",
            StrategyRevConfig(
                kind="managed",
                allowed_accounts=("acc_shared",),
                can_trade=False,
                entry="strategies.grid:GridStrategy",
                mode="paper",
            ),
            request_id="cr-paper",
            actor="op",
            publish=True,
        )
        assert "s_paper" in app.strategy_registry.generation.published_strategies
        assert "s_paper" not in app.strategy_registry.generation.tradable_by_account["acc_shared"]

        _attach_ready(
            app,
            cash_e4=2_000_000_000,
            positions=[
                Position(
                    account_id="acc_shared",
                    symbol="600000.SH",
                    total_qty=500,
                    available_qty=500,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                )
            ],
        )
        snap = app.cache.build_physical_snapshot("acc_shared")
        assert snap is not None
        # Fund s1 with ¥20,000 cash; fund s2 with 300 sellable shares of 600000.SH
        app.allocation.transfer_cash(
            "acc_shared", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=200_000_000,
            request_id="f-s1", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False,
        )
        app.allocation.transfer_position(
            "acc_shared", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s2",
            sellable_qty=300, request_id="p-s2", actor="op", snap=snap, has_open_orders=False,
        )

        # s1 tries BUY 3000 @ ¥10 (= ¥30,000 > ¥20,000) -> E_ALLOC_CASH (4013)!
        r_cash = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "c-cash", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 3000)
        )
        assert r_cash.order.state is OrderState.REJECTED and r_cash.order.reject_code == E_ALLOC_CASH

        # s1 places BUY 1000 @ ¥10 (= ¥10,000 + fee) -> SUBMITTING with immutable fee_ver!
        r_buy = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "c-buy1", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 1000)
        )
        assert r_buy.order.state is OrderState.SUBMITTING
        assert app.oms.orders[r_buy.order.order_uid].fee_ver == fv
        assert app.allocation.reserved_cash_e4("acc_shared", "s1") == 100_051_000

        # s2 tries SELL 100 @ ¥10 on same symbol while s1 has open BUY -> E_RISK_SELF_TRADE (4016)!
        r_st = app.oms.place_order(
            _ctx("s2", "acc_shared"), _cmd("s2", "c-st", "acc_shared", "600000.SH", OrderBiz.SELL, 100_000, 100)
        )
        assert r_st.order.state is OrderState.REJECTED and r_st.order.reject_code == E_RISK_SELF_TRADE

        # s1 fills 1000 @ ¥10 via ORPHAN trade + sysid claim -> atomic single-UoW ledger posting!
        acct = app.router.get("acc_shared")
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow, acct,
                BrokerTradeDTO(
                    broker_account_id="8880001", trade_id="TR-1", order_sys_id="brk-s1",
                    exchange="SH", symbol="600000.SH", price=10.0, volume=1000, amount=10000.0,
                    trade_date=clock.trading_day(),
                ),
                "CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, acct,
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-s1", exchange="SH",
                    symbol="600000.SH", status=STATUS_REPORTED, volume=1000, traded_volume=1000,
                    remark=r_buy.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0),
                "CALLBACK",
            )
        assert app.oms.orders[r_buy.order.order_uid].state is OrderState.FILLED
        assert app.allocation.reserved_cash_e4("acc_shared", "s1") == 0
        assert app.allocation.get_pos("acc_shared", "s1", "600000.SH").total_qty == 1000  # type: ignore[union-attr]
        assert app.allocation.get_owner("acc_shared", "s1").cash_e4 == 200_000_000 - 100_051_000  # type: ignore[union-attr]

        # Now s1's BUY is terminal -> s2 can SELL 300 (400 rejected with E_ALLOC_QTY 4014!)
        r_qty = app.oms.place_order(
            _ctx("s2", "acc_shared"), _cmd("s2", "c-qty", "acc_shared", "600000.SH", OrderBiz.SELL, 100_000, 400)
        )
        assert r_qty.order.state is OrderState.REJECTED and r_qty.order.reject_code == E_ALLOC_QTY
        r_sell = app.oms.place_order(
            _ctx("s2", "acc_shared"), _cmd("s2", "c-sell", "acc_shared", "600000.SH", OrderBiz.SELL, 100_000, 300)
        )
        assert r_sell.order.state is OrderState.SUBMITTING
        assert app.allocation.reserved_sell_qty("acc_shared", "s2", "600000.SH") == 300

        # Self-audit passes cleanly!
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app.db.close()


# ---- 2. Pre-RPC req_start_us gating drift check & frozen_cash_e4=None handling ----


async def test_pre_rpc_req_start_us_gates_drift_and_none_frozen_cash(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "drift.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _setup_shared_two_owners(app)
        acct = app.router.get("acc_shared")

        async def _slow_rpc(_acct: Any, method: str, _params: dict[str, Any]) -> dict[str, Any]:
            # Advance clock DURING the RPC so req_start_us < obs_us!
            clock.advance(5.0)
            if method == "query_account":
                return {
                    "account": {
                        "broker_account_id": "8880001",
                        "account_type": "STOCK",
                        "available": 10000.0,
                        "frozen": None,
                    }
                }
            return {"positions": []}

        app.cache.set_rpc_caller(_slow_rpc)
        t_before = clock.now_us()
        await app.cache.refresh(acct, link_epoch=1)
        assert app.cache.full_snapshot_req_start_us("acc_shared") == t_before
        assert app.cache.asset_req_start_us("acc_shared") == t_before
        assert app.cache.positions_req_start_us("acc_shared") > t_before

        # frozen=None -> cash_unknown=True, emits ALLOC_CASH_UNKNOWN alert ONLY (v2: no freeze!)
        phys = app.cache.build_physical_snapshot("acc_shared")
        assert phys is not None and phys.frozen_cash_e4 is None
        dr = app.allocation.evaluate_drift("acc_shared", phys)
        assert dr.cash_unknown is True
        assert "ALLOC_CASH_UNKNOWN" in dr.alerts_emitted
        assert any(a.code == "ALLOC_CASH_UNKNOWN" for a in app.alerts.recent(20))
    finally:
        app.db.close()


# ---- 3. Workbench order_loop rejected on shared account (preflight AND mid-preflight race!) ----


async def test_workbench_order_loop_blocked_preflight_and_race(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "wb.db", tmp_path / "bkp"))
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    try:
        app = svc._app
        _attach_ready(app)
        mgr = OrderLoopManager(svc, is_agent_benching=lambda _aid: False)

        # Case A: account is already shared -> prefill & start_loop immediately reject with E_FORBIDDEN!
        _setup_shared_two_owners(app)
        with pytest.raises(GatewayError) as e_pre:
            await mgr.prefill("acc_shared", "600000.SH")
        assert e_pre.value.code == E_FORBIDDEN
        with pytest.raises(GatewayError) as e_st:
            await mgr.start_loop(
                LoopStartReq(
                    account_id="acc_shared", symbol="600000.SH", biz="BUY",
                    price_e4=100_000, qty=100, auto_cancel=True, cancel_delay_ms=500, confirm="acc_shared",
                )
            )
        assert e_st.value.code == E_FORBIDDEN

        # Case B: Race — acc_excl passes preflight, then becomes shared BEFORE place_order -> OMS rejects E_FORBIDDEN!
        fs = app.strategy_registry.get_or_create_fee_schedule()
        app.strategy_registry.enable_allocation(
            "acc_excl", owners=[], alloc_cfg=AllocConfig(), fee_ver=fs.fee_ver,
            account_day=clock.trading_day(), request_id="race-en", actor="op",
        )
        with pytest.raises(GatewayError) as e_race:
            await svc.place_order(
                WORKBENCH_CALLER,
                _cmd(WORKBENCH_STRATEGY_ID, "wb-race", "acc_excl", "600000.SH", OrderBiz.BUY, 100_000, 100),
            )
        assert e_race.value.code == E_FORBIDDEN
    finally:
        await svc.stop(0.2)


# ---- 4. Member lifecycle (add_alloc_owner weak check, retire, restart, archive/disable, late fill, discovery) ----


async def test_member_lifecycle_disable_late_fill_and_discovery_binding(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    db_path = tmp_path / "life.db"
    cfg = load_config_text(_yaml(db_path, tmp_path / "bkp"))

    app1 = GatewayApp(cfg, clock=clock)
    try:
        reg = app1.strategy_registry
        # Pre-existing weak unmanaged_sdk strategy published BEFORE acc_shared became shared
        reg.create_strategy(
            "s_weak",
            StrategyRevConfig(
                kind="unmanaged_sdk", allowed_accounts=("acc_shared",),
                can_trade=True, cancel_on_disconnect=False, takeover_required=False,
            ),
            request_id="cr-weak", actor="op", publish=True,
        )
        _setup_shared_two_owners(app1)
        _attach_ready(app1)

        # B1 R2 carry-over: add_alloc_owner MUST reject weak unmanaged_sdk (missing cancel_on_disconnect/takeover)!
        with pytest.raises(GatewayError) as e_weak:
            reg.add_alloc_owner("acc_shared", "s_weak", expected_members_version=1)
        assert e_weak.value.code == E_INVALID_PARAM

        # Place & cancel an order for s1 (keeping an order_uid with fee_ver for post-disable late fill test)
        snap = app1.cache.build_physical_snapshot("acc_shared")
        assert snap is not None
        app1.allocation.transfer_cash(
            "acc_shared", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=200_000_000,
            request_id="f-life", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False,
        )
        r_ord = app1.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "c-late", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100)
        )
        with UnitOfWork(app1.db) as uow:
            app1.oms.ingest_order(
                uow, app1.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-late", exchange="SH",
                    symbol="600000.SH", status=STATUS_CANCELED, volume=100, traded_volume=0,
                    remark=r_ord.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 1, 0), "CALLBACK",
            )
        # Transfer s1's cash back to UNASSIGNED so s1 has 0 balance, then retire s1 & s2
        app1.allocation.transfer_cash(
            "acc_shared", from_owner="s1", to_owner=UNASSIGNED_OWNER, amount_e4=200_000_000,
            request_id="f-back", actor="op",
        )
        v2 = reg.retire_alloc_owner("acc_shared", "s1", expected_members_version=1)
        assert v2 == 2
        # Retired owner's effective_rev stays intact, but new order is blocked with owner_retired!
        assert reg.generation.strategies["s1"].effective_rev == 1
        with pytest.raises(GatewayError) as e_ret:
            app1.oms.place_order(
                _ctx("s1", "acc_shared"), _cmd("s1", "c-ret", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100)
            )
        assert e_ret.value.code == E_ACCOUNT_NOT_READY and e_ret.value.data == {"reason": "owner_retired"}

        v3 = reg.retire_alloc_owner("acc_shared", "s2", expected_members_version=v2)
        assert v3 == 3
    finally:
        app1.db.close()

    # Restart Gateway: retired owners boot cleanly, s1 can be archived, shared mode can be disabled!
    app2 = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app2)
        reg2 = app2.strategy_registry
        reg2.archive_strategy("s1", expected_rev=0, expected_run_id=None, actor="op")
        # Disable shared mode: s_weak (pre-existing non-owner trading acc_shared) must be listed in confirm_traders
        with pytest.raises(GatewayError) as e_ct:
            reg2.disable_allocation("acc_shared", expected_members_version=3, confirm_traders=())
        assert e_ct.value.code == E_CONFLICT
        reg2.disable_allocation("acc_shared", expected_members_version=3, confirm_traders=("s_weak",))
        assert reg2.generation.alloc_accounts["acc_shared"].state == "DISABLED"

        # Former owner s2 STILL cannot auto-trade after disable (trade_suspended=1)!
        app2.takeover.on_session_active("s2", "sess-s2")
        assert app2.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-s2",
                strategy_id="s2",
                session_id="sess-s2",
                takeover_id="tk-s2",
            )
        ).accepted is True
        with pytest.raises(GatewayError) as e_s2:
            app2.oms.place_order(
                _ctx("s2", "acc_shared"),
                _cmd("s2", "c-s2-after", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100),
            )
        assert e_s2.value.code == E_ACCOUNT_NOT_READY and e_s2.value.data == {"reason": "owner_retired"}

        # Post-disable late fill on old shared order (brk-late, fee_ver=fv) STILL posts safely & alerts!
        with UnitOfWork(app2.db) as uow:
            app2.oms.ingest_trade(
                uow, app2.router.get("acc_shared"),
                BrokerTradeDTO(
                    broker_account_id="8880001", trade_id="TR-LATE-DIS", order_sys_id="brk-late",
                    exchange="SH", symbol="600000.SH", price=10.0, volume=100, amount=1000.0,
                    trade_date=clock.trading_day(),
                ),
                "CALLBACK",
            )
        assert app2.allocation.get_pos("acc_shared", "s1", "600000.SH").total_qty == 100  # type: ignore[union-attr]
        assert any(a.code == "ALLOC_LATE_FILL_AFTER_DISABLE" for a in app2.alerts.recent(20))
        assert app2.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app2.db.close()


async def test_live_strategy_cannot_place_once_its_account_stops_being_shared(tmp_path: Path) -> None:
    app = GatewayApp(load_config_text(_yaml(tmp_path / "live.db", tmp_path / "bkp")), clock=_clock_at(10, 0))
    try:
        reg = app.strategy_registry
        _attach_ready(app)
        reg.create_strategy(
            "s_live",
            StrategyRevConfig(
                kind="external_host",
                mode="live",
                entry="strategies.demo:Demo",
                allowed_accounts=("acc_shared",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-live",
            actor="op",
            publish=True,
        )
        app.takeover.on_session_active("s_live", "sess-live")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-live", strategy_id="s_live", session_id="sess-live", takeover_id="tk-s_live"
            )
        ).accepted
        ctx = _ctx("s_live", "acc_shared")

        def _buy(cid: str) -> Any:
            return app.oms.place_order(ctx, _cmd("s_live", cid, "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100))

        def _assert_refused(cid: str) -> None:
            with pytest.raises(GatewayError) as ei:
                _buy(cid)
            assert ei.value.code == E_ACCOUNT_NOT_READY and ei.value.data == {"reason": "alloc_disabled"}

        _assert_refused("never-shared")

        reg.enable_allocation(
            "acc_shared", owners=["s_live"], alloc_cfg=AllocConfig(), fee_ver=reg.get_or_create_fee_schedule().fee_ver,
            account_day=app.clock.trading_day(), request_id="en", actor="op",
        )
        app.allocation.transfer_cash(
            "acc_shared", from_owner=UNASSIGNED_OWNER, to_owner="s_live", amount_e4=1_000_000_000, request_id="fund",
            actor="op", snap=app.cache.build_physical_snapshot("acc_shared"),
            has_orphans=False, has_unproven_cash=False,
        )
        placed = _buy("while-shared").order

        def _ingest(status: int, seq: int) -> None:
            with UnitOfWork(app.db) as uow:
                app.oms.ingest_order(
                    uow, app.router.get("acc_shared"),
                    BrokerOrderDTO(
                        broker_account_id="8880001", order_sys_id="brk-1", exchange="SH", symbol="600000.SH",
                        status=status, volume=100, traded_volume=0, remark=placed.broker_tag,
                        insert_date=app.clock.trading_day(),
                    ),
                    ObsKey(1, seq, 0), "CALLBACK",
                )

        def _set_state(state: str) -> None:
            with UnitOfWork(app.db) as uow:
                uow.execute("UPDATE alloc_accounts SET state = ? WHERE account_id = 'acc_shared'", (state,))
                reg.stage_publish(uow)

        # Disabling normally waits for open orders; force it here to show that cancelling stays possible.
        _ingest(STATUS_REPORTED, 1)
        _set_state("DISABLED")
        _assert_refused("disabled-with-open-order")
        app.oms.cancel_order(ctx, "acc_shared", order_uid=placed.order_uid)
        assert app.risk.daily_action_counts("acc_shared")[1] == 1
        _set_state("ACTIVE")
        _ingest(STATUS_CANCELED, 2)

        # The regular way: the operator even confirmed that the strategy may go on trading.
        reg.disable_allocation(
            "acc_shared", expected_members_version=reg.generation.alloc_accounts["acc_shared"].members_version,
            confirm_traders=("s_live",),
        )
        _assert_refused("after-disable")
    finally:
        app.db.close()


# ---- 5. Startup 5-check SAFE_MODE + OpsJournal intent/outcome/0600 + 2 remaining carry-overs + p99 sanity ----


async def test_startup_audit_safe_mode_ops_journal_carryovers_and_p99_sanity(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    db_path = tmp_path / "misc.db"
    bkp_dir = tmp_path / "backups"
    cfg = load_config_text(_yaml(db_path, bkp_dir, extra='risk:\n  global:\n    blacklist: ["600999.SH"]\n'))

    # 5a. OpsJournal: write_intent -> write_outcome + POSIX 0600 + dangling intent reconciliation
    jpath = bkp_dir / "ops-journal.jsonl"
    oj = OpsJournal(jpath, clock=clock)
    oj.write_intent(request_id="req-1", op="TRANSFER_CASH", actor="op", params={"amount_e4": 100})
    oj.write_outcome(request_id="req-1", op="TRANSFER_CASH", phase="committed", actor="op", result={"ok": True})
    oj.write_intent(request_id="req-aborted", op="ADJUST", actor="op", params={"cash_delta_e4": 50})
    if os.name == "posix":
        assert stat.S_IMODE(os.stat(jpath).st_mode) == 0o600

    app = GatewayApp(cfg, clock=clock)
    try:
        # Normal boot reconciled req-aborted as phase='aborted'
        entries = oj.read_entries()
        assert any(e.get("request_id") == "req-aborted" and e.get("phase") == "aborted" for e in entries)

        _setup_shared_two_owners(app)
        _attach_ready(
            app,
            cash_e4=10_000_000_000,
            positions=[
                Position(
                    account_id="acc_shared",
                    symbol="600000.SH",
                    total_qty=200,
                    available_qty=200,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                )
            ],
        )
        snap = app.cache.build_physical_snapshot("acc_shared")
        assert snap is not None
        app.allocation.transfer_position(
            "acc_shared", symbol="600000.SH", from_owner=UNASSIGNED_OWNER, to_owner="s1",
            sellable_qty=200, request_id="tp-r2", actor="op", snap=snap, has_open_orders=False,
        )

        # B3 R2 carry-over: lowering sellable (qty_delta=0, sellable_delta=-100) to repair ROLLOVER_UNCONFIRMED
        # MUST NOT be blocked even when U_locked == 0!
        app.allocation.adjust_ledger(
            "acc_shared", owner="s1", symbol="600000.SH", qty_delta=0, sellable_delta=-100,
            request_id="adj-lock-down", actor="op", note="repair rollover_unconfirmed",
            snap=snap, has_open_orders=False,
        )
        p_adj = app.allocation.get_pos("acc_shared", "s1", "600000.SH")
        assert p_adj is not None and p_adj.total_qty == 200 and p_adj.sellable_qty == 100

        # B2 R2 carry-over: accepted_by_broker MUST ignore SUBMITTED with broker_order_id!
        app.strategy_registry.update_limits(
            "s1", max_daily_buy_notional_e4=None, max_open_orders=None,
            max_consecutive_rejects=5, expected_limits_version=1, actor="op",
        )
        app.allocation.transfer_cash(
            "acc_shared", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=5_000_000_000,
            request_id="f-s1-b", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False,
        )
        # 2 blacklist rejects -> breaker = 2
        for i in range(2):
            rj = app.oms.place_order(
                _ctx("s1", "acc_shared"), _cmd("s1", f"bl-{i}", "acc_shared", "600999.SH", OrderBiz.BUY, 100_000, 100)
            )
            assert rj.order.reject_code == E_RISK_BLACKLIST
        assert app.risk.breaker_counts["s1"] == 2
        # Place order -> receives STATUS_UNREPORTED (SUBMITTED) carrying a broker_order_id -> MUST NOT clear breaker!
        r_sub = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "sub-1", "acc_shared", "600001.SH", OrderBiz.BUY, 100_000, 100)
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-sub-1", exchange="SH",
                    symbol="600001.SH", status=STATUS_UNREPORTED, volume=100,
                    remark=r_sub.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 3, 0), "CALLBACK",
            )
        assert app.oms.orders[r_sub.order.order_uid].state is OrderState.SUBMITTED
        assert app.risk.breaker_counts["s1"] == 2  # NOT cleared!

        # Basic place_order p99 latency sanity check (30 orders on shared vs exclusive)
        shared_times: list[float] = []
        excl_times: list[float] = []
        for i in range(30):
            t0 = time.perf_counter()
            app.oms.place_order(
                _ctx("s1", "acc_shared"),
                _cmd("s1", f"perf-s-{i}", "acc_shared", "600002.SH", OrderBiz.BUY, 100_000, 100),
            )
            shared_times.append((time.perf_counter() - t0) * 1000.0)
            t1 = time.perf_counter()
            app.oms.place_order(
                _ctx("s1", "acc_excl"),
                _cmd("s1", f"perf-e-{i}", "acc_excl", "600002.SH", OrderBiz.BUY, 100_000, 100),
            )
            excl_times.append((time.perf_counter() - t1) * 1000.0)
        shared_times.sort()
        assert shared_times[int(0.99 * len(shared_times))] < 250.0

        # Tamper alloc_owners directly -> next boot startup 5-check self-audit MUST enter SAFE_MODE!
        app.db.conn.execute("UPDATE alloc_owners SET cash_e4 = cash_e4 + 1 WHERE owner = 's1'")
    finally:
        app.db.close()

    app_tampered = GatewayApp(cfg, clock=clock)
    try:
        assert app_tampered.db.safe_mode is True
        assert "alloc_ledger_mismatch" in (app_tampered.db.safe_mode_reason or "")
    finally:
        app_tampered.db.close()


# ---- B4 R1 fix regression tests (B4-01 .. B4-04, #5, #6) ----


async def test_tick_refreshes_shared_snapshot_20min_zero_stale_rejects(tmp_path: Path) -> None:
    """B4-01: 20 minutes of reconciler.tick() refreshes ACTIVE shared snapshots every 60s -> 0 snapshot_stale."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_01.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _setup_shared_two_owners(app)
        _attach_ready(app)
        acct = app.router.get("acc_shared")
        snap0 = app.cache.build_physical_snapshot("acc_shared")
        assert snap0 is not None
        app.allocation.transfer_cash(
            "acc_shared", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=5_000_000_000,
            request_id="f-20m", actor="op", snap=snap0, has_orphans=False, has_unproven_cash=False,
        )

        refresh_calls = 0

        async def _fake_call_account(_acct: Any, method: str, _params: dict[str, Any], **_kw: Any) -> dict[str, Any]:
            nonlocal refresh_calls
            if method == "query_account":
                refresh_calls += 1
                return {
                    "account": {
                        "broker_account_id": acct.broker_account_id,
                        "account_type": "STOCK",
                        "cash": 500000.0,
                        "frozen_cash": 0.0,
                        "market_value": 0.0,
                        "total_asset": 500000.0,
                    }
                }
            if method == "query_positions":
                return {"positions": []}
            return {}

        app.cache.set_rpc_caller(_fake_call_account)

        # Simulate 20 minutes (60 steps x 20s) with default snapshot_refresh_s=60, snapshot_max_age_s=180
        accepted = 0
        stale_rejects = 0
        for step in range(60):
            clock.advance(20.0)
            app.reconciler.tick()
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            try:
                res = app.oms.place_order(
                    _ctx("s1", "acc_shared"),
                    _cmd("s1", f"c-20m-{step}", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100),
                )
                assert res.order.order_uid > 0
                accepted += 1
            except GatewayError as exc:
                if exc.code == E_ACCOUNT_NOT_READY and (exc.data or {}).get("reason") == "snapshot_stale":
                    stale_rejects += 1
                else:
                    raise

        assert stale_rejects == 0
        assert accepted == 60
        assert refresh_calls >= 19
    finally:
        await app.reconciler.shutdown()
        app.db.close()


async def test_torn_ops_journal_tail_boots_alerts_and_appends_on_newline(tmp_path: Path) -> None:
    """B4-02: Valid line + truncated tail without newline must NOT abort boot; alerts and appends on new line."""
    clock = _clock_at(10, 0)
    bkp_dir = tmp_path / "bkp"
    bkp_dir.mkdir(parents=True, exist_ok=True)
    jpath = bkp_dir / "ops-journal.jsonl"
    valid_line = '{"actor":"op","op":"TRANSFER_CASH","phase":"committed","request_id":"req-ok","ts_us":1}\n'
    torn_tail = '{"actor":"op","op":"AUTO_PAUSE_BREAKER","phase":"commi'  # truncated, no trailing newline
    jpath.write_text(valid_line + torn_tail, encoding="utf-8")

    cfg = load_config_text(_yaml(tmp_path / "r1_02.db", bkp_dir))
    app = GatewayApp(cfg, clock=clock)
    try:
        assert app.ops_journal is not None
        assert any(a.code == "OPS_JOURNAL_CORRUPT_LINE" for a in app.alerts.recent(20))

        # Subsequent append must start on a fresh newline boundary (not glued onto torn_tail!)
        app.ops_journal.write_outcome(
            request_id="req-after", op="ADJUST", phase="committed", actor="op", result={"ok": True},
        )
        raw_lines = jpath.read_text(encoding="utf-8").splitlines()
        assert len(raw_lines) == 3
        assert raw_lines[1] == torn_tail
        entries = app.ops_journal.read_entries()
        rids = [e["request_id"] for e in entries]
        assert rids == ["req-ok", "req-after"]
    finally:
        app.db.close()


async def test_settle_order_syncs_oms_and_rebuild_reserves_zero(tmp_path: Path) -> None:
    """B4-03: settle_order updates OMS.orders so subsequent broker events & reserve rebuilds stay consistent."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_03.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _setup_shared_two_owners(app)
        _attach_ready(app)
        snap = app.cache.build_physical_snapshot("acc_shared")
        assert snap is not None
        app.allocation.transfer_cash(
            "acc_shared", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=200_000_000,
            request_id="f-r03", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False,
        )
        r = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "c-r03", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100)
        )
        uid = r.order.order_uid
        # Broker reports CANCELLED without traded_volume -> unproven_qty=100, reserve stays non-zero
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-r03", exchange="SH",
                    symbol="600000.SH", status=54, volume=100, traded_volume=None,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0), "CALLBACK",
            )
        assert app.oms.orders[uid].unproven_qty == 100
        ver_before = app.oms.orders[uid].version

        # Operator settles order for 100 shares
        res = app.allocation.settle_order(
            uid, manual_qty=100, manual_amount_e4=10_000_000,
            note="confirmed filled", request_id="settle-r03", actor="op",
        )
        assert res["version"] == ver_before + 1
        # OMS.orders is immediately updated in-memory!
        assert app.oms.orders[uid].version == ver_before + 1
        assert app.oms.orders[uid].manual_qty == 100
        assert app.oms.orders[uid].unproven_qty == 0

        # Reserve rebuild from OMS.orders MUST yield 0 (not re-reserving stale unproven order)
        app.allocation.rebuild_reserves_from_orders(app.oms.orders.values())
        assert app.allocation.reserved_cash_e4("acc_shared", "s1") == 0

        # Next broker event on this order succeeds with ZERO optimistic concurrency conflict!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-r03", exchange="SH",
                    symbol="600000.SH", status=54, volume=100, traded_volume=100, traded_amount=1000.0,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 3, 0), "CALLBACK",
            )
        assert app.oms.orders[uid].filled_qty == 100
        assert not any(a.code == "ALLOC_SETTLE_CONFLICT" for a in app.alerts.recent(20))
    finally:
        app.db.close()


async def test_explicit_zero_final_volume_after_writeoff_raises_settle_conflict(tmp_path: Path) -> None:
    """B4-04: Explicit terminal volume=0 after manual write-off=100 emits ALLOC_SETTLE_CONFLICT alert (no freeze)."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_04.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _setup_shared_two_owners(app)
        _attach_ready(app)
        snap = app.cache.build_physical_snapshot("acc_shared")
        assert snap is not None
        app.allocation.transfer_cash(
            "acc_shared", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=200_000_000,
            request_id="f-r04", actor="op", snap=snap, has_orphans=False, has_unproven_cash=False,
        )
        r = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "c-r04", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100)
        )
        uid = r.order.order_uid
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-r04", exchange="SH",
                    symbol="600000.SH", status=54, volume=100, traded_volume=None,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0), "CALLBACK",
            )
        app.allocation.settle_order(
            uid, manual_qty=100, manual_amount_e4=10_000_000,
            note="assumed filled", request_id="settle-r04", actor="op",
        )
        assert not any(a.code == "ALLOC_SETTLE_CONFLICT" for a in app.alerts.recent(20))

        # Broker later confirms CANCELLED with explicit traded_volume=0 -> emits ALLOC_SETTLE_CONFLICT alert!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-r04", exchange="SH",
                    symbol="600000.SH", status=54, volume=100, traded_volume=0,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 3, 0), "CALLBACK",
            )
        assert any(a.code == "ALLOC_SETTLE_CONFLICT" and a.level == "CRITICAL" for a in app.alerts.recent(20))
    finally:
        app.db.close()


async def test_enable_allocation_enabling_on_open_order_and_reenable_disabled(tmp_path: Path) -> None:
    """#5: Pre-share open order routes enable_allocation to ENABLING; DISABLED account can be re-enabled per §2."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_05.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        reg = app.strategy_registry
        for sid in ("s1", "s2"):
            reg.create_strategy(
                sid,
                StrategyRevConfig(
                    kind="unmanaged_sdk", allowed_accounts=("acc_shared",),
                    can_trade=True, cancel_on_disconnect=True, takeover_required=True,
                ),
                request_id=f"cr-{sid}", actor="op", publish=True,
            )
        # Place a pre-share open order on acc_shared before enabling allocation
        app.takeover.on_session_active("s1", "sess-s1")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-s1",
                strategy_id="s1",
                session_id="sess-s1",
                takeover_id="tk-s1",
            )
        ).accepted is True
        pre = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "c-pre", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100)
        )
        assert not app.oms.orders[pre.order.order_uid].is_terminal

        fs = reg.get_or_create_fee_schedule()
        aa = reg.enable_allocation(
            "acc_shared", owners=["s1", "s2"], alloc_cfg=AllocConfig(), fee_ver=fs.fee_ver,
            account_day=clock.trading_day(), request_id="en-1", actor="op",
        )
        assert aa.state == "ENABLING"
        managed = StrategyRevConfig(kind="managed", mode="live", allowed_accounts=("acc_shared",), can_trade=True)
        assert app.spm._run_preflight("s1", managed).blockers[0].code == "alloc_enable_pending"

        # New order while ENABLING returns E_ACCOUNT_NOT_READY{reason: "alloc_enable_pending"}
        with pytest.raises(GatewayError) as e_pend:
            app.oms.place_order(
                _ctx("s1", "acc_shared"), _cmd("s1", "c-blk", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100)
            )
        assert e_pend.value.code == E_ACCOUNT_NOT_READY and e_pend.value.data == {"reason": "alloc_enable_pending"}

        # Cannot complete while pre-share order is still open
        with pytest.raises(GatewayError) as e_open:
            reg.complete_enable_allocation("acc_shared", expected_members_version=aa.members_version)
        assert e_open.value.code == E_CONFLICT

        # Drain pre-share order to terminal CANCELLED with explicit volume=0, then complete -> ACTIVE
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-pre", exchange="SH",
                    symbol="600000.SH", status=54, volume=100, traded_volume=0,
                    remark=pre.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0), "CALLBACK",
            )
        aa_act = reg.complete_enable_allocation("acc_shared", expected_members_version=aa.members_version)
        assert aa_act.state == "ACTIVE"

        # Retire both owners & disable shared mode
        mv = reg.retire_alloc_owner("acc_shared", "s1", expected_members_version=aa_act.members_version)
        mv = reg.retire_alloc_owner("acc_shared", "s2", expected_members_version=mv)
        reg.disable_allocation("acc_shared", expected_members_version=mv, confirm_traders=())
        assert reg.generation.alloc_accounts["acc_shared"].state == "DISABLED"

        # Re-enable DISABLED account with only s1 listed: s1 -> ACTIVE (unsuspended), s2 stays RETIRED + suspended
        aa_re = reg.enable_allocation(
            "acc_shared", owners=["s1"], alloc_cfg=AllocConfig(), fee_ver=fs.fee_ver,
            account_day=clock.trading_day(), request_id="en-2", actor="op",
        )
        assert aa_re.state == "ACTIVE"
        assert aa_re.config_rev == 2
        assert aa_re.owners["s1"].state == "ACTIVE" and aa_re.owners["s1"].trade_suspended is False
        assert aa_re.owners["s2"].state == "RETIRED" and aa_re.owners["s2"].trade_suspended is True
    finally:
        app.db.close()


async def test_enable_allocation_ignores_external_manual_orders(tmp_path: Path) -> None:
    """Open external/manual broker orders in broker_orders_external must never block enabling a shared account."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "ext_enable.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s1",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_shared",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-s1",
            actor="op",
            publish=True,
        )
        # Ingest an open manual/external order (non-Gateway remark) into broker_orders_external
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                app.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="manual-ext-1",
                    exchange="SH",
                    symbol="600000.SH",
                    status=STATUS_REPORTED,
                    volume=500,
                    traded_volume=0,
                    remark="manual-trader",
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 1, 0),
                "RECON",
            )
        assert len(app.repo.list_external_orders("acc_shared", clock.trading_day())) == 1

        fs = reg.get_or_create_fee_schedule()
        aa = reg.enable_allocation(
            "acc_shared",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day=clock.trading_day(),
            request_id="en-ext",
            actor="op",
        )
        assert aa.state == "ACTIVE"
    finally:
        app.db.close()


async def test_suspected_lost_gateway_external_orders_block_enable_until_terminal_or_next_day(tmp_path: Path) -> None:
    """conflict=1 or Gateway-tagged external open orders still gate ENABLING until terminal or D+1."""
    clock = _clock_at(10, 0, day=22)
    cfg = load_config_text(_yaml(tmp_path / "ext_suspected.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        link = _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s1",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_shared", "acc_excl"),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-s1",
            actor="op",
            publish=True,
        )
        today = clock.trading_day()
        fs = reg.get_or_create_fee_schedule()

        # Case A: conflict=1 open external order blocks acc_shared into ENABLING until terminal
        with UnitOfWork(app.db) as uow:
            app.repo.upsert_external_order(
                uow,
                account_id="acc_shared",
                trading_day=today,
                exchange="SH",
                broker_order_id="ext-conflict-1",
                symbol="600000.SH",
                remark="manual",
                status=STATUS_REPORTED,
                volume=100,
                traded_volume=0,
                price_e4=100_000,
                op_name="buy",
                conflict=True,
                last_obs_json="{}",
                now_us=clock.now_us(),
            )
        aa_a = reg.enable_allocation(
            "acc_shared",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day=today,
            request_id="en-conf",
            actor="op",
        )
        assert aa_a.state == "ENABLING"
        app.reconciler.tick()
        assert reg.generation.alloc_accounts["acc_shared"].state == "ENABLING"

        with UnitOfWork(app.db) as uow:
            app.repo.upsert_external_order(
                uow,
                account_id="acc_shared",
                trading_day=today,
                exchange="SH",
                broker_order_id="ext-conflict-1",
                symbol="600000.SH",
                remark="manual",
                status=STATUS_CANCELED,
                volume=100,
                traded_volume=0,
                price_e4=100_000,
                op_name="buy",
                conflict=True,
                last_obs_json="{}",
                now_us=clock.now_us(),
            )
        app.reconciler.tick()
        assert reg.generation.alloc_accounts["acc_shared"].state == "ACTIVE"

        # Case B: external order with valid Gateway broker_tag blocks acc_excl into ENABLING until D+1
        gw_tag = make_tag(cfg.orders.broker_tag_prefix, cfg.node_id, clock.trading_date(), 999)
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                app.router.get("acc_excl"),
                BrokerOrderDTO(
                    broker_account_id="8880002",
                    order_sys_id="ext-gwtag-1",
                    exchange="SH",
                    symbol="600036.SH",
                    status=STATUS_REPORTED,
                    volume=100,
                    traded_volume=0,
                    remark=gw_tag,
                    insert_date=today,
                ),
                ObsKey(1, 2, 0),
                "RECON",
            )
        aa_b = reg.enable_allocation(
            "acc_excl",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day=today,
            request_id="en-gwtag",
            actor="op",
        )
        assert aa_b.state == "ENABLING"
        app.reconciler.tick()
        assert reg.generation.alloc_accounts["acc_excl"].state == "ENABLING"

        # Advance to D+1 with fresh snapshot -> suspected lost order from D expires and ENABLING -> ACTIVE
        clock.advance(86_400.0)
        app.cache.set_snapshot_direct(
            "acc_excl",
            asset=StockAsset(
                account_id="acc_excl",
                account_type="STOCK",
                available_cash_e4=5_000_000_000,
                frozen_cash_e4=0,
                obs_us=clock.now_us(),
            ),
            positions=[],
            req_start_us=clock.now_us(),
            link_epoch=link.link_epoch,
        )
        app.reconciler.tick()
        assert reg.generation.alloc_accounts["acc_excl"].state == "ACTIVE"
        assert reg.generation.alloc_accounts["acc_excl"].account_day == "20261223"
    finally:
        app.db.close()


async def test_alloc_precheck_warns_non_blocking_on_open_manual_external_orders(tmp_path: Path) -> None:
    """alloc_precheck_web returns non-blocking EXTERNAL_OPEN_ORDERS warning with count and sample symbols."""
    clock = _clock_at(10, 0, day=22)
    cfg = load_config_text(_yaml(tmp_path / "ext_precheck.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        today = clock.trading_day()
        gw_tag = make_tag(cfg.orders.broker_tag_prefix, cfg.node_id, clock.trading_date(), 42)
        with UnitOfWork(app.db) as uow:
            # 2 open manual external orders -> included in EXTERNAL_OPEN_ORDERS
            for oid, sym in (("man-1", "600000.SH"), ("man-2", "000001.SZ")):
                app.repo.upsert_external_order(
                    uow,
                    account_id="acc_shared",
                    trading_day=today,
                    exchange="SH" if sym.endswith(".SH") else "SZ",
                    broker_order_id=oid,
                    symbol=sym,
                    remark="manual",
                    status=STATUS_REPORTED,
                    volume=100,
                    traded_volume=0,
                    price_e4=100_000,
                    op_name="buy",
                    conflict=False,
                    last_obs_json="{}",
                    now_us=clock.now_us(),
                )
            # Terminal manual order -> excluded
            app.repo.upsert_external_order(
                uow,
                account_id="acc_shared",
                trading_day=today,
                exchange="SH",
                broker_order_id="man-done",
                symbol="600036.SH",
                remark="manual",
                status=STATUS_CANCELED,
                volume=100,
                traded_volume=0,
                price_e4=100_000,
                op_name="buy",
                conflict=False,
                last_obs_json="{}",
                now_us=clock.now_us(),
            )
            # Suspected lost gateway orders (conflict=1 and gateway tag) -> excluded from manual warning
            app.repo.upsert_external_order(
                uow,
                account_id="acc_shared",
                trading_day=today,
                exchange="SH",
                broker_order_id="lost-conf",
                symbol="600519.SH",
                remark="manual",
                status=STATUS_REPORTED,
                volume=100,
                traded_volume=0,
                price_e4=100_000,
                op_name="buy",
                conflict=True,
                last_obs_json="{}",
                now_us=clock.now_us(),
            )
            app.repo.upsert_external_order(
                uow,
                account_id="acc_shared",
                trading_day=today,
                exchange="SH",
                broker_order_id="lost-tag",
                symbol="601318.SH",
                remark=gw_tag,
                status=STATUS_REPORTED,
                volume=100,
                traded_volume=0,
                price_e4=100_000,
                op_name="buy",
                conflict=False,
                last_obs_json="{}",
                now_us=clock.now_us(),
            )

        svc = GatewayService(app)
        resp = svc.alloc_precheck_web("acc_shared", payload={})
        assert resp["ok"] is True
        assert "EXTERNAL_OPEN_ORDERS" in resp["warnings"]
        ext_info = resp["external_open_orders"]
        assert ext_info["count"] == 2
        assert ext_info["symbols"] == ["000001.SZ", "600000.SH"]
        assert "当前存在 2 笔外部手动未成交委托（如 000001.SZ、600000.SH）" in ext_info["message"]
        assert "不会阻止启用" in ext_info["message"]
    finally:
        app.db.close()


async def test_reconcile_and_tick_auto_complete_enabling_allocation(tmp_path: Path) -> None:
    """ENABLING auto-advances to ACTIVE once Gateway blocking orders drain on full reconcile or tick."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "auto_complete.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        link = _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s1",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_shared", "acc_excl"),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-s1",
            actor="op",
            publish=True,
        )
        app.takeover.on_session_active("s1", "sess-s1")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-s1",
                strategy_id="s1",
                session_id="sess-s1",
                takeover_id="tk-s1",
            )
        ).accepted is True

        # Place a pre-share Gateway order on acc_shared and enter ENABLING
        pre = app.oms.place_order(
            _ctx("s1", "acc_shared"),
            _cmd("s1", "c-pre-rec", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100),
        )
        fs = reg.get_or_create_fee_schedule()
        aa = reg.enable_allocation(
            "acc_shared",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day=clock.trading_day(),
            request_id="en-rec",
            actor="op",
        )
        assert aa.state == "ENABLING"

        # Configure fake agent RPC: first recon reports Gateway order still open + open external manual order
        today = clock.trading_day()
        broker_orders_state: list[dict[str, Any]] = [
            {
                "broker_account_id": "8880001",
                "order_sys_id": "brk-rec-1",
                "exchange": "SH",
                "symbol": "600000.SH",
                "status": STATUS_REPORTED,
                "volume": 100,
                "traded_volume": 0,
                "remark": pre.order.broker_tag,
                "insert_date": today,
            },
            {
                "broker_account_id": "8880001",
                "order_sys_id": "manual-ext-open",
                "exchange": "SH",
                "symbol": "600036.SH",
                "status": STATUS_REPORTED,
                "volume": 200,
                "traded_volume": 0,
                "remark": "",
                "insert_date": today,
            },
        ]

        async def _fake_call(method: str, params: dict[str, Any], *, timeout_s: float = 5.0) -> dict[str, Any]:
            if method == "sys.dispatch_status":
                return {"instance_id": link.instance_id, "evicted": 0, "boot_us": 0, "entries": {}}
            if method == "query_orders":
                return {"aseq_at": 10, "orders": list(broker_orders_state)}
            if method == "query_trades":
                return {"aseq_at": 10, "trades": []}
            if method == "query_asset":
                return {"available_cash_e4": 5_000_000_000, "frozen_cash_e4": 0}
            if method == "query_positions":
                return {"positions": []}
            return {}

        link.rpc.call = _fake_call
        acct_shared = app.router.get("acc_shared")

        # Full recon while Gateway order is still open -> stays ENABLING
        await app.reconciler.reconcile(acct_shared, "manual")
        assert reg.generation.alloc_accounts["acc_shared"].state == "ENABLING"

        # Gateway order becomes CANCELLED (external manual order remains open) -> full recon advances to ACTIVE!
        broker_orders_state[0]["status"] = STATUS_CANCELED
        await app.reconciler.reconcile(acct_shared, "manual")
        assert reg.generation.alloc_accounts["acc_shared"].state == "ACTIVE"

        # Also verify callback-drain + tick() path on acc_excl (and SAFE_MODE guard)
        pre2 = app.oms.place_order(
            _ctx("s1", "acc_excl"),
            _cmd("s1", "c-pre-tick", "acc_excl", "600000.SH", OrderBiz.BUY, 100_000, 100),
        )
        aa2 = reg.enable_allocation(
            "acc_excl",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day=today,
            request_id="en-tick",
            actor="op",
        )
        assert aa2.state == "ENABLING"
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                app.router.get("acc_excl"),
                BrokerOrderDTO(
                    broker_account_id="8880002",
                    order_sys_id="brk-tick-1",
                    exchange="SH",
                    symbol="600000.SH",
                    status=STATUS_CANCELED,
                    volume=100,
                    traded_volume=0,
                    remark=pre2.order.broker_tag,
                    insert_date=today,
                ),
                ObsKey(1, 3, 0),
                "CALLBACK",
            )
        app.reconciler.tick()
        assert reg.generation.alloc_accounts["acc_excl"].state == "ACTIVE"
    finally:
        app.db.close()


async def test_enabling_auto_completes_across_trading_day_with_prior_unproven_order(tmp_path: Path) -> None:
    """F1: Prior-day exclusive terminal order with unproven_qty>0 must not trap ENABLING on D+1."""
    clock = _clock_at(10, 0, day=22)
    cfg = load_config_text(_yaml(tmp_path / "cross_day_enabling.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        link = _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s1",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_shared",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-s1",
            actor="op",
            publish=True,
        )
        app.takeover.on_session_active("s1", "sess-s1")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-s1",
                strategy_id="s1",
                session_id="sess-s1",
                takeover_id="tk-s1",
            )
        ).accepted is True

        pre = app.oms.place_order(
            _ctx("s1", "acc_shared"),
            _cmd("s1", "c-unproven", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100),
        )
        fs = reg.get_or_create_fee_schedule()
        aa = reg.enable_allocation(
            "acc_shared",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            fee_ver=fs.fee_ver,
            account_day=clock.trading_day(),
            request_id="en-d0",
            actor="op",
        )
        assert aa.state == "ENABLING" and aa.account_day == "20261222"

        # Terminal CANCELLED without traded_volume leaves unproven_qty=100 on D=20261222
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                app.router.get("acc_shared"),
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="brk-unp-1",
                    exchange="SH",
                    symbol="600000.SH",
                    status=STATUS_CANCELED,
                    volume=100,
                    traded_volume=None,
                    remark=pre.order.broker_tag,
                    insert_date="20261222",
                ),
                ObsKey(1, 2, 0),
                "CALLBACK",
            )
        assert app.oms.orders[pre.order.order_uid].is_terminal
        assert app.oms.orders[pre.order.order_uid].unproven_qty == 100

        # Same trading day D: must remain ENABLING because exclusive unproven_qty blocks within D
        app.reconciler.tick()
        assert reg.generation.alloc_accounts["acc_shared"].state == "ENABLING"

        # Advance to D+1 (20261223) with fresh D+1 broker snapshot: tick() advances ENABLING -> ACTIVE & rolls day
        clock.advance(86_400.0)
        assert clock.trading_day() == "20261223"
        app.cache.set_snapshot_direct(
            "acc_shared",
            asset=StockAsset(
                account_id="acc_shared",
                account_type="STOCK",
                available_cash_e4=5_000_000_000,
                frozen_cash_e4=0,
                obs_us=clock.now_us(),
            ),
            positions=[],
            req_start_us=clock.now_us(),
            link_epoch=link.link_epoch,
        )
        app.reconciler.tick()
        aa_d1 = reg.generation.alloc_accounts["acc_shared"]
        assert aa_d1.state == "ACTIVE"
        assert aa_d1.account_day == "20261223"
    finally:
        app.db.close()


async def test_backfill_missing_auto_pause_journal_on_next_boot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """#6: Failed auto-pause ops-journal write is backfilled from DB on next normal boot (and idempotent)."""
    clock = _clock_at(10, 0)
    db_path = tmp_path / "r1_06.db"
    bkp_dir = tmp_path / "bkp"
    cfg = load_config_text(_yaml(db_path, bkp_dir, extra='risk:\n  global:\n    blacklist: ["600999.SH"]\n'))

    app1 = GatewayApp(cfg, clock=clock)
    try:
        _setup_shared_two_owners(app1)
        _attach_ready(app1)
        assert app1.ops_journal is not None
        app1.strategy_registry.update_limits(
            "s1",
            max_daily_buy_notional_e4=None,
            max_open_orders=None,
            max_consecutive_rejects=2,
            expected_limits_version=1,
            actor="op",
        )
        # Simulate transient I/O failure on ops-journal during reject-storm auto-pause
        def _fail_append(_rec: Any) -> None:
            raise OpsJournalError("simulated disk full")

        monkeypatch.setattr(app1.ops_journal, "_append_line", _fail_append)
        for i in range(2):
            rj = app1.oms.place_order(
                _ctx("s1", "acc_shared"),
                _cmd("s1", f"storm-{i}", "acc_shared", "600999.SH", OrderBiz.BUY, 100_000, 100),
            )
            assert rj.order.reject_code == E_RISK_BLACKLIST

        # DB persisted AUTO_PAUSE_BREAKER, while ops-journal.jsonl is still absent/empty
        req_cnt = int(
            app1.db.conn.execute("SELECT COUNT(*) FROM alloc_requests WHERE op = 'AUTO_PAUSE_BREAKER'").fetchone()[0]
        )
        assert req_cnt == 1
        assert app1.ops_journal.read_entries() == []
    finally:
        app1.db.close()

    # Next normal boot backfills the missing AUTO_PAUSE_BREAKER record into ops-journal.jsonl
    monkeypatch.undo()
    app2 = GatewayApp(cfg, clock=clock)
    try:
        assert app2.ops_journal is not None
        entries = app2.ops_journal.read_entries()
        auto_entries = [e for e in entries if e.get("op") == "AUTO_PAUSE_BREAKER" and e.get("phase") == "committed"]
        assert len(auto_entries) == 1
        assert auto_entries[0].get("auto") is True
        assert auto_entries[0]["result"]["strategy_id"] == "s1"
    finally:
        app2.db.close()

    # Third boot must be idempotent (no duplicate line)
    app3 = GatewayApp(cfg, clock=clock)
    try:
        assert app3.ops_journal is not None
        entries3 = [e for e in app3.ops_journal.read_entries() if e.get("op") == "AUTO_PAUSE_BREAKER"]
        assert len(entries3) == 1
    finally:
        app3.db.close()


async def test_shared_tiered_fees_stock_etf_cb_rate_change_and_restart_audit(tmp_path: Path) -> None:
    """Shared orders pick tier fee_ver by symbol, apply stock ¥76 vs ETF ¥25, isolate old orders, and pass restart."""
    clock = _clock_at(10, 0)
    db_path = tmp_path / "fee_tiers.db"
    bkp_dir = tmp_path / "bkp_ft"
    cfg = load_config_text(_yaml(db_path, bkp_dir))
    app = GatewayApp(cfg, clock=clock)
    try:
        reg = app.strategy_registry
        reg.create_strategy(
            "s1",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_shared",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                duplicate_session="reject",
            ),
            request_id="cr-s1",
            actor="op",
            publish=True,
        )
        # Enable WITHOUT fee_ver -> seeds DEFAULT 3 tiers (stock 250/50k/500/10, fund & bond 250/50k/0/0)
        aa = reg.enable_allocation(
            "acc_shared",
            owners=["s1"],
            alloc_cfg=AllocConfig(),
            account_day=clock.trading_day(),
            request_id="en-ft",
            actor="op",
        )
        assert aa.fees is not None and aa.fees.source == "DEFAULT"
        old_stock_fv, old_fund_fv, old_bond_fv = aa.fees.stock_fee_ver, aa.fees.fund_fee_ver, aa.fees.bond_fee_ver
        assert old_stock_fv != old_fund_fv

        app.takeover.on_session_active("s1", "sess-s1")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest("sess-s1", "s1", "sess-s1", "tk-s1")
        ).accepted is True
        _attach_ready(
            app,
            cash_e4=10_000_000_000,
            positions=[
                Position(
                    account_id="acc_shared",
                    symbol="600519.SH",
                    total_qty=20000,
                    available_qty=20000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                ),
                Position(
                    account_id="acc_shared",
                    symbol="510300.SH",
                    total_qty=20000,
                    available_qty=20000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                ),
                Position(
                    account_id="acc_shared",
                    symbol="113050.SH",
                    total_qty=20000,
                    available_qty=20000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                ),
            ],
        )
        phys = app.cache.build_physical_snapshot("acc_shared")
        assert phys is not None
        app.allocation.transfer_cash(
            "acc_shared",
            from_owner="UNASSIGNED",
            to_owner="s1",
            amount_e4=5_000_000_000,
            request_id="fund-s1",
            actor="op",
            snap=phys,
            has_orphans=False,
            has_unproven_cash=False,
        )
        for sym in ("600519.SH", "510300.SH", "113050.SH"):
            app.allocation.transfer_position(
                "acc_shared",
                symbol=sym,
                from_owner="UNASSIGNED",
                to_owner="s1",
                sellable_qty=10000,
                locked_qty=0,
                request_id=f"pos-{sym}",
                actor="op",
                snap=phys,
                has_open_orders=False,
            )

        # Place SELL ¥100,000 (10,000 @ ¥10 = 1_000_000_000 e4) across stock / ETF / CB
        r_stk = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "sell-stk", "acc_shared", "600519.SH", OrderBiz.SELL, 100_000, 10000)
        )
        r_etf = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "sell-etf", "acc_shared", "510300.SH", OrderBiz.SELL, 100_000, 10000)
        )
        r_cb = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "sell-cb", "acc_shared", "113050.SH", OrderBiz.SELL, 100_000, 10000)
        )
        assert app.oms.orders[r_stk.order.order_uid].fee_ver == old_stock_fv
        assert app.oms.orders[r_etf.order.order_uid].fee_ver == old_fund_fv
        assert app.oms.orders[r_cb.order.order_uid].fee_ver == old_bond_fv

        acct = app.router.get("acc_shared")
        for idx, (res, sym) in enumerate([(r_stk, "600519.SH"), (r_etf, "510300.SH"), (r_cb, "113050.SH")], start=1):
            with UnitOfWork(app.db) as uow:
                app.oms.ingest_order(
                    uow,
                    acct,
                    BrokerOrderDTO(
                        broker_account_id="8880001",
                        order_sys_id=f"sys-{idx}",
                        exchange="SH",
                        symbol=sym,
                        status=56,
                        volume=10000,
                        traded_volume=10000,
                        traded_price=10.0,
                        remark=res.order.broker_tag,
                        insert_date=clock.trading_day(),
                    ),
                    ObsKey(1, idx, 0),
                    "CALLBACK",
                )
        fee_stk = int(
            app.db.conn.execute(
                "SELECT fee_e4 FROM alloc_order_posted WHERE order_uid = ?", (r_stk.order.order_uid,)
            ).fetchone()[0]
        )
        fee_etf = int(
            app.db.conn.execute(
                "SELECT fee_e4 FROM alloc_order_posted WHERE order_uid = ?", (r_etf.order.order_uid,)
            ).fetchone()[0]
        )
        fee_cb = int(
            app.db.conn.execute(
                "SELECT fee_e4 FROM alloc_order_posted WHERE order_uid = ?", (r_cb.order.order_uid,)
            ).fetchone()[0]
        )
        assert fee_stk == 760_000  # ¥76.00 (25 comm + 50 stamp + 1 xfer)
        assert fee_etf == 250_000  # ¥25.00 (25 comm, 0 stamp, 0 xfer)
        assert fee_cb == 250_000   # ¥25.00

        # Place an open ETF BUY under old fee_ver, then update account fees to lower ETF rate (50 ppm, min 0)
        r_old_buy = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "buy-etf-old", "acc_shared", "510300.SH", OrderBiz.BUY, 100_000, 1000)
        )
        assert app.oms.orders[r_old_buy.order.order_uid].fee_ver == old_fund_fv

        new_snap = reg.update_account_fees(
            "acc_shared",
            tiers={
                "stock": {
                    "commission_ppm": 100,
                    "min_commission_e4": 50_000,
                    "stamp_duty_ppm": 500,
                    "transfer_fee_ppm": 10,
                },
                "fund": {"commission_ppm": 50, "min_commission_e4": 0, "stamp_duty_ppm": 0, "transfer_fee_ppm": 0},
                "bond": {"commission_ppm": 50, "min_commission_e4": 1_000, "stamp_duty_ppm": 0, "transfer_fee_ppm": 0},
            },
            expected_rev=1,
            request_id="upd-ft-2",
            actor="op",
        )
        assert new_snap.fund_fee_ver != old_fund_fv

        # New ETF BUY gets new fund_fee_ver; keep one open order across restart
        r_new_buy = app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "buy-etf-new", "acc_shared", "510300.SH", OrderBiz.BUY, 100_000, 1000)
        )
        assert app.oms.orders[r_new_buy.order.order_uid].fee_ver == new_snap.fund_fee_ver

        # Fill old order after fee update -> still billed at old rate (min ¥5 = 50_000 e4 on ¥10k, NOT ¥0.50!)
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="8880001",
                    order_sys_id="sys-old-buy",
                    exchange="SH",
                    symbol="510300.SH",
                    status=56,
                    volume=1000,
                    traded_volume=1000,
                    traded_price=10.0,
                    remark=r_old_buy.order.broker_tag,
                    insert_date=clock.trading_day(),
                ),
                ObsKey(1, 10, 0),
                "CALLBACK",
            )
        fee_old_buy = int(
            app.db.conn.execute(
                "SELECT fee_e4 FROM alloc_order_posted WHERE order_uid = ?", (r_old_buy.order.order_uid,)
            ).fetchone()[0]
        )
        assert fee_old_buy == 50_000  # old min ¥5 preserved
        res_before_restart = app.allocation.reserved_cash_e4("acc_shared", "s1")
        assert res_before_restart == 100_000 * 1000 + 5_000  # ¥10,000 + ¥0.50 new ETF fee
    finally:
        app.db.close()

    # Restart GatewayApp on same DB -> reservation identical & self-audit passes
    app_r = GatewayApp(cfg, clock=clock)
    try:
        assert app_r.allocation.reserved_cash_e4("acc_shared", "s1") == res_before_restart
        assert app_r.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app_r.db.close()


async def test_unshared_configured_fees_keep_null_fee_ver_and_unknown_prefix_alert_once(tmp_path: Path) -> None:
    """Unshared orders keep fee_ver=NULL even when fees are configured; shared unknown prefix alerts once."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "excl_unk.db", tmp_path / "bkp_eu"))
    app = GatewayApp(cfg, clock=clock)
    try:
        reg = app.strategy_registry
        tiers = {
            "stock": {
                "commission_ppm": 120,
                "min_commission_e4": 50_000,
                "stamp_duty_ppm": 500,
                "transfer_fee_ppm": 10,
            },
            "fund": {"commission_ppm": 50, "min_commission_e4": 0, "stamp_duty_ppm": 0, "transfer_fee_ppm": 0},
            "bond": {"commission_ppm": 50, "min_commission_e4": 1_000, "stamp_duty_ppm": 0, "transfer_fee_ppm": 0},
        }
        # Pre-configure fees on unshared account acc_excl
        reg.update_account_fees("acc_excl", tiers=tiers, expected_rev=0, request_id="excl-fee-1", actor="op")
        reg.create_strategy(
            "s_ex",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_excl",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-sex",
            actor="op",
            publish=True,
        )
        _setup_shared_two_owners(app)
        app.takeover.on_session_active("s_ex", "sess-sex")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest("sess-sex", "s_ex", "sess-sex", "tk-s_ex")
        ).accepted is True
        _attach_ready(app, cash_e4=5_000_000_000)

        # Unshared order MUST have fee_ver=NULL and NO alloc_order_posted row
        r_ex = app.oms.place_order(
            _ctx("s_ex", "acc_excl"), _cmd("s_ex", "ex-1", "acc_excl", "600519.SH", OrderBiz.BUY, 100_000, 100)
        )
        assert r_ex.order.reject_code is None
        assert app.oms.orders[r_ex.order.order_uid].fee_ver is None
        assert (
            app.db.conn.execute(
                "SELECT 1 FROM alloc_order_posted WHERE order_uid = ?", (r_ex.order.order_uid,)
            ).fetchone()
            is None
        )

        # Shared account unknown prefix (120001.SH): succeeds twice, uses STOCK fee_ver, emits throttled alert ONCE
        phys = app.cache.build_physical_snapshot("acc_shared")
        assert phys is not None
        app.allocation.transfer_cash(
            "acc_shared",
            from_owner="UNASSIGNED",
            to_owner="s1",
            amount_e4=1_000_000_000,
            request_id="fund-unk",
            actor="op",
            snap=phys,
            has_orphans=False,
            has_unproven_cash=False,
        )
        aa = reg.generation.alloc_accounts["acc_shared"]
        assert aa.fees is not None
        for i in (1, 2):
            r_unk = app.oms.place_order(
                _ctx("s1", "acc_shared"),
                _cmd("s1", f"unk-{i}", "acc_shared", "120001.SH", OrderBiz.BUY, 100_000, 100),
            )
            assert r_unk.order.reject_code is None
            assert app.oms.orders[r_unk.order.order_uid].fee_ver == aa.fees.stock_fee_ver

        unk_alerts = [a for a in app.alerts.recent(50) if a.code == "ALLOC_FEE_CLASS_UNKNOWN"]
        assert len(unk_alerts) == 1
        assert unk_alerts[0].level == "WARNING"
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app.db.close()


# ---- Owner exit: archive reclaims every shared balance to UNASSIGNED in one transaction ----


def _setup_two_shared_accounts(app: GatewayApp) -> None:
    """s1 and s2 own acc_shared; s1 also owns acc_excl (shared here despite its name)."""
    fv = _setup_shared_two_owners(app)
    app.strategy_registry.enable_allocation(
        "acc_excl",
        owners=["s1"],
        alloc_cfg=AllocConfig(),
        fee_ver=fv,
        account_day=app.clock.trading_day(),
        request_id="en-excl",
        actor="op",
    )


def _archive_s1(app: GatewayApp, versions: dict[str, int] | None = None, *, request_id: str = "arch-s1") -> Any:
    reg = app.strategy_registry
    desired = reg.generation.strategies["s1"].desired
    return reg.archive_strategy(
        "s1",
        expected_rev=0,
        expected_run_id=desired.run_id,
        actor="op",
        request_id=request_id,
        reclaim_owner_versions=reg.owner_exit_versions("s1") if versions is None else versions,
    )


def _terminal_order(app: GatewayApp, sid: str, acc: str, cid: str, *, traded: int | None) -> int:
    """Place a 100-share BUY and cancel it; ``traded=None`` leaves the filled quantity unproven."""
    order = app.oms.place_order(_ctx(sid, acc), _cmd(sid, cid, acc, "600000.SH", OrderBiz.BUY, 100_000, 100)).order
    acct = app.router.get(acc)
    with UnitOfWork(app.db) as uow:
        app.oms.ingest_order(
            uow,
            acct,
            BrokerOrderDTO(
                broker_account_id=acct.broker_account_id, order_sys_id=f"brk-{cid}", exchange="SH",
                symbol="600000.SH", status=STATUS_CANCELED, volume=100, traded_volume=traded,
                remark=order.broker_tag, insert_date=app.clock.trading_day(),
            ),
            ObsKey(1, 1, 0),
            "CALLBACK",
        )
    return order.order_uid


async def test_archive_reclaims_all_shared_balances_atomically_and_replays(tmp_path: Path) -> None:
    app = GatewayApp(load_config_text(_yaml(tmp_path / "exit.db", tmp_path / "bkp")), clock=_clock_at(10, 0))
    try:
        _setup_two_shared_accounts(app)
        _attach_ready(app)
        seed_owner_ledger(
            app.db, "acc_shared", "s1", cash_e4=1_000_000_037,
            # locked shares, an odd lot and a leftover cost on an empty position
            positions={"588000.SH": (1000, 800, 10_500_000), "600519.SH": (37, 37, 5), "000001.SZ": (0, 0, -3)},
        )
        seed_owner_ledger(app.db, "acc_shared", "s2", cash_e4=500, positions={"588000.SH": (200, 200, 100)})
        seed_owner_ledger(app.db, "acc_excl", "s1", cash_e4=7)
        _terminal_order(app, "s1", "acc_shared", "late", traded=0)

        def _unassigned() -> UnassignedView:
            snap = app.cache.build_physical_snapshot("acc_shared")
            assert snap is not None
            return derive_unassigned(
                app.allocation.list_owners("acc_shared"), app.allocation.list_positions("acc_shared"), snap
            )

        before = _unassigned()
        s2_before = (
            app.allocation.get_owner("acc_shared", "s2"),
            app.allocation.get_pos("acc_shared", "s2", "588000.SH"),
        )
        versions = app.strategy_registry.owner_exit_versions("s1")
        plan = app.strategy_registry.owner_exit_plan("s1")
        assert plan["ok"] is True and [a["account_id"] for a in plan["accounts"]] == ["acc_excl", "acc_shared"]

        assert _archive_s1(app, versions).state == "ARCHIVED"

        for acc in ("acc_shared", "acc_excl"):
            own = app.allocation.get_owner(acc, "s1")
            assert own is not None
            assert (own.state, own.trade_suspended, own.cash_e4, own.version) == ("RETIRED", True, 0, versions[acc] + 1)
        for sym, epoch in (("588000.SH", 1), ("600519.SH", 1), ("000001.SZ", 0)):
            pos = app.allocation.get_pos("acc_shared", "s1", sym)
            assert pos is not None
            assert (pos.total_qty, pos.sellable_qty, pos.cost_e4, pos.pos_epoch) == (0, 0, 0, epoch), sym
        journal = [
            tuple(r)
            for r in app.db.conn.execute(
                "SELECT account_id, kind, symbol, qty_delta, sellable_delta, cash_delta_e4, cost_delta_e4, note "
                "FROM alloc_journal WHERE request_id = 'arch-s1' ORDER BY jid"
            )
        ]
        assert journal == [
            ("acc_excl", "TRANSFER", None, 0, 0, -7, 0, "archive_reclaim"),
            ("acc_shared", "TRANSFER", None, 0, 0, -1_000_000_037, 0, "archive_reclaim"),
            ("acc_shared", "TRANSFER", "000001.SZ", 0, 0, 0, 3, "archive_reclaim"),
            ("acc_shared", "TRANSFER", "588000.SH", -1000, -800, 0, -10_500_000, "archive_reclaim"),
            ("acc_shared", "TRANSFER", "600519.SH", -37, -37, 0, -5, "archive_reclaim"),
        ]
        after = _unassigned()
        assert before.u_cash_e4 is not None and after.u_cash_e4 == before.u_cash_e4 + 1_000_000_037
        assert after.u_qty["588000.SH"] - before.u_qty["588000.SH"] == 1000
        assert after.u_qty.get("600519.SH", 0) - before.u_qty["600519.SH"] == 37
        assert s2_before == (
            app.allocation.get_owner("acc_shared", "s2"),
            app.allocation.get_pos("acc_shared", "s2", "588000.SH"),
        )
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

        # A retried request returns the stored outcome without posting again; other parameters are refused.
        assert _archive_s1(app, versions).state == "ARCHIVED"
        cnt = app.db.conn.execute("SELECT COUNT(*) FROM alloc_journal WHERE request_id = 'arch-s1'").fetchone()[0]
        assert cnt == len(journal)
        with pytest.raises(GatewayError) as reused:
            _archive_s1(app, {**versions, "acc_excl": 99})
        assert reused.value.data == {"reason": "request_id_reused", "request_id": "arch-s1"}

        # A late fill still posts to the retired owner.
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow, app.router.get("acc_shared"),
                BrokerTradeDTO(
                    broker_account_id="8880001", trade_id="TR-LATE", order_sys_id="brk-late", exchange="SH",
                    symbol="600000.SH", price=10.0, volume=100, amount=1000.0, trade_date=app.clock.trading_day(),
                ),
                "CALLBACK",
            )
        late = app.allocation.get_pos("acc_shared", "s1", "600000.SH")
        assert late is not None and late.total_qty == 100
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
        assert [r["account_id"] for r in app.strategy_registry.owner_exit_plan("s1")["residuals"]] == ["acc_shared"]
    finally:
        app.db.close()


async def test_archive_changes_nothing_while_any_account_is_blocked(tmp_path: Path) -> None:
    app = GatewayApp(load_config_text(_yaml(tmp_path / "blocked.db", tmp_path / "bkp")), clock=_clock_at(10, 0))
    try:
        _setup_two_shared_accounts(app)
        _attach_ready(app)
        seed_owner_ledger(app.db, "acc_excl", "s1", cash_e4=7)
        seed_owner_ledger(app.db, "acc_shared", "s1", cash_e4=20_000_000)
        app.oms.place_order(
            _ctx("s1", "acc_shared"), _cmd("s1", "open", "acc_shared", "600000.SH", OrderBiz.BUY, 100_000, 100)
        )
        ledger_sql = "SELECT account_id, state, cash_e4, version FROM alloc_owners WHERE owner = 's1' ORDER BY 1"
        expected: list[dict[str, Any]] = [{"code": "open_orders", "account_id": "acc_shared", "count": 1}]
        # Blockers pile up; each refusal must list all of them, not only the first.
        for seed, blocker in (
            (None, None),
            ({"cash_e4": -20_000_001}, {"code": "negative_cash", "cash_e4": -1}),
            ({"debt_e4": 5}, {"code": "fin_debt", "fin_debt_e4": 5}),
            (
                {"positions": {"600519.SH": (-100, 0, 0)}},
                {"code": "invalid_position", "symbol": "600519.SH", "total_qty": -100, "sellable_qty": 0},
            ),
        ):
            if seed is not None and blocker is not None:
                seed_owner_ledger(app.db, "acc_shared", "s1", **seed)  # type: ignore[arg-type]
                expected.append({**blocker, "account_id": "acc_shared"})
            rows = [tuple(r) for r in app.db.conn.execute(ledger_sql)]
            with pytest.raises(GatewayError) as ei:
                _archive_s1(app)
            assert ei.value.code == E_CONFLICT
            assert ei.value.data == {"reason": "exit_blocked", "blockers": expected}
            assert app.strategy_registry.owner_exit_plan("s1")["blockers"] == expected
            assert [tuple(r) for r in app.db.conn.execute(ledger_sql)] == rows, expected[-1]
        assert app.strategy_registry.generation.strategies["s1"].state == "ACTIVE"
    finally:
        app.db.close()


async def test_archive_refuses_balances_or_accounts_changed_since_the_preview(tmp_path: Path) -> None:
    app = GatewayApp(load_config_text(_yaml(tmp_path / "stale.db", tmp_path / "bkp")), clock=_clock_at(10, 0))
    try:
        reg = app.strategy_registry
        fv = _setup_shared_two_owners(app)
        _attach_ready(app)

        def _assert_stale(previewed: dict[str, int]) -> None:
            with pytest.raises(GatewayError) as ei:
                _archive_s1(app, previewed)
            assert ei.value.data == {
                "reason": "stale_rev",
                "resource": "alloc_owner",
                "expected": previewed,
                "actual": reg.owner_exit_versions("s1"),
            }

        def _enable_excl(req: str) -> None:
            reg.enable_allocation(
                "acc_excl", owners=["s1"], alloc_cfg=AllocConfig(), fee_ver=fv,
                account_day=app.clock.trading_day(), request_id=req, actor="op",
            )

        previewed = reg.owner_exit_versions("s1")
        app.allocation.transfer_cash(
            "acc_shared", from_owner=UNASSIGNED_OWNER, to_owner="s1", amount_e4=10_000, request_id="tc", actor="op",
            snap=app.cache.build_physical_snapshot("acc_shared"), has_orphans=False, has_unproven_cash=False,
        )
        _assert_stale(previewed)

        previewed = reg.owner_exit_versions("s1")
        _enable_excl("en-1")
        _assert_stale(previewed)

        # Disabling and re-enabling clears a position-only member, so its earlier preview must go stale too.
        seed_owner_ledger(app.db, "acc_excl", "s1", positions={"588000.SH": (100, 100, 1)})
        previewed = reg.owner_exit_versions("s1")
        reg.disable_allocation(
            "acc_excl", expected_members_version=reg.generation.alloc_accounts["acc_excl"].members_version
        )
        _enable_excl("en-2")
        cleared = app.allocation.get_pos("acc_excl", "s1", "588000.SH")
        assert cleared is not None and (cleared.total_qty, cleared.pos_epoch) == (0, 1)
        _assert_stale(previewed)
    finally:
        app.db.close()


async def test_unproven_orders_block_archive_only_while_they_can_still_matter(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    app = GatewayApp(load_config_text(_yaml(tmp_path / "unproven.db", tmp_path / "bkp")), clock=clock)
    try:
        reg = app.strategy_registry
        _setup_shared_two_owners(app)
        reg.create_strategy(
            "s_solo", StrategyRevConfig(kind="unmanaged_sdk", allowed_accounts=("acc_excl",), can_trade=True),
            request_id="cr-solo", actor="op", publish=True,
        )
        _attach_ready(app)
        seed_owner_ledger(app.db, "acc_shared", "s1", cash_e4=20_000_000)
        _terminal_order(app, "s1", "acc_shared", "shared", traded=None)
        _terminal_order(app, "s_solo", "acc_excl", "solo", traded=None)

        def _blockers(sid: str) -> list[tuple[str, bool]]:
            return [(b["code"], b["can_settle"]) for b in reg.owner_exit_plan(sid)["blockers"]]

        assert _blockers("s1") == [("unproven_orders", True)]
        assert _blockers("s_solo") == [("unproven_orders", False)]
        with pytest.raises(GatewayError):
            reg.archive_strategy("s_solo", expected_rev=0, expected_run_id=None, actor="op")

        clock.advance(24 * 3600)
        assert _blockers("s1") == [("unproven_orders", True)]
        assert _blockers("s_solo") == []
        assert reg.archive_strategy("s_solo", expected_rev=0, expected_run_id=None, actor="op").state == "ARCHIVED"
    finally:
        app.db.close()
