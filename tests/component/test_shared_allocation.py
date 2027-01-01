"""Shared-Account v2 end-to-end component tests (Batch V2-B2).

Covers:
1. Unified STOCK & CREDIT precheck + enable with initial cash & holdings, 409 stale snapshot,
   422 precheck failures, R_min bounds [11000, 100000], and all ΔL_max edge vectors.
2. 68 pre-existing manual compacts (894,806.98 CNY) on CREDIT: non-zero debt does NOT block enable,
   manual contracts remain completely isolated from s1/s2 ledgers, SLO alert-only.
3. Multi-strategy concurrent MARGIN_BUY(27), SELL_TO_REPAY(31) partial fill + excess alert,
   DIRECT_REPAY(32) admission before NON_TRADE + broker-terminal FILLED reducing fin_debt (never B),
   zero-fill cancel no-op, short-sell 28/29/30 reject, plain BUY/SELL -> 33/34 alias.
4. Runtime maintenance-ratio buy-only guard (blocks 33/27 when A*10000//L < r_min_bp or A/L unknown or stale;
   allows 34/31/32; allows buys when L=0) + live PUT .../allocations/config updating r_min_bp immediately.
5. Alert-only drift, broker reject alert, adjust with debt_delta_e4, disable anytime (only requires zero
   non-terminal orders), re-enable, and unshared CREDIT regression.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_ALLOC_CASH,
    E_CONFLICT,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_RISK_MARGIN_RATIO,
    MSG_ACCOUNT_UPDATE,
    STATUS_CANCELED,
    STATUS_JUNK,
    STATUS_PART_SUCC,
    STATUS_SUCCEEDED,
)
from qmt_gateway.core.allocation import (
    AllocMemberHoldingInit,
    AllocMemberInit,
    PhysicalPosition,
    PhysicalSnapshot,
    run_alloc_precheck,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.credit_snapshot import build_credit_read_snapshot
from qmt_gateway.core.restore import _journaled_alloc_config
from qmt_gateway.core.strategy_registry import AllocConfig, FeeSchedule, StrategyRevConfig
from qmt_gateway.core.takeover import TakeoverConfirmRequest
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import CreditAsset, CreditDebt, ObsKey, Position, StockAsset
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.codec import encode_envelope
from qmt_gateway.protocol.dto import BrokerAccountDTO, BrokerOrderDTO, BrokerTradeDTO
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.web.app import create_app
from tests.helpers.b_series_kit import FakeLink
from tests.helpers.b_series_kit import clock_at as _b_clock_at

pytestmark = pytest.mark.trading_days("20261221", "20261222")

AGENT_TOKEN = "shared_v2_agent_token_0123456789_abcdef_012345"
WEB_TOKEN = "shared_v2_web_token_0123456789_abcdef_01234567"


class _DummyFuture:
    def add_done_callback(self, _cb: Any) -> None:
        return None


class _ScriptedRpc:
    def __init__(self) -> None:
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
        origin: str | None = None,
    ) -> tuple[int, Any]:
        _ = (method, params, timeout_s, deliver_late)
        return (req_id if req_id is not None else self.reserve_req_id()), _DummyFuture()

    async def call(self, method: str, params: dict[str, Any], *, timeout_s: float = 5.0, **_kw: Any) -> Any:
        _ = (method, params, timeout_s)
        return {}

    def fail_all(self, *_args: Any, **_kwargs: Any) -> None:
        return None


def _FakeLink(*, agent_id: str = "htsc-01", link_epoch: int = 1) -> FakeLink:
    return FakeLink(agent_id=agent_id, link_epoch=link_epoch, instance_id="inst-v2", rpc=_ScriptedRpc())


def _clock_at(day: int = 21, hour: int = 10, minute: int = 0) -> FakeClock:
    return _b_clock_at(hour=hour, minute=minute, day=day)


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {WEB_TOKEN}",
        "X-QGW-Confirm": "yes",
        "Origin": "http://127.0.0.1:8080",
    }


def _caller(sid: str, *accs: str) -> CallerContext:
    return CallerContext(
        caller_id=f"strategy:{sid}",
        caller_kind="strategy",
        allowed_accounts=frozenset(accs),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
        takeover_id=f"tk-{sid}",
    )


def _make_v2_env(tmp_path: Path) -> tuple[GatewayApp, FakeClock, GatewayService]:
    clock = _clock_at(21, 10, 0)
    db_path = tmp_path / "gw_v2.db"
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
        "northbound:\n"
        '  gateway_id: "gw-v2"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
    )
    app = GatewayApp(cfg, clock=clock)
    for sid, accs in [
        ("s1", ("acc_credit", "acc_stock")),
        ("s2", ("acc_credit", "acc_stock")),
        ("s_excl", ("acc_credit_excl",)),
    ]:
        app.strategy_registry.create_strategy(
            sid,
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=accs,
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id=f"cr-{sid}",
            actor="op",
            publish=True,
        )
    with UnitOfWork(app.db) as uow:
        uow.execute(
            "INSERT INTO alloc_fee_schedules(fee_ver, params_json, created_us) VALUES(1, ?, ?)",
            (FeeSchedule(fee_ver=1).params_json(), clock.now_us()),
        )
    app.strategy_registry.load_from_db()
    app.agents._links["htsc-01"] = _FakeLink()  # type: ignore[assignment]
    for aid in ("acc_credit", "acc_credit_excl", "acc_stock"):
        app.agents.set_account_state(aid, AccountReadiness.READY, reason="test")
    for sid in ("s1", "s2", "s_excl"):
        app.takeover.on_session_active(sid, f"sess-{sid}")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id=f"sess-{sid}",
                strategy_id=sid,
                session_id=f"sess-{sid}",
                takeover_id=f"tk-{sid}",
            )
        ).accepted is True
    return app, clock, GatewayService(app)


def _make_68_manual_debts() -> list[CreditDebt]:
    """68 pre-existing manual compacts summing to 894,806.98 CNY (8,948,069,800 e4)."""
    # 67 * 130,000,000 + 238,069,800 = 8,710,000,000 + 238,069,800 = 8,948,069,800
    debts: list[CreditDebt] = []
    for i in range(67):
        debts.append(
            CreditDebt(
                compact_id=f"MANUAL-{i + 1:03d}",
                kind="FIN",
                symbol="600519.SH",
                remaining_amount_e4=130_000_000,
                interest_e4=50_000,
                open_date="20260801",
                due_date="20270201",
            )
        )
    debts.append(
        CreditDebt(
            compact_id="MANUAL-068",
            kind="FIN",
            symbol="000001.SZ",
            remaining_amount_e4=238_069_800,
            interest_e4=100_000,
            open_date="20260701",
            due_date="20261225",  # due_soon within 7 days of 20261221
        )
    )
    return debts


def _seed_credit_snapshot(
    app: GatewayApp,
    clock: FakeClock,
    *,
    account_id: str = "acc_credit",
    total_asset_e4: int | None = 30_000_000_000,  # 3,000,000 CNY
    available_cash_e4: int | None = 1_000_000_000,  # 100,000 CNY
    total_debt_e4: int | None = 8_948_069_800,  # 894,806.98 CNY
    fin_debt_e4: int | None = 8_948_069_800,
    slo_debt_e4: int | None = 0,
    fin_quota_available_e4: int | None = 20_000_000_000,  # 2,000,000 CNY
    positions: list[Position] | None = None,
    debts: list[CreditDebt] | None = None,
) -> None:
    now = clock.now_us()
    asset = CreditAsset(
        account_id=account_id,
        account_type="CREDIT",
        total_asset_e4=total_asset_e4,
        available_cash_e4=available_cash_e4,
        frozen_cash_e4=0,
        total_debt_e4=total_debt_e4,
        fin_debt_e4=fin_debt_e4,
        slo_debt_e4=slo_debt_e4,
        fin_quota_available_e4=fin_quota_available_e4,
        available_margin_e4=available_cash_e4,
        maintenance_ratio_bp=(
            (total_asset_e4 * 10_000) // total_debt_e4
            if (total_asset_e4 is not None and total_debt_e4 is not None and total_debt_e4 > 0)
            else 999_999
        ),
        obs_us=now,
    )
    app.cache.set_snapshot_direct(
        account_id,
        asset=asset,
        positions=positions if positions is not None else [],
        debts=debts if debts is not None else [],
        req_start_us=now,
        link_epoch=1,
        instance_id="inst-v2",
    )


def _seed_stock_snapshot(
    app: GatewayApp,
    clock: FakeClock,
    *,
    account_id: str = "acc_stock",
    available_cash_e4: int | None = 5_000_000_000,
    frozen_cash_e4: int | None = 0,
    positions: list[Position] | None = None,
) -> None:
    now = clock.now_us()
    asset = StockAsset(
        account_id=account_id,
        account_type="STOCK",
        total_asset_e4=(available_cash_e4 or 0) + (frozen_cash_e4 or 0),
        available_cash_e4=available_cash_e4,
        frozen_cash_e4=frozen_cash_e4,
        market_value_e4=0,
        obs_us=now,
    )
    app.cache.set_snapshot_direct(
        account_id,
        asset=asset,
        positions=positions if positions is not None else [],
        req_start_us=now,
        link_epoch=1,
        instance_id="inst-v2",
    )


# ---- 1. Pure ΔL_max & precheck edge vectors ----


def test_precheck_delta_l_vectors_and_bounds() -> None:
    phys = PhysicalSnapshot(
        account_id="acc_credit",
        req_start_us=100,
        available_cash_e4=1_000_000_000,
        frozen_cash_e4=0,
        positions={"600519.SH": PhysicalPosition("600519.SH", 1000, 800, cost_price_e4=100_000)},
    )
    # R <= 10000 or R > 100000 rejected
    with pytest.raises(GatewayError) as e_lo:
        run_alloc_precheck(account_type="CREDIT", members=[], phys_snap=phys, r_min_bp=10_000)
    assert e_lo.value.code == E_INVALID_PARAM
    with pytest.raises(GatewayError) as e_hi:
        run_alloc_precheck(account_type="CREDIT", members=[], phys_snap=phys, r_min_bp=100_001)
    assert e_hi.value.code == E_INVALID_PARAM

    # L=0, A=1,000,000 CNY, R=150%, Q=1,500,000 CNY -> ΔL=1,500,000, cap=1,600,000
    snap_l0 = build_credit_read_snapshot(
        "acc_credit",
        asset=CreditAsset(
            account_id="acc_credit",
            account_type="CREDIT",
            total_asset_e4=10_000_000_000,
            available_cash_e4=1_000_000_000,
            total_debt_e4=0,
            fin_quota_available_e4=15_000_000_000,
            obs_us=100,
        ),
    )
    r0 = run_alloc_precheck(
        account_type="CREDIT",
        members=[
            AllocMemberInit(
                sid="s1",
                cash_e4=16_000_000_000,
                holdings=(AllocMemberHoldingInit("600519.SH", 1000, 800),),
            )
        ],
        phys_snap=phys,
        credit_snap=snap_l0,
        r_min_bp=15_000,
    )
    assert r0.ok is True
    assert r0.delta_l_max_e4 == 15_000_000_000
    assert r0.capacity_e4 == 16_000_000_000

    # A/L already below R_min + Q=None + SLO present -> ΔL=0, warnings emitted, holdings overflow fails
    snap_low = build_credit_read_snapshot(
        "acc_credit",
        asset=CreditAsset(
            account_id="acc_credit",
            account_type="CREDIT",
            total_asset_e4=1_400_000_000,
            available_cash_e4=-50_000,  # negative cash -> floored to 0
            total_debt_e4=1_000_000_000,
            slo_debt_e4=10_000,
            fin_quota_available_e4=None,
            obs_us=100,
        ),
    )
    r_low = run_alloc_precheck(
        account_type="CREDIT",
        members=[
            AllocMemberInit(
                sid="s1",
                cash_e4=100,
                holdings=(AllocMemberHoldingInit("600519.SH", 1200, 900),),
            )
        ],
        phys_snap=phys,
        credit_snap=snap_low,
        r_min_bp=15_000,
    )
    assert r_low.ok is False
    assert r_low.delta_l_max_e4 == 0
    assert r_low.capacity_e4 == 0
    assert "SLO_PRESENT" in r_low.warnings
    assert "FIN_QUOTA_UNKNOWN" in r_low.warnings
    assert "MAINT_BELOW_R_MIN" in r_low.warnings
    failed_codes = {it.code for it in r_low.items if not it.ok}
    assert {"HOLDING_TOTAL:600519.SH", "HOLDING_SELLABLE:600519.SH", "CREDIT_CAPACITY"} <= failed_codes


# ---- 2. Unified enable with 68 manual compacts + multi-strategy concurrent 27/31/32 ----


@pytest.mark.asyncio
async def test_enable_with_68_manual_compacts_and_concurrent_multi_strategy_debt(tmp_path: Path) -> None:
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        web_app = create_app(svc, token=WEB_TOKEN)
        transport = httpx.ASGITransport(app=web_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8080") as client:
            # Missing snapshot -> precheck & enable return 409!
            r_no_snap = await client.get("/api/v1/accounts/acc_credit/allocations/precheck", headers=_headers())
            assert r_no_snap.status_code == 409

            # Seed 68 pre-existing manual compacts (894,806.98 CNY) + 100k cash + 3M asset + 1000 sh 600519.SH
            debts68 = _make_68_manual_debts()
            _seed_credit_snapshot(
                app,
                clock,
                positions=[
                    Position(
                        account_id="acc_credit",
                        symbol="600519.SH",
                        total_qty=1000,
                        available_qty=800,
                        cost_price_e4=100_000,
                        obs_us=clock.now_us(),
                    )
                ],
                debts=debts68,
            )

            # Even though available_cash is only 100k, capacity = 100k + ΔL_max (> 2M)!
            # Allocating s1=600k + s2=400k = 1M total budget + initial holdings passes precheck!
            members_payload = [
                {
                    "sid": "s1",
                    "cash_e4": 6_000_000_000,
                    "holdings": [{"symbol": "600519.SH", "qty": 500, "sellable_qty": 400}],
                },
                {
                    "sid": "s2",
                    "cash_e4": 4_000_000_000,
                    "holdings": [{"symbol": "600519.SH", "qty": 500, "sellable_qty": 400}],
                },
            ]
            r_pre = await client.post(
                "/api/v1/accounts/acc_credit/allocations/precheck",
                headers=_headers(),
                json={"members": members_payload, "config": {"credit": {"r_min_bp": 15_000}}},
            )
            assert r_pre.status_code == 200, r_pre.text
            pre = r_pre.json()
            assert pre["ok"] is True
            assert pre["credit_overview"]["fin_compact_count"] == 68
            assert pre["delta_l_max_e4"] > 0

            # Exceeding capacity returns 422 with items
            r_over = await client.post(
                "/api/v1/accounts/acc_credit/allocations/enable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "v2-en-over",
                    "members": [{"sid": "s1", "cash_e4": 999_000_000_000, "holdings": []}],
                    "fee_ver": 1,
                    "config": {"credit": {"r_min_bp": 15_000}},
                },
            )
            assert r_over.status_code == 422

            # Valid unified enable succeeds with 68 manual compacts untouched!
            r_en = await client.post(
                "/api/v1/accounts/acc_credit/allocations/enable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "v2-en-ok",
                    "members": members_payload,
                    "fee_ver": 1,
                    "config": {"credit": {"r_min_bp": 15_000, "warn_bp": 16_000, "due_warn_days": 7}},
                },
            )
            assert r_en.status_code == 200, r_en.text
            assert r_en.json()["state"] == "ACTIVE"

            # Verify strategies see ZERO manual debt (fin_debt_e4 == 0), while account overview sees 68 compacts!
            r_get = await client.get("/api/v1/accounts/acc_credit/allocations", headers=_headers())
            assert r_get.status_code == 200
            jg = r_get.json()
            assert {o["owner"]: (o["cash_e4"], o["fin_debt_e4"]) for o in jg["owners"]} == {
                "s1": (6_000_000_000, 0),
                "s2": (4_000_000_000, 0),
            }
            assert jg["credit"]["account"]["fin_compact_count"] == 68
            assert jg["credit"]["account"]["fin_principal_sum_e4"] == 8_948_069_800
            assert len(jg["credit"]["due_soon_compacts"]) == 1
            assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

        acct = app.router.get("acc_credit")

        # Short-selling (28/29/30) rejected on shared CREDIT
        with pytest.raises(GatewayError) as e_slo:
            app.oms.place_order(
                _caller("s1", "acc_credit"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id="v2-slo-28",
                    account_id="acc_credit",
                    symbol="600519.SH",
                    biz=OrderBiz.SHORT_SELL,
                    price_type=PriceType.LIMIT,
                    price_e4=100_000,
                    qty=100,
                    takeover_id="tk-s1",
                ),
            )
        assert e_slo.value.code == E_INVALID_PARAM

        # Plain BUY maps to COLLATERAL_BUY(33) cleanly
        r_plain = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="v2-plain-buy",
                account_id="acc_credit",
                symbol="000002.SZ",
                biz=OrderBiz.BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-s1",
            ),
        )
        assert r_plain.order.biz is OrderBiz.COLLATERAL_BUY
        assert r_plain.order.reject_code is None

        # CONCURRENT MARGIN_BUY(27) by BOTH s1 AND s2 at the exact same time (NO account-wide lock!)
        r27_s1 = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="v2-27-s1",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,  # 10,000 CNY
                takeover_id="tk-s1",
            ),
        )
        r27_s2 = app.oms.place_order(
            _caller("s2", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s2",
                client_order_id="v2-27-s2",
                account_id="acc_credit",
                symbol="000001.SZ",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=500,  # 5,000 CNY
                takeover_id="tk-s2",
            ),
        )
        assert r27_s1.order.reject_code is None
        assert r27_s2.order.reject_code is None

        # Fill both 27 orders -> independent fin_debt_e4 (s1=10k, s2=5k)
        for o_snap, sys_id, tid, sym, vol, amt in [
            (r27_s1.order, "SYS-27-1", "TR-27-1", "600519.SH", 1000, 10_000.0),
            (r27_s2.order, "SYS-27-2", "TR-27-2", "000001.SZ", 500, 5_000.0),
        ]:
            with UnitOfWork(app.db) as uow:
                app.oms.ingest_order(
                    uow,
                    acct,
                    BrokerOrderDTO(
                        broker_account_id="9990001",
                        order_sys_id=sys_id,
                        exchange="SH" if sym.endswith(".SH") else "SZ",
                        symbol=sym,
                        status=STATUS_SUCCEEDED,
                        traded_volume=vol,
                        traded_amount=amt,
                        broker_op_type=27,
                        remark=o_snap.broker_tag,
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
                        trade_id=tid,
                        order_sys_id=sys_id,
                        exchange="SH" if sym.endswith(".SH") else "SZ",
                        symbol=sym,
                        price=10.0,
                        volume=vol,
                        amount=amt,
                        op_type=27,
                        remark=o_snap.broker_tag,
                    ),
                    source="CALLBACK",
                )

        o_s1 = app.allocation.get_owner("acc_credit", "s1")
        o_s2 = app.allocation.get_owner("acc_credit", "s2")
        assert o_s1 is not None and o_s1.fin_debt_e4 == 100_000_000
        assert o_s2 is not None and o_s2.fin_debt_e4 == 50_000_000

        # SELL_TO_REPAY(31) by s2 selling 400 sh @ 20 CNY = 8,000 CNY (> s2's 5,000 CNY fin_debt)
        # -> partial fill + full fill reduces fin_debt to 0 AND emits ALLOC_REPAY31_EXCESS alert (NO freeze!)
        r31 = app.oms.place_order(
            _caller("s2", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s2",
                client_order_id="v2-31-s2",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.SELL_TO_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=200_000,
                qty=400,
                takeover_id="tk-s2",
            ),
        )
        assert r31.order.reject_code is None
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-31-2",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_PART_SUCC,
                    traded_volume=100,
                    traded_amount=2_000.0,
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
                    trade_id="TR-31-2A",
                    order_sys_id="SYS-31-2",
                    exchange="SH",
                    symbol="600519.SH",
                    price=20.0,
                    volume=100,
                    amount=2_000.0,
                    op_type=31,
                    remark=r31.order.broker_tag,
                ),
                source="CALLBACK",
            )
        o_s2_mid = app.allocation.get_owner("acc_credit", "s2")
        assert o_s2_mid is not None and 0 < o_s2_mid.fin_debt_e4 < 50_000_000

        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-31-2",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=400,
                    traded_amount=8_000.0,
                    broker_op_type=31,
                    remark=r31.order.broker_tag,
                ),
                ObsKey(1, 4, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-31-2B",
                    order_sys_id="SYS-31-2",
                    exchange="SH",
                    symbol="600519.SH",
                    price=20.0,
                    volume=300,
                    amount=6_000.0,
                    op_type=31,
                    remark=r31.order.broker_tag,
                ),
                source="CALLBACK",
            )
        o_s2_end = app.allocation.get_owner("acc_credit", "s2")
        assert o_s2_end is not None and o_s2_end.fin_debt_e4 == 0
        assert any(a.code == "ALLOC_REPAY31_EXCESS" for a in app.alerts.recent(30))

        # Now s2 has fin_debt_e4 == 0 -> another SELL_TO_REPAY(31) rejected (prompting 34)
        r31_zero = app.oms.place_order(
            _caller("s2", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s2",
                client_order_id="v2-31-s2-zero",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.SELL_TO_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-s2",
            ),
        )
        assert r31_zero.order.state is OrderState.REJECTED
        assert r31_zero.order.reject_code == E_INVALID_PARAM

        # DIRECT_REPAY(32) by s1: admission before NON_TRADE checks 0 < amt <= fin_debt - pending_32
        cash_before_32 = app.allocation.get_owner("acc_credit", "s1").cash_e4  # type: ignore[union-attr]
        r32_a = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="v2-32-s1-a",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=60_000_000,  # 6,000 CNY
                takeover_id="tk-s1",
            ),
        )
        assert r32_a.order.reject_code is None
        # Second concurrent 32 for 5,000 CNY exceeds remaining repayable 10k - 6k = 4k -> REJECTED!
        r32_over = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="v2-32-s1-over",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=50_000_000,
                takeover_id="tk-s1",
            ),
        )
        assert r32_over.order.state is OrderState.REJECTED
        assert r32_over.order.reject_code == E_ALLOC_CASH

        # Broker-terminal FILLED for r32_a (NO BrokerTradeDTO!) -> reduces fin_debt_e4 by 60M, NEVER touches cash_e4!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-32-A",
                    exchange="NA",
                    symbol="",
                    status=STATUS_SUCCEEDED,
                    traded_volume=0,
                    traded_amount=6_000.0,
                    broker_op_type=32,
                    remark=r32_a.order.broker_tag,
                ),
                ObsKey(1, 5, 0),
                source="CALLBACK",
            )
        o_s1_after = app.allocation.get_owner("acc_credit", "s1")
        assert o_s1_after is not None
        assert o_s1_after.fin_debt_e4 == 40_000_000
        assert o_s1_after.cash_e4 == cash_before_32

        # Zero-fill cancel of a 32 order -> pure no-op on fin_debt_e4!
        r32_can = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="v2-32-s1-can",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=20_000_000,
                takeover_id="tk-s1",
            ),
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-32-C",
                    exchange="NA",
                    symbol="",
                    status=STATUS_CANCELED,
                    traded_volume=0,
                    traded_amount=0.0,
                    broker_op_type=32,
                    remark=r32_can.order.broker_tag,
                ),
                ObsKey(1, 6, 0),
                source="CALLBACK",
            )
        assert app.allocation.get_owner("acc_credit", "s1").fin_debt_e4 == 40_000_000  # type: ignore[union-attr]
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app.db.close()


# ---- 3. Maint buy-only guard, stale/unknown buy-reject, live config update, alerts & disable anytime ----


@pytest.mark.asyncio
async def test_maint_buy_only_guard_live_config_update_alerts_and_disable_anytime(tmp_path: Path) -> None:
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        # Seed CREDIT snapshot with A=2.0M, L=1.0M (maint=200%), 1000 sh 600519.SH
        _seed_credit_snapshot(
            app,
            clock,
            total_asset_e4=20_000_000_000,
            available_cash_e4=5_000_000_000,
            total_debt_e4=10_000_000_000,
            fin_debt_e4=10_000_000_000,
            positions=[
                Position(
                    account_id="acc_credit",
                    symbol="600519.SH",
                    total_qty=1000,
                    available_qty=1000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                )
            ],
        )
        svc.alloc_lifecycle_web(
            "acc_credit",
            op="enable",
            payload={
                "request_id": "en-m1",
                "members": [
                    {
                        "sid": "s1",
                        "cash_e4": 2_000_000_000,
                        "holdings": [{"symbol": "600519.SH", "qty": 500, "sellable_qty": 500}],
                    },
                    {"sid": "s2", "cash_e4": 1_000_000_000, "holdings": []},
                ],
                "fee_ver": 1,
                "config": {"credit": {"r_min_bp": 15_000, "warn_bp": 16_000, "due_warn_days": 7}},
            },
            actor="op",
        )
        # Seed 50k fin_debt_e4 on s1 via ADJUST with debt_delta_e4
        await svc.alloc_adjust_web(
            "acc_credit",
            payload={
                "request_id": "adj-debt-1",
                "owner": "s1",
                "debt_delta_e4": 500_000_000,
                "note": "seed logical debt",
            },
            actor="op",
        )
        assert app.allocation.get_owner("acc_credit", "s1").fin_debt_e4 == 500_000_000  # type: ignore[union-attr]

        # Drop maint ratio to 140% (A=1.4M, L=1.0M < r_min=150%):
        # 33 & 27 MUST be blocked (E_RISK_MARGIN_RATIO), while 34, 31 & 32 MUST be ALLOWED!
        _seed_credit_snapshot(
            app,
            clock,
            total_asset_e4=14_000_000_000,
            available_cash_e4=5_000_000_000,
            total_debt_e4=10_000_000_000,
            fin_debt_e4=10_000_000_000,
            positions=[
                Position(
                    account_id="acc_credit",
                    symbol="600519.SH",
                    total_qty=1000,
                    available_qty=1000,
                    cost_price_e4=100_000,
                    obs_us=clock.now_us(),
                )
            ],
        )
        for cid, biz in [("m-33", OrderBiz.COLLATERAL_BUY), ("m-27", OrderBiz.MARGIN_BUY)]:
            rb = app.oms.place_order(
                _caller("s1", "acc_credit"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id=cid,
                    account_id="acc_credit",
                    symbol="600519.SH",
                    biz=biz,
                    price_type=PriceType.LIMIT,
                    price_e4=100_000,
                    qty=100,
                    takeover_id="tk-s1",
                ),
            )
            assert rb.order.state is OrderState.REJECTED
            assert rb.order.reject_code == E_RISK_MARGIN_RATIO

        for cid, biz, kw in [
            ("m-34", OrderBiz.COLLATERAL_SELL, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("m-31", OrderBiz.SELL_TO_REPAY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("m-32", OrderBiz.DIRECT_REPAY, {"symbol": "", "amount_e4": 10_000_000}),
        ]:
            rs = app.oms.place_order(
                _caller("s1", "acc_credit"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id=cid,
                    account_id="acc_credit",
                    biz=biz,
                    price_type=PriceType.LIMIT,
                    takeover_id="tk-s1",
                    **kw,
                ),
            )
            assert rs.order.reject_code is None

        # Cancel those 3 open orders so disable can run later
        acct = app.router.get("acc_credit")
        for uid, o in list(app.oms.orders.items()):
            if not o.is_terminal:
                with UnitOfWork(app.db) as uow:
                    app.oms.ingest_order(
                        uow,
                        acct,
                        BrokerOrderDTO(
                            broker_account_id="9990001",
                            order_sys_id=f"CAN-{uid}",
                            exchange="SH" if o.symbol else "NA",
                            symbol=o.symbol,
                            status=STATUS_CANCELED,
                            traded_volume=0,
                            remark=o.broker_tag,
                        ),
                        ObsKey(1, 10 + uid, 0),
                        source="CALLBACK",
                    )

        # Live PUT .../allocations/config lowers r_min_bp from 15000 -> 13000 -> 140% buy IMMEDIATELY allowed!
        svc.update_alloc_config_web(
            "acc_credit",
            alloc_cfg={"credit": {"r_min_bp": 13_000, "warn_bp": 14_000, "due_warn_days": 5}},
            fee_ver=1,
            expected_alloc_config_rev=1,
            request_id="cfg-upd-1",
            actor="op",
        )
        r_ok_buy = app.oms.place_order(
            _caller("s2", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s2",
                client_order_id="m-buy-after-cfg",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-s2",
            ),
        )
        assert r_ok_buy.order.reject_code is None

        # Broker reject on s2 emits ALLOC_BROKER_REJECT alert ONLY (does NOT freeze s1!)
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="REJ-1",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_JUNK,
                    traded_volume=0,
                    cancel_info="insufficient margin",
                    remark=r_ok_buy.order.broker_tag,
                ),
                ObsKey(1, 50, 0),
                source="CALLBACK",
            )
        assert any(a.code == "ALLOC_BROKER_REJECT" for a in app.alerts.recent(30))

        # Stale snapshot -> buy rejected (E_RISK_MARGIN_RATIO); unknown A/L -> buy rejected; L=0 -> buy allowed!
        clock.advance(500.0)  # > snapshot_max_age_s (180s)
        r_stale = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="m-stale-buy",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-s1",
            ),
        )
        assert r_stale.order.state is OrderState.REJECTED
        assert r_stale.order.reject_code == E_RISK_MARGIN_RATIO

        _seed_credit_snapshot(app, clock, total_asset_e4=None, total_debt_e4=10_000_000_000)
        r_unk = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="m-unk-buy",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-s1",
            ),
        )
        assert r_unk.order.state is OrderState.REJECTED
        assert r_unk.order.reject_code == E_RISK_MARGIN_RATIO

        # L == 0 -> buy allowed!
        _seed_credit_snapshot(app, clock, total_asset_e4=5_000_000_000, total_debt_e4=0, fin_debt_e4=0)
        r_l0 = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="m-l0-buy",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-s1",
            ),
        )
        assert r_l0.order.reject_code is None
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="CAN-L0",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_CANCELED,
                    traded_volume=0,
                    remark=r_l0.order.broker_tag,
                ),
                ObsKey(1, 60, 0),
                source="CALLBACK",
            )

        # Disable ANYTIME even while s1 & s2 are ACTIVE with cash, holdings, and fin_debt > 0!
        mv = app.strategy_registry.generation.alloc_accounts["acc_credit"].members_version
        dis = svc.alloc_lifecycle_web(
            "acc_credit",
            op="disable",
            payload={"request_id": "dis-anytime", "expected_members_version": mv, "confirm_traders": []},
            actor="op",
        )
        assert dis["state"] == "DISABLED"
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

        # Unshared CREDIT account regression: completely unaffected by shared CREDIT lifecycle!
        _seed_credit_snapshot(
            app,
            clock,
            account_id="acc_credit_excl",
            total_asset_e4=1_000_000_000,
            available_cash_e4=500_000_000,
            total_debt_e4=0,
            fin_debt_e4=0,
        )
        r_excl = app.oms.place_order(
            _caller("s_excl", "acc_credit_excl"),
            PlaceOrderCmd(
                strategy_id="s_excl",
                client_order_id="excl-27",
                account_id="acc_credit_excl",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-s_excl",
            ),
        )
        assert r_excl.order.reject_code is None
        assert app.oms.orders[r_excl.order.order_uid].fee_ver is None
    finally:
        app.db.close()


@pytest.mark.asyncio
async def test_decoupled_zero_member_enable_and_atomic_create_strategy_stock_and_credit(tmp_path: Path) -> None:
    """0-member STOCK/CREDIT enable + atomic POST /api/v1/strategies initial_allocations, 422 rollback, zero join."""
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        # Seed STOCK snapshot: available=500,000 CNY (5,000,000,000 e4), 600519.SH qty=1000 / avail=800
        _seed_stock_snapshot(
            app,
            clock,
            account_id="acc_stock",
            available_cash_e4=5_000_000_000,
            positions=[
                Position(
                    account_id="acc_stock",
                    symbol="600519.SH",
                    total_qty=1000,
                    available_qty=800,
                    cost_price_e4=1_500_000,
                    obs_us=clock.now_us(),
                )
            ],
        )
        # Seed CREDIT snapshot: available=100k (1e9), asset=3M (3e10), debt=1.5M (1.5e10), r_min=150%
        # -> ΔL_max = (3e10*10000 - 15000*1.5e10)//5000 = 1.5e10, capped by fin_quota=1e10 -> capacity = 1.1e10
        _seed_credit_snapshot(
            app,
            clock,
            account_id="acc_credit",
            available_cash_e4=1_000_000_000,
            total_asset_e4=30_000_000_000,
            total_debt_e4=15_000_000_000,
            fin_debt_e4=15_000_000_000,
            fin_quota_available_e4=10_000_000_000,
            positions=[
                Position(
                    account_id="acc_credit",
                    symbol="000001.SZ",
                    total_qty=600,
                    available_qty=600,
                    cost_price_e4=120_000,
                    obs_us=clock.now_us(),
                )
            ],
        )

        web_app = create_app(svc, token=WEB_TOKEN)
        transport = httpx.ASGITransport(app=web_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8080") as client:
            # 1. Precheck & Enable STOCK with 0 members
            r_pre_s = await client.post(
                "/api/v1/accounts/acc_stock/allocations/precheck",
                headers=_headers(),
                json={"members": []},
            )
            assert r_pre_s.status_code == 200
            assert r_pre_s.json()["ok"] is True
            assert r_pre_s.json()["capacity_e4"] == 5_000_000_000

            r_en_s = await client.post(
                "/api/v1/accounts/acc_stock/allocations/enable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_stock",
                    "request_id": "en-stock-zero",
                    "owners": [],
                    "members": [],
                    "fee_ver": 1,
                    "actor": "op",
                },
            )
            assert r_en_s.status_code == 200
            assert r_en_s.json()["state"] == "ACTIVE"
            assert app.allocation.list_owners("acc_stock") == []
            assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

            # 2. Precheck & Enable CREDIT with 0 members
            r_pre_c = await client.post(
                "/api/v1/accounts/acc_credit/allocations/precheck",
                headers=_headers(),
                json={"members": [], "config": {"credit": {"r_min_bp": 15_000, "warn_bp": 16_000, "due_warn_days": 7}}},
            )
            assert r_pre_c.status_code == 200
            assert r_pre_c.json()["ok"] is True
            assert r_pre_c.json()["capacity_e4"] == 11_000_000_000

            r_en_c = await client.post(
                "/api/v1/accounts/acc_credit/allocations/enable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "en-credit-zero",
                    "owners": [],
                    "members": [],
                    "fee_ver": 1,
                    "config": {"credit": {"r_min_bp": 15_000, "warn_bp": 16_000, "due_warn_days": 7}},
                    "actor": "op",
                },
            )
            assert r_en_c.status_code == 200
            assert r_en_c.json()["state"] == "ACTIVE"
            assert app.allocation.list_owners("acc_credit") == []
            assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

            # 3. Atomic create_strategy + publish on ACTIVE STOCK with initial cash & holdings
            mv_s_before = app.strategy_registry.generation.alloc_accounts["acc_stock"].members_version
            r_cs1 = await client.post(
                "/api/v1/strategies",
                headers=_headers(),
                json={
                    "sid": "s_stock_1",
                    "display_name": "普通股策略一",
                    "publish": True,
                    "request_id": "cs-stock-1",
                    "actor": "op",
                    "config": {
                        "kind": "unmanaged_sdk",
                        "allowed_accounts": ["acc_stock"],
                        "can_trade": True,
                        "cancel_on_disconnect": True,
                        "takeover_required": True,
                        "duplicate_session": "reject",
                    },
                    "initial_allocations": [
                        {
                            "account_id": "acc_stock",
                            "cash_e4": 3_000_000_000,
                            "holdings": [{"symbol": "600519.SH", "qty": 400, "sellable_qty": 300}],
                        }
                    ],
                },
            )
            assert r_cs1.status_code == 201, r_cs1.text
            assert r_cs1.json()["effective_rev"] == 1
            assert app.strategy_registry.generation.alloc_accounts["acc_stock"].members_version == mv_s_before + 1
            own_s1 = app.allocation.get_owner("acc_stock", "s_stock_1")
            assert own_s1 is not None and own_s1.state == "ACTIVE" and own_s1.cash_e4 == 3_000_000_000
            pos_s1 = app.allocation.get_pos("acc_stock", "s_stock_1", "600519.SH")
            assert pos_s1 is not None and pos_s1.total_qty == 400 and pos_s1.sellable_qty == 300
            assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

            # 4. Precheck on ACTIVE STOCK deducts existing member's claims & holdings
            r_pre_s2 = await client.post(
                "/api/v1/accounts/acc_stock/allocations/precheck",
                headers=_headers(),
                json={
                    "members": [
                        {
                            "sid": "s_stock_2",
                            "cash_e4": 2_000_000_000,
                            "holdings": [{"symbol": "600519.SH", "qty": 600, "sellable_qty": 500}],
                        }
                    ]
                },
            )
            assert r_pre_s2.status_code == 200
            body_pre_s2 = r_pre_s2.json()
            assert body_pre_s2["ok"] is True
            assert body_pre_s2["existing_claimed_cash_e4"] == 3_000_000_000
            assert body_pre_s2["remaining_capacity_e4"] == 2_000_000_000
            assert body_pre_s2["broker_positions"][0]["remaining_total_qty"] == 600
            assert body_pre_s2["broker_positions"][0]["remaining_available_qty"] == 500

            # 5. Over-capacity STOCK create_strategy -> 422 & ZERO orphan strategy or ledger mutation!
            r_over_s = await client.post(
                "/api/v1/strategies",
                headers=_headers(),
                json={
                    "sid": "s_stock_over",
                    "publish": True,
                    "request_id": "cs-stock-over",
                    "actor": "op",
                    "config": {
                        "kind": "unmanaged_sdk",
                        "allowed_accounts": ["acc_stock"],
                        "can_trade": True,
                        "cancel_on_disconnect": True,
                        "takeover_required": True,
                        "duplicate_session": "reject",
                    },
                    "initial_allocations": [{"account_id": "acc_stock", "cash_e4": 2_000_000_001, "holdings": []}],
                },
            )
            assert r_over_s.status_code == 422
            assert "s_stock_over" not in app.strategy_registry.generation.strategies
            assert (
                app.db.conn.execute("SELECT 1 FROM strategy_configs WHERE sid = 's_stock_over'").fetchone() is None
            )
            assert app.allocation.get_owner("acc_stock", "s_stock_over") is None

            # 6. Over-holdings STOCK create_strategy -> 422 & ZERO orphan strategy!
            r_over_h = await client.post(
                "/api/v1/strategies",
                headers=_headers(),
                json={
                    "sid": "s_stock_over_h",
                    "publish": True,
                    "request_id": "cs-stock-over-h",
                    "actor": "op",
                    "config": {
                        "kind": "unmanaged_sdk",
                        "allowed_accounts": ["acc_stock"],
                        "can_trade": True,
                        "cancel_on_disconnect": True,
                        "takeover_required": True,
                        "duplicate_session": "reject",
                    },
                    "initial_allocations": [
                        {
                            "account_id": "acc_stock",
                            "cash_e4": 0,
                            "holdings": [{"symbol": "600519.SH", "qty": 601, "sellable_qty": 500}],
                        }
                    ],
                },
            )
            assert r_over_h.status_code == 422
            assert "s_stock_over_h" not in app.strategy_registry.generation.strategies

            # 7. Atomic create_strategy + publish on ACTIVE CREDIT: cash > available (1e9) within capacity (1.1e10)
            r_cc1 = await client.post(
                "/api/v1/strategies",
                headers=_headers(),
                json={
                    "sid": "s_credit_1",
                    "display_name": "两融策略一",
                    "publish": True,
                    "request_id": "cs-credit-1",
                    "actor": "op",
                    "config": {
                        "kind": "unmanaged_sdk",
                        "allowed_accounts": ["acc_credit"],
                        "can_trade": True,
                        "cancel_on_disconnect": True,
                        "takeover_required": True,
                        "duplicate_session": "reject",
                    },
                    "initial_allocations": [
                        {
                            "account_id": "acc_credit",
                            "cash_e4": 6_000_000_000,  # 600k > 100k available cash, within 1.1M capacity
                            "holdings": [{"symbol": "000001.SZ", "qty": 200, "sellable_qty": 200}],
                        }
                    ],
                },
            )
            assert r_cc1.status_code == 201, r_cc1.text
            own_c1 = app.allocation.get_owner("acc_credit", "s_credit_1")
            assert own_c1 is not None and own_c1.cash_e4 == 6_000_000_000
            pos_c1 = app.allocation.get_pos("acc_credit", "s_credit_1", "000001.SZ")
            assert pos_c1 is not None and pos_c1.total_qty == 200
            assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

            # 8. Second CREDIT strategy over remaining capacity (6e9 + 5e9 + 1 > 1.1e10) -> 422 & zero orphan
            r_cc_over = await client.post(
                "/api/v1/strategies",
                headers=_headers(),
                json={
                    "sid": "s_credit_over",
                    "publish": True,
                    "request_id": "cs-credit-over",
                    "actor": "op",
                    "config": {
                        "kind": "unmanaged_sdk",
                        "allowed_accounts": ["acc_credit"],
                        "can_trade": True,
                        "cancel_on_disconnect": True,
                        "takeover_required": True,
                        "duplicate_session": "reject",
                    },
                    "initial_allocations": [{"account_id": "acc_credit", "cash_e4": 5_000_000_001, "holdings": []}],
                },
            )
            assert r_cc_over.status_code == 422
            assert "s_credit_over" not in app.strategy_registry.generation.strategies
            assert app.allocation.get_owner("acc_credit", "s_credit_over") is None

            # 9. Exact remaining CREDIT capacity (5e9) succeeds!
            r_cc2 = await client.post(
                "/api/v1/strategies",
                headers=_headers(),
                json={
                    "sid": "s_credit_2",
                    "publish": True,
                    "request_id": "cs-credit-2",
                    "actor": "op",
                    "config": {
                        "kind": "unmanaged_sdk",
                        "allowed_accounts": ["acc_credit"],
                        "can_trade": True,
                        "cancel_on_disconnect": True,
                        "takeover_required": True,
                        "duplicate_session": "reject",
                    },
                    "initial_allocations": [{"account_id": "acc_credit", "cash_e4": 5_000_000_000, "holdings": []}],
                },
            )
            assert r_cc2.status_code == 201, r_cc2.text
            assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

            # 10. Zero-cash / no-holdings member join skips broker snapshot freshness check!
            clock.advance(500.0)  # expire snapshots
            r_zero_join = await client.post(
                "/api/v1/strategies",
                headers=_headers(),
                json={
                    "sid": "s_stock_zero",
                    "publish": True,
                    "request_id": "cs-stock-zero",
                    "actor": "op",
                    "config": {
                        "kind": "unmanaged_sdk",
                        "allowed_accounts": ["acc_stock"],
                        "can_trade": True,
                        "cancel_on_disconnect": True,
                        "takeover_required": True,
                        "duplicate_session": "reject",
                    },
                    "initial_allocations": [{"account_id": "acc_stock", "cash_e4": 0, "holdings": []}],
                },
            )
            assert r_zero_join.status_code == 201, r_zero_join.text
            own_z = app.allocation.get_owner("acc_stock", "s_stock_zero")
            assert own_z is not None and own_z.state == "ACTIVE" and own_z.cash_e4 == 0
            assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app.db.close()


def test_restore_redo_create_strategy_with_initial_allocations_idempotent(tmp_path: Path) -> None:
    """RestoreManager REDO of op='create_strategy' replays initial_allocations atomically and idempotently."""
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        # Enable acc_stock with 0 members first
        svc.alloc_lifecycle_web(
            "acc_stock",
            op="enable",
            payload={"request_id": "en-redo-s", "owners": [], "fee_ver": 1},
            actor="op",
        )
        mv_before = app.strategy_registry.generation.alloc_accounts["acc_stock"].members_version

        # Simulate pending restore batch with an unapplied create_strategy OP carrying initial_allocations
        batch_id = "restore-batch-create-alloc"
        req_id = "req-create-redo-1"
        op_params = {
            "sid": "s_redo_1",
            "display_name": "恢复策略",
            "publish": True,
            "config": StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_stock",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                duplicate_session="reject",
            ).to_dict(),
            "initial_allocations": [
                {
                    "account_id": "acc_stock",
                    "cash_e4": 1_250_000_000,
                    "holdings": [
                        {"symbol": "600519.SH", "qty": 300, "sellable_qty": 200, "cost_e4": 450_000_000}
                    ],
                }
            ],
        }
        now_us = clock.now_us()
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT INTO meta(key, value) VALUES('restore_pending', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (batch_id,),
            )
            uow.execute(
                "INSERT INTO meta(key, value) VALUES('restore_target_global', ?) "
                "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                (json.dumps({"batch_id": batch_id, "paused": False}),),
            )
            uow.execute(
                "INSERT INTO restore_items(batch_id, kind, item_key, ord, state, detail_json, updated_us) "
                "VALUES(?, 'OP', ?, 1, 'OPEN', ?, ?)",
                (
                    batch_id,
                    req_id,
                    json.dumps({"request_id": req_id, "op": "create_strategy", "params": op_params}),
                    now_us,
                ),
            )

        res1 = app.restore.resolve_item(f"OP:{req_id}", action="REDO", actor="op", batch_id=batch_id)
        assert res1["state"] == "REDONE"
        assert "s_redo_1" in app.strategy_registry.generation.strategies
        assert app.strategy_registry.generation.alloc_accounts["acc_stock"].members_version == mv_before + 1
        own = app.allocation.get_owner("acc_stock", "s_redo_1")
        assert own is not None and own.state == "ACTIVE" and own.cash_e4 == 1_250_000_000
        pos = app.allocation.get_pos("acc_stock", "s_redo_1", "600519.SH")
        assert pos is not None and pos.total_qty == 300 and pos.sellable_qty == 200 and pos.cost_e4 == 450_000_000
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True

        # Re-open item & replay REDO again -> idempotent hit on alloc_requests, balances NEVER doubled!
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "UPDATE restore_items SET state = 'OPEN' WHERE batch_id = ? AND kind = 'OP' AND item_key = ?",
                (batch_id, req_id),
            )
        res2 = app.restore.resolve_item(f"OP:{req_id}", action="REDO", actor="op", batch_id=batch_id)
        assert res2["state"] == "REDONE"
        assert res2.get("already_applied") is True
        own_after = app.allocation.get_owner("acc_stock", "s_redo_1")
        assert own_after is not None and own_after.cash_e4 == 1_250_000_000
        pos_after = app.allocation.get_pos("acc_stock", "s_redo_1", "600519.SH")
        assert pos_after is not None and pos_after.total_qty == 300
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app.db.close()


@pytest.mark.asyncio
async def test_enable_fee_ver_matrix_rollback_and_credit_direct_repay_fee(tmp_path: Path) -> None:
    """Cover all 5 enable fee_ver combinations, rollback with zero leftover rev, and CREDIT DIRECT_REPAY fee."""
    custom_tiers = {
        "stock": {"commission_ppm": 150, "min_commission_e4": 50_000, "stamp_duty_ppm": 500, "transfer_fee_ppm": 10},
        "fund": {"commission_ppm": 50, "min_commission_e4": 0, "stamp_duty_ppm": 0, "transfer_fee_ppm": 0},
        "bond": {"commission_ppm": 50, "min_commission_e4": 1_000, "stamp_duty_ppm": 0, "transfer_fee_ppm": 0},
    }

    for idx, (preconfig, mode) in enumerate(
        [
            (False, "none"),
            (True, "none"),
            (False, "legacy"),
            (True, "matching"),
            (True, "mismatch"),
        ],
        start=1,
    ):
        app_i, clock_i, _svc_i = _make_v2_env(tmp_path / f"case_{idx}")
        try:
            reg = app_i.strategy_registry
            fs_other = reg.get_or_create_fee_schedule(commission_ppm=180)
            pre_snap = None
            if preconfig:
                pre_snap = reg.update_account_fees(
                    "acc_stock", tiers=custom_tiers, expected_rev=0, request_id=f"pre-{idx}", actor="op"
                )
            if mode == "none":
                req_fv = None
            elif mode == "legacy":
                req_fv = fs_other.fee_ver
            elif mode == "matching":
                assert pre_snap is not None
                req_fv = pre_snap.stock_fee_ver
            else:
                req_fv = fs_other.fee_ver

            if mode == "mismatch":
                with pytest.raises(GatewayError) as exc:
                    reg.enable_allocation(
                        "acc_stock",
                        owners=["s1"],
                        alloc_cfg=AllocConfig(),
                        fee_ver=req_fv,
                        account_day=clock_i.trading_day(),
                        request_id=f"en-{idx}",
                        actor="op",
                    )
                assert exc.value.code == E_CONFLICT and exc.value.data == {"reason": "fee_ver_deprecated"}
            else:
                aa = reg.enable_allocation(
                    "acc_stock",
                    owners=["s1"],
                    alloc_cfg=AllocConfig(),
                    fee_ver=req_fv,
                    account_day=clock_i.trading_day(),
                    request_id=f"en-{idx}",
                    actor="op",
                )
                assert aa.fees is not None
                if mode == "none" and not preconfig:
                    assert aa.fees.source == "DEFAULT" and aa.fees.stock_fee_ver != aa.fees.fund_fee_ver
                elif mode == "legacy":
                    assert aa.fees.source == "LEGACY"
                    assert aa.fees.stock_fee_ver == aa.fees.fund_fee_ver == aa.fees.bond_fee_ver == req_fv
                else:
                    assert pre_snap is not None
                    assert aa.fees.rev == pre_snap.rev and aa.fees.source == "OPERATOR"
        finally:
            app_i.db.close()

    # Dangling fee_ver -> E_NOT_FOUND; rollback on enable failure leaves ZERO account_fee_revs; CREDIT DIRECT_REPAY
    app, clock, svc = _make_v2_env(tmp_path / "rb_credit")
    try:
        reg = app.strategy_registry
        with pytest.raises(GatewayError) as e_nf:
            reg.enable_allocation(
                "acc_stock",
                owners=["s1"],
                alloc_cfg=AllocConfig(),
                fee_ver=9999,
                account_day=clock.trading_day(),
                request_id="en-dangling",
                actor="op",
            )
        assert e_nf.value.code == E_NOT_FOUND

        with pytest.raises(GatewayError):
            reg.enable_allocation(
                "acc_stock",
                owners=["missing_owner"],
                alloc_cfg=AllocConfig(),
                account_day=clock.trading_day(),
                request_id="en-fail-rb",
                actor="op",
            )
        cnt = int(
            app.db.conn.execute("SELECT COUNT(*) FROM account_fee_revs WHERE account_id = 'acc_stock'").fetchone()[0]
        )
        assert cnt == 0

        # CREDIT DIRECT_REPAY: empty symbol resolves to stock_fee_ver, fee_e4 == 0, self-audit passes
        _seed_credit_snapshot(
            app,
            clock,
            account_id="acc_credit",
            available_cash_e4=1_000_000_000,
            total_asset_e4=30_000_000_000,
            total_debt_e4=15_000_000_000,
            fin_debt_e4=15_000_000_000,
        )
        c_snap = reg.update_account_fees(
            "acc_credit", tiers=custom_tiers, expected_rev=0, request_id="c-fee-1", actor="op"
        )
        assert c_snap.stock_fee_ver != c_snap.fund_fee_ver
        en_c = svc.alloc_lifecycle_web(
            "acc_credit",
            op="enable",
            payload={"request_id": "en-c-repay", "owners": ["s1"]},
            actor="op",
        )
        assert en_c["fees"] == {"rev": 1, "source": "OPERATOR"}
        app.allocation.adjust_ledger(
            "acc_credit",
            owner="s1",
            debt_delta_e4=500_000_000,
            request_id="seed-debt",
            actor="op",
            note="seed fin debt",
            snap=app.cache.build_physical_snapshot("acc_credit"),
            has_open_orders=False,
        )
        r32 = app.oms.place_order(
            _caller("s1", "acc_credit"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="dr-32-1",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=0,
                qty=None,
                amount_e4=200_000_000,
                takeover_id="tk-s1",
            ),
        )
        assert r32.order.reject_code is None
        o32 = app.oms.orders[r32.order.order_uid]
        assert o32.fee_ver == c_snap.stock_fee_ver
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                app.router.get("acc_credit"),
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="DR-1",
                    exchange="NA",
                    symbol="",
                    status=STATUS_SUCCEEDED,
                    traded_volume=0,
                    remark=o32.broker_tag,
                ),
                ObsKey(1, 50, 0),
                source="CALLBACK",
            )
        fee_32 = int(
            app.db.conn.execute(
                "SELECT fee_e4 FROM alloc_order_posted WHERE order_uid = ?", (o32.order_uid,)
            ).fetchone()[0]
        )
        assert fee_32 == 0
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app.db.close()



async def test_new_shared_accounts_default_to_reject_crossable_without_loosening_existing_ones(tmp_path: Path) -> None:
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        _seed_stock_snapshot(app, clock, account_id="acc_stock", available_cash_e4=5_000_000_000, positions=[])

        def _config() -> AllocConfig:
            return app.strategy_registry.generation.alloc_accounts["acc_stock"].config

        svc.alloc_lifecycle_web("acc_stock", op="enable", payload={"request_id": "en"}, actor="op")
        assert _config().self_trade == "reject_crossable"

        for i, change in enumerate(({"self_trade": "reject_any"}, {"drift_confirm_runs": 3})):
            svc.update_alloc_config_web(
                "acc_stock", alloc_cfg=change, expected_alloc_config_rev=i + 1, request_id=f"upd-{i}", actor="op"
            )
            assert _config().self_trade == "reject_any", "an update that does not name self_trade must keep it"
        assert _config().drift_confirm_runs == 3

        # Rows and journal entries written before the key existed ran with the stricter rule.
        assert AllocConfig.from_json('{"schema":1}').self_trade == "reject_any"
        assert _journaled_alloc_config({"drift_confirm_runs": 3}).self_trade == "reject_any"
    finally:
        app.db.close()


async def test_symbol_change_needs_confirmation_and_reports_what_is_left_behind(tmp_path: Path) -> None:
    app, clock, svc = _make_v2_env(tmp_path)

    def _pos(account: str, symbol: str, qty: int) -> Position:
        return Position(
            account_id=account,
            symbol=symbol,
            total_qty=qty,
            available_qty=qty,
            cost_price_e4=100_000,
            obs_us=clock.now_us(),
        )

    def _config(account: str, symbol: str, **extra: Any) -> dict[str, Any]:
        return {
            "kind": "managed",
            "mode": "live",
            "entry": "strategies.grid:GridStrategy",
            "allowed_accounts": [account],
            "can_trade": True,
            "cancel_on_disconnect": True,
            "takeover_required": True,
            "params": {"account": account, "symbol": symbol, "capital_yuan": 60_000, "base_mode": "buy"},
            **extra,
        }

    try:
        _seed_stock_snapshot(
            app,
            clock,
            account_id="acc_stock",
            available_cash_e4=5_000_000_000,
            positions=[_pos("acc_stock", "600519.SH", 1000)],
        )
        transport = httpx.ASGITransport(app=create_app(svc, token=WEB_TOKEN))
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8080") as client:

            async def _save(sid: str, rev: int, cfg: dict[str, Any], confirm: str | None = None) -> httpx.Response:
                body = {"config": cfg, "expected_config_rev": rev, "confirm_sid": confirm}
                return await client.put(f"/api/v1/strategies/{sid}/config", headers=_headers(), json=body)

            async def _rollback(sid: str, to: int, rev: int, confirm: str | None = None) -> httpx.Response:
                body = {"from_rev": to, "expected_config_rev": rev, "confirm_sid": confirm}
                return await client.post(
                    f"/api/v1/strategies/{sid}/config/rollback", headers=_headers(), json=body
                )

            enabled = await client.post(
                "/api/v1/accounts/acc_stock/allocations/enable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_stock",
                    "request_id": "en",
                    "owners": [],
                    "members": [],
                    "fee_ver": 1,
                },
            )
            assert enabled.status_code == 200, enabled.text

            def _create_body(symbol: str) -> dict[str, Any]:
                holdings = [{"symbol": symbol, "qty": 400, "sellable_qty": 400}]
                return {
                    "sid": "s_sym",
                    "publish": True,
                    "config": _config("acc_stock", "600519.SH"),
                    "initial_allocations": [
                        {"account_id": "acc_stock", "cash_e4": 3_000_000_000, "holdings": holdings}
                    ],
                }

            for bad in ("600519.sh", "600519", " 600519.SH", "430047.BJ", "６００５１９.SH"):
                r = await client.post("/api/v1/strategies", headers=_headers(), json=_create_body(bad))
                assert r.status_code == 422, bad
                assert r.json()["error"]["data"]["field"] == "initial_allocations.holdings", bad
            r = await client.post("/api/v1/strategies", headers=_headers(), json=_create_body("600519.SH"))
            assert r.status_code == 201, r.text

            with UnitOfWork(app.db) as uow:
                uow.execute(
                    "UPDATE strategy_desired SET desired = 'running', run_id = 'run-sym' WHERE sid = 's_sym'"
                )
            app.strategy_registry.load_from_db()
            app.takeover.on_session_active("s_sym", "sess-sym")
            app.takeover.confirm_takeover(
                TakeoverConfirmRequest(
                    carrying_session_id="sess-sym",
                    strategy_id="s_sym",
                    session_id="sess-sym",
                    takeover_id="tk-sym",
                    run_id="run-sym",
                )
            )
            app.oms.place_order(
                _caller("s_sym", "acc_stock"),
                PlaceOrderCmd(
                    strategy_id="s_sym",
                    client_order_id="sym-1",
                    account_id="acc_stock",
                    symbol="600519.SH",
                    biz=OrderBiz.BUY,
                    price_type=PriceType.LIMIT,
                    price_e4=100_000,
                    qty=100,
                    takeover_id="tk-sym",
                ),
            )

            assert app.ops_journal is not None
            journaled = len(app.ops_journal.read_entries())

            # Param errors point at the exact field.
            r = await _save("s_sym", 1, _config("acc_stock", "600519"))
            assert (r.status_code, r.json()["error"]["data"]["field"]) == (422, "params.symbol")

            r = await _save("s_sym", 1, _config("acc_stock", "000001.SZ"))
            data = r.json()["error"]["data"]
            assert (r.status_code, data["field"], data["reason"]) == (422, "confirm_sid", "symbols_removed")
            assert (data["removed"], data["added"]) == (["600519.SH"], ["000001.SZ"])
            assert data["positions"] == [
                {"account_id": "acc_stock", "symbol": "600519.SH", "total_qty": 400, "scope": "strategy"}
            ]
            assert data["open_orders"] == [
                {"account_id": "acc_stock", "symbol": "600519.SH", "count": 1, "without_broker_id": 1}
            ]

            # Adopting leftover orders of a dropped symbol is refused even when confirmed.
            adopt = _config("acc_stock", "000001.SZ", on_start_orders="adopt")
            r = await _save("s_sym", 1, adopt, "s_sym")
            assert (r.status_code, r.json()["error"]["data"]["field"]) == (422, "on_start_orders")
            assert app.strategy_registry.generation.strategies["s_sym"].current_rev == 1
            assert len(app.ops_journal.read_entries()) == journaled

            assert (await _save("s_sym", 1, _config("acc_stock", "000001.SZ"), "s_sym")).status_code == 200

            # Rollback goes through the same confirmation, for symbols and for restricted fields alike.
            r = await _rollback("s_sym", 1, 2)
            assert (r.status_code, r.json()["error"]["data"]["removed"]) == (422, ["000001.SZ"])
            assert (await _rollback("s_sym", 1, 2, "s_sym")).status_code == 200
            observe = _config(
                "acc_stock", "600519.SH", mode="observe", can_trade=False, cancel_on_disconnect=False
            )
            assert (await _save("s_sym", 3, observe, "s_sym")).status_code == 200
            r = await _rollback("s_sym", 1, 4)
            assert (r.status_code, r.json()["error"]["data"]["changed"]) == (422, ["can_trade", "mode"])
            assert app.strategy_registry.generation.strategies["s_sym"].current_rev == 4

            # External strategies: a legacy lowercase code is the same symbol, and adopt is allowed once confirmed.
            _seed_credit_snapshot(
                app,
                clock,
                account_id="acc_credit_excl",
                positions=[
                    _pos("acc_credit_excl", "600519.SH", 700),
                    _pos("acc_credit_excl", "000002.SZ", 300),
                ],
            )
            legacy = _config("acc_credit_excl", "600519.sh", kind="external_host", on_start_orders="adopt")
            for sid, publish in (("s_ext", True), ("s_draft", False)):
                app.strategy_registry.create_strategy(
                    sid, svc._parse_rev_cfg(legacy), request_id=f"cr-{sid}", actor="op", publish=publish
                )
            fixed = {**legacy, "params": {**legacy["params"], "symbol": "600519.SH"}}
            assert (await _save("s_ext", 1, fixed)).status_code == 200
            other = {**legacy, "params": {**legacy["params"], "symbol": "000001.SZ"}}
            r = await _save("s_ext", 2, other)
            assert r.status_code == 422
            # Holdings of an unshared account cannot be attributed, so they are marked as the account's.
            assert r.json()["error"]["data"]["positions"] == [
                {"account_id": "acc_credit_excl", "symbol": "600519.SH", "total_qty": 700, "scope": "account"}
            ]
            assert (await _save("s_ext", 2, other, "s_ext")).status_code == 200

            # A strategy that was never published has nothing to leave behind.
            assert (await _save("s_draft", 1, other)).status_code == 200
    finally:
        app.spm._executor.shutdown(wait=True)
        app.db.close()


# ---- CREDIT budgets are checked against financing capacity, never against physical cash ----

_WAN = 100_000_000  # 10,000 CNY


def _seed_thin_cash_credit(app: GatewayApp, clock: FakeClock, asset_wan: float, **over: Any) -> None:
    """0.61 CNY cash, 100k debt: total assets of 200k back a capacity of 100k at R=150%."""
    clock.advance(1.0)
    _seed_credit_snapshot(
        app,
        clock,
        **{
            "total_asset_e4": round(asset_wan * _WAN),
            "available_cash_e4": 6_100,
            "total_debt_e4": 10 * _WAN,
            "fin_debt_e4": 10 * _WAN,
            **over,
        },
    )


def _enable_thin_cash_credit(app: GatewayApp, clock: FakeClock, svc: GatewayService) -> None:
    _seed_thin_cash_credit(app, clock, 20)
    svc.alloc_lifecycle_web(
        "acc_credit", op="enable", payload={"request_id": "en-thin", "owners": ["s1"], "fee_ver": 1}, actor="op"
    )
    clock.advance(1.0)


def _transfer_credit(app: GatewayApp, amount_e4: int, request_id: str, *, with_credit: bool = True) -> None:
    app.allocation.transfer_cash(
        "acc_credit",
        from_owner="UNASSIGNED",
        to_owner="s1",
        amount_e4=amount_e4,
        request_id=request_id,
        actor="op",
        snap=app.cache.build_physical_snapshot("acc_credit"),
        credit_snap=app.cache.build_credit_read_snapshot("acc_credit") if with_credit else None,
        has_orphans=False,
        has_unproven_cash=False,
    )


def _check_credit(app: GatewayApp) -> list[str]:
    """Run the post-snapshot checks once and return the codes they alerted."""
    before = len(app.alerts.recent(1000))
    app.reconciler._run_alloc_post_snapshot_checks(app.router.get("acc_credit"), app.clock.trading_day())
    return [a.code for a in app.alerts.recent(1000)[before:]]


def test_credit_budget_follows_capacity_with_tolerance_confirmation_and_peak(tmp_path: Path) -> None:
    app, clock, svc = _make_v2_env(tmp_path)
    exceeded = "ALLOC_CREDIT_BUDGET_EXCEEDED"
    try:
        _enable_thin_cash_credit(app, clock, svc)
        with pytest.raises(GatewayError) as no_credit:
            _transfer_credit(app, 1_000, "tc-no-credit", with_credit=False)
        assert no_credit.value.code == E_CONFLICT
        with pytest.raises(GatewayError) as over:
            _transfer_credit(app, 11 * _WAN, "tc-over")
        assert over.value.code == E_ALLOC_CASH
        _transfer_credit(app, 10 * _WAN, "tc-ok")

        _seed_thin_cash_credit(app, clock, 20)
        web = svc.get_account_allocations_web("acc_credit")
        assert web["unassigned"]["cash_e4"] == 6_100
        assert web["credit"]["deviation_alerts"] == []
        assert [_check_credit(app) for _ in range(3)] == [[], [], []]

        # -1% leaves a gap of 4% of the budget, -3% one of 12%.
        _seed_thin_cash_credit(app, clock, 19.8)
        assert [_check_credit(app) for _ in range(3)] == [[], [], []]
        _seed_thin_cash_credit(app, clock, 19.4)
        assert [_check_credit(app) for _ in range(3)] == [[], [exceeded], []]
        rec = app.alerts.recent(1)[0]
        assert rec.data is not None
        assert (rec.data["claims_e4"], rec.data["actual_e4"]) == (10 * _WAN, 88_000 * 10_000 + 6_100)
        assert rec.data["gap_e4"] == 12_000 * 10_000 - 6_100
        assert "100,000.00 元" in rec.msg and "88,000.61 元" in rec.msg and "11,999.39 元" in rec.msg
        dev = svc.get_account_allocations_web("acc_credit")["credit"]["deviation_alerts"]
        assert [d["code"] for d in dev] == [exceeded]

        # Worse than the alerted peak: reported early. Swinging back below it: silent until 30 minutes have passed.
        clock.advance(301.0)
        _seed_thin_cash_credit(app, clock, 18)
        assert _check_credit(app) == [exceeded]
        clock.advance(1_000.0)
        _seed_thin_cash_credit(app, clock, 19.4)
        assert _check_credit(app) == []
        clock.advance(400.0)
        _seed_thin_cash_credit(app, clock, 18)
        assert _check_credit(app) == []
        clock.advance(400.0)
        _seed_thin_cash_credit(app, clock, 18)
        assert _check_credit(app) == [exceeded]

        # Below r_min only the maintenance alert speaks, and it does not count as a recovery.
        _seed_thin_cash_credit(app, clock, 20)
        assert _check_credit(app) == []
        _seed_thin_cash_credit(app, clock, 14)
        assert _check_credit(app) == ["ALLOC_MAINT_BELOW_R_MIN"]
        dev = svc.get_account_allocations_web("acc_credit")["credit"]["deviation_alerts"]
        assert [d["code"] for d in dev] == ["ALLOC_MAINT_BELOW_R_MIN"]
        _seed_thin_cash_credit(app, clock, 20)
        assert _check_credit(app) == ["ALLOC_DRIFT_RECOVERED"]
        assert app.alerts.recent(1)[0].level == "INFO"
    finally:
        app.db.close()


def test_credit_push_without_quota_keeps_capacity_but_query_makes_it_unknown(tmp_path: Path) -> None:
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        _enable_thin_cash_credit(app, clock, svc)
        _transfer_credit(app, 10 * _WAN, "tc-push")
        _seed_thin_cash_credit(app, clock, 20)

        partial = {"broker_account_id": "9990001", "account_type": "CREDIT", "available": 0.61}
        app.agents._on_active_frame(
            app.agents._links["htsc-01"],
            encode_envelope(t=MSG_ACCOUNT_UPDATE, ts_us=clock.now_us(), p=partial),
        )
        assert [_check_credit(app) for _ in range(3)] == [[], [], []]
        assert svc.get_account_allocations_web("acc_credit")["unassigned"]["cash_e4"] == 6_100

        # A push that knows only one of the two debts must not lower the total.
        acct = app.router.get("acc_credit")
        app.cache.update_asset(acct, BrokerAccountDTO(**partial, fin_debt=1.0), pushed=True)
        assert app.cache.build_credit_read_snapshot("acc_credit").asset.total_debt_e4 == 10 * _WAN  # type: ignore[union-attr]

        app.cache.update_asset(acct, BrokerAccountDTO(**partial, total_asset=200_000.0, total_debt=100_000.0))
        assert [_check_credit(app) for _ in range(3)] == [[], ["ALLOC_CREDIT_CAPACITY_UNKNOWN"], []]
        assert svc.get_account_allocations_web("acc_credit")["unassigned"]["cash_e4"] is None
        with pytest.raises(GatewayError) as unknown:
            _transfer_credit(app, 1_000, "tc-unknown")
        assert unknown.value.code == E_CONFLICT
    finally:
        app.db.close()


def test_restore_redo_replays_credit_transfer_and_adjust_with_debt(tmp_path: Path) -> None:
    app, clock, svc = _make_v2_env(tmp_path)
    try:
        _enable_thin_cash_credit(app, clock, svc)
        batch_id = "restore-credit"
        ops: list[tuple[str, dict[str, Any]]] = [
            ("TRANSFER_CASH", {"from_owner": "UNASSIGNED", "to_owner": "s1", "amount_e4": 6 * _WAN, "note": None}),
            ("ADJUST", {"owner": "s1", "cash_delta_e4": _WAN, "debt_delta_e4": 2 * _WAN, "note": "mixed"}),
            ("ADJUST", {"owner": "s1", "debt_delta_e4": -_WAN, "note": "debt only"}),
            ("TRANSFER_CASH", {"from_owner": "UNASSIGNED", "to_owner": "s1", "amount_e4": 4 * _WAN, "note": None}),
        ]
        with UnitOfWork(app.db) as uow:
            for key, value in (
                ("restore_pending", batch_id),
                ("restore_target_global", json.dumps({"batch_id": batch_id, "paused": False})),
            ):
                uow.execute("INSERT INTO meta(key, value) VALUES(?, ?)", (key, value))
            for i, (op, params) in enumerate(ops):
                detail = {"request_id": f"redo-{i}", "op": op, "params": {"account_id": "acc_credit", **params}}
                uow.execute(
                    "INSERT INTO restore_items(batch_id, kind, item_key, ord, state, detail_json, updated_us) "
                    "VALUES(?, 'OP', ?, ?, 'OPEN', ?, ?)",
                    (batch_id, f"redo-{i}", i, json.dumps(detail), clock.now_us()),
                )
        for i in range(3):
            res = app.restore.resolve_item(f"OP:redo-{i}", action="REDO", actor="op", batch_id=batch_id)
            assert res["state"] == "REDONE"
        with pytest.raises(GatewayError) as over:
            app.restore.resolve_item("OP:redo-3", action="REDO", actor="op", batch_id=batch_id)
        assert over.value.code == E_ALLOC_CASH
        own = app.allocation.get_owner("acc_credit", "s1")
        assert own is not None and (own.cash_e4, own.fin_debt_e4) == (7 * _WAN, _WAN)
        assert app.allocation.run_self_audit(enter_safe_mode_on_failure=False).ok is True
    finally:
        app.db.close()
