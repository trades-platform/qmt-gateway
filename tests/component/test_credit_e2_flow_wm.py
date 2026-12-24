"""Batch E2 tests: X1 real Reconciler preflight liveness for uninitialized/DISABLED CREDIT,
C1 non-price-moving T1/T2+compacts+cash sandwich digest (price fluctuation -> VALID, cash/compact
change -> RETRY), monotonic flow_wm_json & snapshot_key advancement, CREDIT reconciler external/SLO/
DEBT_DRIFT checks (leaving exclusive CREDIT untouched), and A2 cash_formula unification in
evaluate_drift & northbound get_allocation.
"""

from __future__ import annotations

import datetime
import json
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.core.allocation import PhysicalSnapshot, UNASSIGNED_OWNER
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.credit_allocation import list_credit_blocks
from qmt_gateway.core.credit_snapshot import CREDIT_ENABLE_ACK_BROKER
from qmt_gateway.core.strategy_registry import AllocConfig, FeeSchedule, StrategyRevConfig
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.domain.models import CreditAsset, StockAsset
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork

AGENT_TOKEN = "credit_e2_agent_token_0123456789_abcdef_012345"


class _FakeSession:
    closed: bool = False

    def send(self, *_args: Any, **_kwargs: Any) -> bool:
        return True

    def close(self, *_args: Any, **_kwargs: Any) -> None:
        self.closed = True


class _ScriptedRpc:
    """Scripted agent RPC backing both ``link.rpc.call`` (orders/trades) and ``cache._rpc_caller`` (account/pos)."""

    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self._next_id = 1
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def has_capacity(self) -> bool:
        return True

    def reserve_req_id(self) -> int:
        rid = self._next_id
        self._next_id += 1
        return rid

    async def call(self, method: str, params: dict[str, Any], *, timeout_s: float = 5.0) -> dict[str, Any]:
        _ = timeout_s
        self.calls.append((method, dict(params)))
        res: dict[str, Any] = self._handler(method, params)
        return res

    def fail_all(self, *_args: Any, **_kwargs: Any) -> None:
        return None


class _FakeLink:
    def __init__(self, rpc: _ScriptedRpc, *, agent_id: str = "htsc-01", link_epoch: int = 1) -> None:
        self.agent_id = agent_id
        self.instance_id = "inst-e2"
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


def _make_e2_app(tmp_path: Path, rpc_handler: Any) -> tuple[GatewayApp, FakeClock, _ScriptedRpc]:
    clock = _clock_at(21, 10, 0)
    db_path = tmp_path / "gw_e2.db"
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
        '  gateway_id: "gw-e2"\n'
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

    rpc = _ScriptedRpc(rpc_handler)
    link = _FakeLink(rpc, agent_id="htsc-01", link_epoch=1)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    for aid in ("acc_credit", "acc_credit_excl", "acc_stock"):
        app.agents.set_account_state(aid, AccountReadiness.READY, reason="test")

    async def _cache_rpc(acct: Any, method: str, params: dict[str, Any]) -> dict[str, Any]:
        return await rpc.call(method, {**link.p_acc(acct), **params})

    app.cache.set_rpc_caller(_cache_rpc, link_epoch_lookup=lambda _aid: 1)
    return app, clock, rpc


def _zero_debt_acc(
    *,
    broker_id: str = "9990001",
    available: float = 100_000.0,
    frozen: float = 20_000.0,
    total_asset: float = 120_000.0,
    market_value: float = 0.0,
    maintenance_ratio: float = 99.9999,
    available_margin: float = 100_000.0,
    fin_quota_max: float = 200_000.0,
    fin_quota_enable: float = 150_000.0,
    total_debt: float = 0.0,
    slo_debt: float = 0.0,
    debts: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "account": {
            "broker_account_id": broker_id,
            "account_type": "CREDIT",
            "total_asset": total_asset,
            "market_value": market_value,
            "available": available,
            "frozen": frozen,
            "total_debt": total_debt,
            "fin_debt": total_debt,
            "slo_debt": slo_debt,
            "maintenance_ratio": maintenance_ratio,
            "available_margin": available_margin,
            "fin_quota_max": fin_quota_max,
            "fin_quota_enable": fin_quota_enable,
        },
        "debts": debts if debts is not None else [],
        "debts_source": "get_unclosed_compacts",
    }


# ---- 1. X1: Real Reconciler path reaches preflight.can_enable == True on uninitialized CREDIT ----


@pytest.mark.asyncio
async def test_e2_x1_uninitialized_credit_reaches_preflight_can_enable_via_real_reconciler(
    tmp_path: Path,
) -> None:
    def _handler(method: str, _params: dict[str, Any]) -> dict[str, Any]:
        if method == "query_orders":
            return {"orders": [], "aseq_at": 1}
        if method == "query_trades":
            return {"trades": []}
        if method == "query_account":
            return _zero_debt_acc()
        if method == "query_positions":
            return {"positions": []}
        return {}

    app, _clock, _rpc = _make_e2_app(tmp_path, _handler)
    try:
        svc = GatewayService(app)
        acct = app.router.get("acc_credit")

        # Before reconcile: no snapshot -> preflight cannot enable
        pf0 = svc.credit_preflight_web("acc_credit")
        assert pf0["can_enable"] is False
        assert "SNAPSHOT_NOT_VALID" in pf0["blockers"]

        # Real Reconciler path (ZERO manual record_credit_sandwich_evidence!)
        res = await app.reconciler.reconcile(acct, "reconnect")
        assert res.result == "OK"

        # Gate table remains untouched (memory-only for uninitialized/DISABLED CREDIT)
        assert app.db.conn.execute("SELECT COUNT(*) FROM alloc_credit_gate").fetchone()[0] == 0

        # Preflight now sees VALID snapshot + cutoff_us -> can_enable == True!
        pf1 = svc.credit_preflight_web("acc_credit")
        assert pf1["can_enable"] is True, pf1
        assert pf1["snapshot"]["status"] == "VALID"
        assert pf1["flow"]["cutoff_us"] is not None
        assert pf1["flow"]["gap"] is False

        # Enabling immediately works end-to-end!
        en = svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "e2-x1-en",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "caps": _broker_caps(),
                "ack_text": CREDIT_ENABLE_ACK_BROKER,
            },
            actor="op",
        )
        assert en["state"] == "ACTIVE"
    finally:
        app.db.close()


# ---- 2. C1: Price-only fluctuation -> VALID + advances wm/snapshot_key; cash/compact change -> RETRY ----


@pytest.mark.asyncio
async def test_e2_c1_price_only_fluctuation_valid_while_cash_or_compact_change_retry(
    tmp_path: Path,
) -> None:
    qa_call_idx = 0
    mode = "stable"

    def _handler(method: str, _params: dict[str, Any]) -> dict[str, Any]:
        nonlocal qa_call_idx
        if method == "query_orders":
            return {"orders": [], "aseq_at": 1}
        if method == "query_trades":
            return {"trades": []}
        if method == "query_positions":
            return {"positions": []}
        if method == "query_account":
            qa_call_idx += 1
            is_t2 = (qa_call_idx % 2) == 0
            if mode == "price_move" and is_t2:
                # ONLY price-moving fields change between T1 refresh and T2 check -> MUST stay VALID!
                return _zero_debt_acc(
                    available=100_000.0,
                    frozen=20_000.0,
                    total_asset=155_555.0,
                    market_value=35_555.0,
                    maintenance_ratio=3.85,
                    available_margin=118_888.0,
                    fin_quota_enable=166_666.0,
                )
            if mode == "cash_move" and is_t2:
                # Cash changes between T1 refresh and T2 -> MUST be RETRY!
                return _zero_debt_acc(available=99_000.0, frozen=20_000.0)
            if mode == "compact_move":
                debt_row = {
                    "compact_id": "K-1",
                    "compact_type": 48,
                    "compact_status": 48,
                    "symbol": "600519.SH",
                    "business_balance": 10_000.0,
                    "repaid_balance": 0.0,
                    "real_compact_balance": 10_000.0 if not is_t2 else 9_000.0,
                    "real_compact_interest": 0.0,
                }
                return _zero_debt_acc(
                    total_debt=10_000.0 if not is_t2 else 9_000.0,
                    debts=[debt_row],
                )
            return _zero_debt_acc()
        return {}

    app, clock, _rpc = _make_e2_app(tmp_path, _handler)
    try:
        svc = GatewayService(app)
        acct = app.router.get("acc_credit")

        # Initial reconcile + enable
        await app.reconciler.reconcile(acct, "reconnect")
        svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "e2-c1-en",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "caps": _broker_caps(),
                "ack_text": CREDIT_ENABLE_ACK_BROKER,
            },
            actor="op",
        )

        # (a) Price-only fluctuation between refresh and T2 -> VALID + flow_wm_json & snapshot_key advance!
        clock.advance_ms(1000)
        mode = "price_move"
        await app.reconciler.reconcile(acct, "periodic")
        snap_ok = app._build_live_credit_snapshot("acc_credit")
        assert snap_ok.status == "VALID" and snap_ok.ready is True
        g1 = app.db.conn.execute(
            "SELECT flow_wm_json, snapshot_key FROM alloc_credit_gate WHERE account_id = 'acc_credit'"
        ).fetchone()
        assert g1 is not None and g1[0] is not None and g1[1] is not None
        wm1 = json.loads(str(g1[0]))
        sk1 = str(g1[1])
        assert wm1["mode"] == "snapshot_diff" and wm1["cutoff_us"] == clock.now_us()

        # (b) Cash change between refresh and T2 -> RETRY, flow_wm_json & snapshot_key MUST NOT advance!
        clock.advance_ms(1000)
        mode = "cash_move"
        await app.reconciler.reconcile(acct, "periodic")
        snap_cash = app._build_live_credit_snapshot("acc_credit")
        assert snap_cash.status == "RETRY"
        assert "sandwich_t1_t2_mismatch" in snap_cash.reasons
        g2 = app.db.conn.execute(
            "SELECT flow_wm_json, snapshot_key FROM alloc_credit_gate WHERE account_id = 'acc_credit'"
        ).fetchone()
        assert json.loads(str(g2[0]))["cutoff_us"] == wm1["cutoff_us"]
        assert str(g2[1]) == sk1

        # (c) Compact balance change between refresh and T2 -> RETRY, watermark unchanged!
        clock.advance_ms(1000)
        mode = "compact_move"
        await app.reconciler.reconcile(acct, "periodic")
        snap_cmp = app._build_live_credit_snapshot("acc_credit")
        assert snap_cmp.status == "RETRY"
        g3 = app.db.conn.execute(
            "SELECT flow_wm_json, snapshot_key FROM alloc_credit_gate WHERE account_id = 'acc_credit'"
        ).fetchone()
        assert json.loads(str(g3[0]))["cutoff_us"] == wm1["cutoff_us"]
        assert str(g3[1]) == sk1
    finally:
        app.db.close()


# ---- 3. Monotonicity: cutoff_us never moves backwards, writes FLOW_GAP block ----


@pytest.mark.asyncio
async def test_e2_flow_wm_monotonicity_rejects_cutoff_regression(tmp_path: Path) -> None:
    def _handler(method: str, _params: dict[str, Any]) -> dict[str, Any]:
        if method == "query_orders":
            return {"orders": [], "aseq_at": 1}
        if method == "query_trades":
            return {"trades": []}
        if method == "query_positions":
            return {"positions": []}
        if method == "query_account":
            return _zero_debt_acc()
        return {}

    app, clock, _rpc = _make_e2_app(tmp_path, _handler)
    try:
        svc = GatewayService(app)
        acct = app.router.get("acc_credit")
        await app.reconciler.reconcile(acct, "reconnect")
        svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "e2-mono-en",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "caps": _broker_caps(),
                "ack_text": CREDIT_ENABLE_ACK_BROKER,
            },
            actor="op",
        )
        clock.advance_ms(5000)
        await app.reconciler.reconcile(acct, "periodic")
        high_cut = json.loads(
            str(
                app.db.conn.execute(
                    "SELECT flow_wm_json FROM alloc_credit_gate WHERE account_id = 'acc_credit'"
                ).fetchone()[0]
            )
        )["cutoff_us"]

        # Simulate clock step-back below high_cut
        clock._now_us = high_cut - 1_000_000
        await app.reconciler.reconcile(acct, "periodic")
        after_cut = json.loads(
            str(
                app.db.conn.execute(
                    "SELECT flow_wm_json FROM alloc_credit_gate WHERE account_id = 'acc_credit'"
                ).fetchone()[0]
            )
        )["cutoff_us"]
        assert after_cut == high_cut  # Never moved backwards!
        assert app._build_live_credit_snapshot("acc_credit").status == "BLOCK"
        assert any(b["reason"] == "FLOW_GAP" for b in list_credit_blocks(app.db.conn, "acc_credit"))
    finally:
        app.db.close()


# ---- 4. Reconciler CREDIT external/SLO/DEBT_DRIFT checks; exclusive CREDIT untouched ----


@pytest.mark.asyncio
async def test_e2_reconciler_credit_blocks_and_exclusive_credit_untouched(tmp_path: Path) -> None:
    inject_external = False
    inject_slo = False

    def _handler(method: str, params: dict[str, Any]) -> dict[str, Any]:
        bid = str(params.get("broker_account_id") or "9990001")
        if method == "query_orders":
            if inject_external:
                return {
                    "orders": [
                        {
                            "broker_account_id": bid,
                            "order_sys_id": "EXT-ORD-1",
                            "exchange": "SH",
                            "symbol": "600519.SH",
                            "status": 56,
                            "volume": 100,
                            "traded_volume": 100,
                            "remark": "manual-qmt-client",
                        }
                    ],
                    "aseq_at": 2,
                }
            return {"orders": [], "aseq_at": 1}
        if method == "query_trades":
            return {"trades": []}
        if method == "query_positions":
            return {"positions": []}
        if method == "query_account":
            return _zero_debt_acc(broker_id=bid, slo_debt=500.0 if inject_slo else 0.0)
        return {}

    app, clock, _rpc = _make_e2_app(tmp_path, _handler)
    try:
        svc = GatewayService(app)
        acct_shared = app.router.get("acc_credit")
        acct_excl = app.router.get("acc_credit_excl")

        # Enable shared CREDIT account
        await app.reconciler.reconcile(acct_shared, "reconnect")
        svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "e2-blk-en",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "caps": _broker_caps(),
                "ack_text": CREDIT_ENABLE_ACK_BROKER,
            },
            actor="op",
        )

        # Inject unknown external order + SLO debt
        inject_external = True
        inject_slo = True
        clock.advance_ms(2000)

        # Shared CREDIT account MUST write EXTERNAL_ACTIVITY + SLO_PRESENT blocks
        await app.reconciler.reconcile(acct_shared, "periodic")
        reasons = {b["reason"] for b in list_credit_blocks(app.db.conn, "acc_credit")}
        assert "EXTERNAL_ACTIVITY" in reasons
        assert "SLO_PRESENT" in reasons

        # Exclusive CREDIT account MUST NOT get any gate or block rows!
        await app.reconciler.reconcile(acct_excl, "periodic")
        assert (
            app.db.conn.execute(
                "SELECT COUNT(*) FROM alloc_credit_gate WHERE account_id = 'acc_credit_excl'"
            ).fetchone()[0]
            == 0
        )
        assert list_credit_blocks(app.db.conn, "acc_credit_excl") == []
    finally:
        app.db.close()


# ---- 5. A2: Unify cash_formula in evaluate_drift and northbound get_allocation ----


@pytest.mark.asyncio
async def test_e2_a2_cash_formula_unified_in_evaluate_drift_and_northbound_get_allocation(
    tmp_path: Path,
) -> None:
    def _handler(method: str, params: dict[str, Any]) -> dict[str, Any]:
        if method == "query_orders":
            return {"orders": [], "aseq_at": 1}
        if method == "query_trades":
            return {"trades": []}
        if method == "query_positions":
            return {"positions": []}
        if method == "query_account":
            return _zero_debt_acc(available=100_000.0, frozen=20_000.0)
        return {}

    app, clock, _rpc = _make_e2_app(tmp_path, _handler)
    try:
        svc = GatewayService(app)
        acct_c = app.router.get("acc_credit")
        await app.reconciler.reconcile(acct_c, "reconnect")
        svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "e2-a2-en",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "config": {"drift_confirm_runs": 1, "cash_drift_tolerance_e4": 0},
                "caps": _broker_caps(),  # cash_formula = "available"
                "ack_text": CREDIT_ENABLE_ACK_BROKER,
            },
            actor="op",
        )
        # Seed s1 cash = 105,000 yuan (> 100k available, but < 120k available+frozen!)
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "UPDATE alloc_owners SET cash_e4 = 1050000000 WHERE account_id = 'acc_credit' AND owner = 's1'"
            )
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, cash_delta_e4, actor, note, ts_us) "
                "VALUES('acc_credit', 's1', '20261221', 'TRANSFER', NULL, 1050000000, 'test', 'seed', ?)",
                (clock.now_us(),),
            )

        # Under cash_formula="available", CREDIT evaluate_drift MUST detect -5,000 yuan cash drift!
        snap_c = PhysicalSnapshot(
            account_id="acc_credit",
            req_start_us=clock.now_us() + 10,
            available_cash_e4=1_000_000_000,
            frozen_cash_e4=200_000_000,
        )
        dr_c = app.allocation.evaluate_drift("acc_credit", snap_c, now_us=clock.now_us() + 20)
        assert ("*", "BUY") in dr_c.freezes_written

        # Northbound get_allocation(UNASSIGNED) on CREDIT uses cash_formula="available" -> -50,000,000 (-5,000 yuan)
        admin_ctx = CallerContext(
            caller_id="admin",
            caller_kind="admin",
            allowed_accounts=None,
            allowed_owners=None,
            can_trade=True,
            observe_all=True,
        )
        nb_c = svc.get_allocation_view(admin_ctx, "acc_credit", owner=UNASSIGNED_OWNER)
        assert nb_c.cash_e4 == -50_000_000

        # STOCK account STILL uses avail + frozen (100k + 20k - 105k = +15k, NO drift!)
        app.strategy_registry.enable_allocation(
            "acc_stock",
            owners=["s1"],
            fee_ver=1,
            alloc_cfg=AllocConfig(drift_confirm_runs=1, cash_drift_tolerance_e4=0),
            account_day="20261221",
            request_id="e2-a2-stock-en",
            actor="op",
        )
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "UPDATE alloc_owners SET cash_e4 = 1050000000 WHERE account_id = 'acc_stock' AND owner = 's1'"
            )
        app.cache.set_snapshot_direct(
            "acc_stock",
            asset=StockAsset(
                account_id="acc_stock",
                account_type="STOCK",
                available_cash_e4=1_000_000_000,
                frozen_cash_e4=200_000_000,
                obs_us=clock.now_us() + 10,
            ),
            positions=[],
            req_start_us=clock.now_us() + 10,
            link_epoch=1,
        )
        snap_s = app.cache.build_physical_snapshot("acc_stock")
        assert snap_s is not None
        dr_s = app.allocation.evaluate_drift("acc_stock", snap_s, now_us=clock.now_us() + 20)
        assert dr_s.freezes_written == ()
        nb_s = svc.get_allocation_view(admin_ctx, "acc_stock", owner=UNASSIGNED_OWNER)
        assert nb_s.cash_e4 == 150_000_000
        assert nb_s.credit is None
        _ = CreditAsset
    finally:
        app.db.close()


# ---- 6. H1 regression: pre-enable manual order baselined & unblocked external never re-fires ----


@pytest.mark.asyncio
async def test_e2_h1_pre_enable_manual_order_baselined_and_unblocked_external_does_not_refire(
    tmp_path: Path,
) -> None:
    broker_orders: list[dict[str, Any]] = [
        {
            "broker_account_id": "9990001",
            "order_sys_id": "PRE-MANUAL-1",
            "exchange": "SH",
            "symbol": "600519.SH",
            "status": 56,
            "volume": 100,
            "traded_volume": 100,
            "remark": "",
        }
    ]
    broker_trades: list[dict[str, Any]] = [
        {
            "broker_account_id": "9990001",
            "trade_id": "PRE-TR-1",
            "order_sys_id": "PRE-MANUAL-1",
            "exchange": "SH",
            "symbol": "600519.SH",
            "price": 10.0,
            "volume": 100,
            "amount": 1000.0,
            "remark": "",
        }
    ]

    def _handler(method: str, _params: dict[str, Any]) -> dict[str, Any]:
        if method == "query_orders":
            return {"orders": list(broker_orders), "aseq_at": len(broker_orders)}
        if method == "query_trades":
            return {"trades": list(broker_trades)}
        if method == "query_positions":
            return {"positions": []}
        if method == "query_account":
            return _zero_debt_acc()
        return {}

    app, clock, _rpc = _make_e2_app(tmp_path, _handler)
    try:
        svc = GatewayService(app)
        acct = app.router.get("acc_credit")

        # 1. Pre-enable recon sees same-day manual order + trade; preflight surfaces them transparently
        await app.reconciler.reconcile(acct, "reconnect")
        pf = svc.credit_preflight_web("acc_credit")
        assert pf["can_enable"] is True
        assert pf["pre_enable_external_today"] == {
            "orders": 1,
            "trades": 1,
            "order_ids": ["PRE-MANUAL-1"],
            "trade_ids": ["PRE-TR-1"],
        }

        # 2. Enable shared CREDIT -> baselines PRE-MANUAL-1 & PRE-TR-1 atomically
        en = svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "e2-h1-en",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "caps": _broker_caps(),
                "ack_text": CREDIT_ENABLE_ACK_BROKER,
            },
            actor="op",
        )
        assert en["state"] == "ACTIVE"

        # 3. 1st recon after enable -> ZERO false EXTERNAL_ACTIVITY block!
        clock.advance_ms(60_000)
        await app.reconciler.reconcile(acct, "periodic")
        assert list_credit_blocks(app.db.conn, "acc_credit") == []

        # 4. A NEW post-enable manual order arrives -> MUST immediately write EXTERNAL_ACTIVITY(MANUAL, TRADE)!
        broker_orders.append(
            {
                "broker_account_id": "9990001",
                "order_sys_id": "POST-EXT-2",
                "exchange": "SH",
                "symbol": "600519.SH",
                "status": 56,
                "volume": 100,
                "traded_volume": 100,
                "remark": "",
            }
        )
        clock.advance_ms(60_000)
        await app.reconciler.reconcile(acct, "periodic")
        blks = list_credit_blocks(app.db.conn, "acc_credit")
        assert [(b["reason"], b["severity"], b["blocked_ops"]) for b in blks] == [
            ("EXTERNAL_ACTIVITY", "MANUAL", ["TRADE"])
        ]

        # 5. Operator explicitly resolves EXTERNAL_ACTIVITY -> clears block and acknowledges POST-EXT-2
        svc.alloc_credit_unblock_web(
            "acc_credit",
            payload={
                "request_id": "e2-h1-unblk-1",
                "reason": "EXTERNAL_ACTIVITY",
                "scope_key": "*",
                "note": "confirmed post-enable manual order",
            },
            actor="op",
        )
        assert list_credit_blocks(app.db.conn, "acc_credit") == []

        # 6. Next recon (60s later) with unchanged POST-EXT-2 -> MUST NOT re-fire!
        clock.advance_ms(60_000)
        await app.reconciler.reconcile(acct, "periodic")
        assert list_credit_blocks(app.db.conn, "acc_credit") == []

        # 7. A brand-new POST-EXT-3 after unblock -> MUST fire EXTERNAL_ACTIVITY again!
        broker_orders.append(
            {
                "broker_account_id": "9990001",
                "order_sys_id": "POST-EXT-3",
                "exchange": "SH",
                "symbol": "600519.SH",
                "status": 56,
                "volume": 100,
                "traded_volume": 100,
                "remark": "",
            }
        )
        clock.advance_ms(60_000)
        await app.reconciler.reconcile(acct, "periodic")
        assert any(b["reason"] == "EXTERNAL_ACTIVITY" for b in list_credit_blocks(app.db.conn, "acc_credit"))
    finally:
        app.db.close()
