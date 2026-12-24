"""Batch E1 tests: SA-5 SQLite triggers, CreditAsset.frozen_cash_e4 + UNASSIGNED cash transfer,
CREDIT preflight / enable (BROKER + bounded TEST) / PUT caps / disable lifecycle,
AllocConfig.credit thresholds, test_mode ceilings & expiry, and C2 hard gate on 27/31/32.
"""

from __future__ import annotations

import datetime
from pathlib import Path
import sqlite3
from typing import Any

import httpx
import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_ALLOC_CASH,
    E_INVALID_PARAM,
)
from qmt_gateway.core.account_cache import compute_credit_sandwich_digest
from qmt_gateway.core.allocation import UNASSIGNED_OWNER, derive_unassigned
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.credit_snapshot import (
    CREDIT_ENABLE_ACK_BROKER,
    CREDIT_ENABLE_ACK_TEST,
    MAX_TEST_MODE_US,
)
from qmt_gateway.core.strategy_registry import (
    AllocConfig,
    CreditAllocThresholds,
    FeeSchedule,
    StrategyRevConfig,
    validate_alloc_config,
)
from qmt_gateway.core.takeover import TakeoverConfirmRequest
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import CreditAsset
from qmt_gateway.errors import GatewayError
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.web.app import create_app

AGENT_TOKEN = "credit_e1_agent_token_0123456789_abcdef_012345"
WEB_TOKEN = "credit_e1_web_token_0123456789_abcdef_01234567"


class _DummyFuture:
    def add_done_callback(self, _cb: Any) -> None:
        return None


class _FakeSession:
    closed: bool = False

    def send(self, *_args: Any, **_kwargs: Any) -> bool:
        return True

    def close(self, *_args: Any, **_kwargs: Any) -> None:
        self.closed = True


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
        rid = req_id if req_id is not None else self.reserve_req_id()
        self.sent.append((method, params))
        return rid, _DummyFuture()

    def fail_all(self, *_args: Any, **_kwargs: Any) -> None:
        return None


class _FakeLink:
    def __init__(self, agent_id: str = "htsc-01", link_epoch: int = 1) -> None:
        self.agent_id = agent_id
        self.instance_id = "inst-e1"
        self.instance_gen = 1
        self.link_epoch = link_epoch
        self.codec = "json"
        self.session = _FakeSession()
        self.rpc = _FakeRpc()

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


def _caller(sid: str) -> CallerContext:
    return CallerContext(
        caller_id=sid,
        caller_kind="strategy",
        allowed_accounts=frozenset({"acc_credit", "acc_stock"}),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
    )


def _caps_payload(
    now_us: int,
    *,
    evidence_class: str = "BROKER",
    valid_until: int | None = None,
    cash_formula: str = "available",
    cash_flow_atomic: bool = False,
    flow_mode: str = "snapshot_diff",
) -> dict[str, Any]:
    def _e(val: Any) -> dict[str, Any]:
        return {
            "value": val,
            "evidence_key": f"{evidence_class}:2026-12-21:op",
            "evidence_class": evidence_class,
            "valid_until": valid_until,
        }

    return {
        "cash_formula": _e(cash_formula),
        "cash_flow_atomic": _e(cash_flow_atomic),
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
        "flow_mode": _e(flow_mode),
        "flow_retention_days": _e(30),
        "external_identify": _e(True),
        "exclusive_broker_entry": _e(True),
        "recovery_retention_days": _e(30),
    }


def _make_e1_app(tmp_path: Path) -> tuple[GatewayApp, FakeClock]:
    clock = _clock_at(21, 10, 0)
    db_path = tmp_path / "gw_e1.db"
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
        '  acc_stock: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        'calendar:\n  open_days: ["20261221", "20261222", "20261224"]\n'
        "northbound:\n"
        '  gateway_id: "gw-e1"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
    )
    app = GatewayApp(cfg, clock=clock)
    for sid in ("s1", "s2"):
        app.strategy_registry.create_strategy(
            sid,
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_credit", "acc_stock"),
                can_trade=True,
                exclusive_accounts=False,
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
    link = _FakeLink("htsc-01", link_epoch=1)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    app.agents.set_account_state("acc_credit", AccountReadiness.READY, reason="test")
    app.agents.set_account_state("acc_stock", AccountReadiness.READY, reason="test")
    return app, clock


async def _seed_valid_zero_debt_credit_snapshot(
    app: GatewayApp,
    clock: FakeClock,
    *,
    available: float = 100_000.0,
    frozen: float | None = 20_000.0,
    total_debt: float = 0.0,
    slo_debt: float = 0.0,
    fin_quota_max: float = 200_000.0,
    fin_quota_enable: float = 150_000.0,
    debts: list[dict[str, Any]] | None = None,
) -> None:
    acct = app.router.get("acc_credit")
    payload: dict[str, Any] = {
        "account": {
            "broker_account_id": "9990001",
            "account_type": "CREDIT",
            "total_asset": available + (frozen or 0.0) + total_debt,
            "available": available,
            "frozen": frozen,
            "total_debt": total_debt,
            "fin_debt": total_debt,
            "slo_debt": slo_debt,
            "maintenance_ratio": 99.9999 if total_debt == 0 else 2.5,
            "available_margin": available,
            "fin_quota_max": fin_quota_max,
            "fin_quota_enable": fin_quota_enable,
        },
        "debts": debts if debts is not None else [],
        "debts_source": "get_unclosed_compacts",
    }

    async def _rpc(_acct: Any, method: str, _params: dict[str, Any]) -> dict[str, Any]:
        if method == "query_account":
            return payload
        return {"positions": []}

    app.cache.set_rpc_caller(_rpc, link_epoch_lookup=lambda _aid: 1)
    dig = compute_credit_sandwich_digest([], [])
    await app.cache.refresh(acct, link_epoch=1, instance_id="inst-e1")
    app.cache.record_credit_sandwich_evidence(
        "acc_credit",
        t1_digest=dig,
        t2_digest=dig,
        t2_us=clock.now_us(),
        flow_cutoff_us=clock.now_us(),
        link_epoch=1,
        instance_id="inst-e1",
    )


# ---- 1. SA-5 SQLite triggers ----


def test_e1_sa5_sqlite_triggers_enforce_credit_gate_invariants(tmp_path: Path) -> None:
    app, _clock = _make_e1_app(tmp_path)
    c = app.db.conn
    try:
        # SA-5a: direct INSERT of CREDIT with state='ACTIVE' -> ABORT
        with pytest.raises(sqlite3.IntegrityError, match="DISABLED"):
            c.execute(
                "INSERT INTO alloc_accounts("
                "account_id, agent_id, broker_account_id, account_type, state, "
                "config_rev, members_version, account_day, last_post_us, enabled_us) "
                "VALUES('acc_credit', 'htsc-01', '9990001', 'CREDIT', 'ACTIVE', 1, 1, '20261221', 0, 1)"
            )

        # Insert CREDIT as DISABLED (+ matching config_rev in same transaction) -> allowed
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT INTO alloc_accounts("
                "account_id, agent_id, broker_account_id, account_type, state, "
                "config_rev, members_version, account_day, last_post_us, enabled_us) "
                "VALUES('acc_credit', 'htsc-01', '9990001', 'CREDIT', 'DISABLED', 1, 1, '20261221', 0, 1)"
            )
            uow.execute(
                "INSERT INTO alloc_config_revs("
                "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
                "VALUES('acc_credit', 1, 1, '{}', 'sa5-cfg-1', 'op', 'test', 1)"
            )

        # SA-5b: UPDATE state='ACTIVE' without gate -> ABORT
        with pytest.raises(sqlite3.IntegrityError, match="credit_enabled"):
            c.execute("UPDATE alloc_accounts SET state = 'ACTIVE' WHERE account_id = 'acc_credit'")

        # Insert gate with credit_enabled=false -> UPDATE state='ACTIVE' still ABORT
        c.execute(
            "INSERT INTO alloc_credit_gate(account_id, stage, debt_owner, risk_rev, caps_version, caps_json) "
            "VALUES('acc_credit', 'S1', NULL, 1, 1, '{\"credit_enabled\":false}')"
        )
        with pytest.raises(sqlite3.IntegrityError, match="credit_enabled"):
            c.execute("UPDATE alloc_accounts SET state = 'ACTIVE' WHERE account_id = 'acc_credit'")

        # Enable flag in gate -> UPDATE state='ACTIVE' succeeds!
        c.execute(
            "UPDATE alloc_credit_gate SET caps_json = '{\"credit_enabled\":true}' WHERE account_id = 'acc_credit'"
        )
        c.execute("UPDATE alloc_accounts SET state = 'ACTIVE' WHERE account_id = 'acc_credit'")

        # SA-5c: clearing credit_enabled while state='ACTIVE' -> ABORT
        with pytest.raises(sqlite3.IntegrityError, match="cannot be cleared"):
            c.execute(
                "UPDATE alloc_credit_gate SET caps_json = '{\"credit_enabled\":false}' WHERE account_id = 'acc_credit'"
            )

        # Legal disable sequence: state->DISABLED first, then clear credit_enabled -> succeeds!
        c.execute("UPDATE alloc_accounts SET state = 'DISABLED' WHERE account_id = 'acc_credit'")
        c.execute(
            "UPDATE alloc_credit_gate SET caps_json = '{\"credit_enabled\":false}' WHERE account_id = 'acc_credit'"
        )

        # STOCK accounts are 100% unaffected (direct ACTIVE insert still works)
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT INTO alloc_accounts("
                "account_id, agent_id, broker_account_id, account_type, state, "
                "config_rev, members_version, account_day, last_post_us, enabled_us) "
                "VALUES('acc_stock', 'htsc-01', '8880001', 'STOCK', 'ACTIVE', 1, 1, '20261221', 0, 1)"
            )
            uow.execute(
                "INSERT INTO alloc_config_revs("
                "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
                "VALUES('acc_stock', 1, 1, '{}', 'sa5-cfg-s', 'op', 'test', 1)"
            )
    finally:
        app.db.close()


# ---- 2. CreditAsset.frozen_cash_e4 fix & UNASSIGNED -> owner cash transfer ----


@pytest.mark.asyncio
async def test_e1_account_cache_credit_frozen_cash_and_unassigned_transfer(tmp_path: Path) -> None:
    app, clock = _make_e1_app(tmp_path)
    try:
        # Real refresh with frozen=20_000 -> PhysicalSnapshot preserves frozen_cash_e4 (no longer None!)
        await _seed_valid_zero_debt_credit_snapshot(app, clock, available=100_000.0, frozen=20_000.0)
        ps = app.cache.build_physical_snapshot("acc_credit")
        assert ps is not None
        assert ps.available_cash_e4 == 1_000_000_000
        assert ps.frozen_cash_e4 == 200_000_000

        # derive_unassigned STOCK branch (avail+frozen) unchanged; CREDIT cash_formula='available' uses available only
        uv_stock = derive_unassigned([], [], ps)
        assert uv_stock.u_cash_e4 == 1_200_000_000
        uv_avail = derive_unassigned([], [], ps, cash_formula="available")
        assert uv_avail.u_cash_e4 == 1_000_000_000

        # Enable CREDIT with cash_formula="available", then UNASSIGNED -> s1 cash transfer succeeds!
        svc = GatewayService(app)
        svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "e1-en-cash",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "caps": _caps_payload(clock.now_us(), evidence_class="BROKER", cash_formula="available"),
                "ack_text": CREDIT_ENABLE_ACK_BROKER,
            },
            actor="op",
        )
        res = app.allocation.transfer_cash(
            "acc_credit",
            from_owner=UNASSIGNED_OWNER,
            to_owner="s1",
            amount_e4=500_000_000,  # 50k <= 100k available
            request_id="e1-xfer-1",
            actor="op",
            snap=ps,
            has_orphans=False,
            has_unproven_cash=False,
            now_us=clock.now_us() + 10,
        )
        assert res["amount_e4"] == 500_000_000

        # When broker omits frozen_cash_e4 (None), PhysicalSnapshot keeps it None (fail-closed)
        await _seed_valid_zero_debt_credit_snapshot(app, clock, available=100_000.0, frozen=None)
        ps_none = app.cache.build_physical_snapshot("acc_credit")
        assert ps_none is not None and ps_none.frozen_cash_e4 is None
        assert isinstance(app.cache._entries["acc_credit"].asset, CreditAsset)
    finally:
        app.db.close()


# ---- 3. Full Web API lifecycle: preflight -> BROKER enable -> PUT caps -> disable (STOCK enable stays 422) ----


@pytest.mark.asyncio
async def test_e1_web_api_preflight_enable_caps_disable_and_issue46_preserved(tmp_path: Path) -> None:
    app, clock = _make_e1_app(tmp_path)
    try:
        svc = GatewayService(app)
        web_app = create_app(svc, token=WEB_TOKEN)
        transport = httpx.ASGITransport(app=web_app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Preflight before snapshot -> can_enable=False with SNAPSHOT_NOT_VALID
            r_pf0 = await client.get("/api/v1/accounts/acc_credit/allocations/credit/preflight", headers=_headers())
            assert r_pf0.status_code == 200
            assert r_pf0.json()["can_enable"] is False
            assert "SNAPSHOT_NOT_VALID" in r_pf0.json()["blockers"]

            # Generic /allocations/enable STILL rejects CREDIT (test_issue46 preserved!)
            r_gen = await client.post(
                "/api/v1/accounts/acc_credit/allocations/enable",
                headers=_headers(),
                json={"confirm_account_id": "acc_credit", "request_id": "gen-46", "owners": ["s1"], "fee_ver": 1},
            )
            assert r_gen.status_code == 422
            assert r_gen.json()["error"]["code"] == E_INVALID_PARAM

            # Seed VALID zero-debt snapshot -> preflight now can_enable=True!
            await _seed_valid_zero_debt_credit_snapshot(app, clock)
            r_pf1 = await client.get("/api/v1/accounts/acc_credit/allocations/credit/preflight", headers=_headers())
            assert r_pf1.status_code == 200
            assert r_pf1.json()["can_enable"] is True
            assert r_pf1.json()["blockers"] == []

            # Reject missing evidence_key or cash_flow_atomic=true under snapshot_diff
            bad_caps = _caps_payload(clock.now_us(), evidence_class="BROKER", cash_flow_atomic=True)
            r_bad = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/enable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "e1-bad-atomic",
                    "owners": ["s1", "s2"],
                    "debt_owner": "s1",
                    "fee_ver": 1,
                    "caps": bad_caps,
                    "ack_text": CREDIT_ENABLE_ACK_BROKER,
                },
            )
            assert r_bad.status_code == 422

            # Production BROKER enable succeeds with NO test_mode and NO 7d expiry cap!
            r_en = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/enable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "e1-broker-en",
                    "owners": ["s1", "s2"],
                    "debt_owner": "s1",
                    "fee_ver": 1,
                    "config": {
                        "credit": {
                            "block_bp": 15_500,
                            "emergency_bp": 13_500,
                            "warn_bp": 16_500,
                            "margin_bp_default": 10_000,
                            "buffer_e4": 0,
                            "due_warn_days": 7,
                        }
                    },
                    "caps": _caps_payload(clock.now_us(), evidence_class="BROKER"),
                    "ack_text": CREDIT_ENABLE_ACK_BROKER,
                },
            )
            assert r_en.status_code == 200
            ej = r_en.json()
            assert ej["state"] == "ACTIVE"
            assert ej["stage"] == "S1"
            assert ej["has_test_evidence"] is False
            assert ej["test_mode"] is None

            # Reloading StrategyRegistry from DB succeeds cleanly (zero ConfigError!)
            app.strategy_registry.load_from_db()
            assert app.strategy_registry.generation.alloc_accounts["acc_credit"].state == "ACTIVE"

            # GET /allocations exposes caps, thresholds, has_test_evidence
            r_get = await client.get("/api/v1/accounts/acc_credit/allocations", headers=_headers())
            assert r_get.status_code == 200
            cj = r_get.json()["credit"]
            assert cj["thresholds"]["block_bp"] == 15_500
            assert cj["has_test_evidence"] is False
            assert cj["caps"]["cash_formula"]["evidence_class"] == "BROKER"

            # PUT /credit/caps forbids mutating credit_enabled
            caps_with_flag = {**_caps_payload(clock.now_us(), evidence_class="BROKER"), "credit_enabled": False}
            r_cap_bad = await client.put(
                "/api/v1/accounts/acc_credit/allocations/credit/caps",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "e1-cap-flag",
                    "expected_caps_version": 1,
                    "caps": caps_with_flag,
                },
            )
            assert r_cap_bad.status_code == 422

            # PUT /credit/caps CAS mismatch -> 409, matching version -> 200 (caps_version=2)
            r_cap_cas = await client.put(
                "/api/v1/accounts/acc_credit/allocations/credit/caps",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "e1-cap-cas",
                    "expected_caps_version": 99,
                    "caps": _caps_payload(clock.now_us(), evidence_class="BROKER"),
                },
            )
            assert r_cap_cas.status_code == 409

            r_cap_ok = await client.put(
                "/api/v1/accounts/acc_credit/allocations/credit/caps",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "e1-cap-ok",
                    "expected_caps_version": 1,
                    "caps": _caps_payload(clock.now_us(), evidence_class="BROKER"),
                },
            )
            assert r_cap_ok.status_code == 200
            assert r_cap_ok.json()["caps_version"] == 2

            # Step down debt_owner, retire s1/s2, then POST /credit/disable succeeds and survives reload!
            r_sw = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/debt-owner",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "e1-sw-null",
                    "new_debt_owner": None,
                },
            )
            assert r_sw.status_code == 200
            mv = 1
            for sid in ("s1", "s2"):
                r_ret = await client.post(
                    "/api/v1/accounts/acc_credit/allocations/retire-owner",
                    headers=_headers(),
                    json={"confirm_account_id": "acc_credit", "expected_members_version": mv, "sid": sid},
                )
                assert r_ret.status_code == 200
                mv = r_ret.json()["members_version"]

            r_dis = await client.post(
                "/api/v1/accounts/acc_credit/allocations/credit/disable",
                headers=_headers(),
                json={
                    "confirm_account_id": "acc_credit",
                    "request_id": "e1-dis-1",
                    "expected_members_version": mv,
                    "confirm_traders": [],
                },
            )
            assert r_dis.status_code == 200
            assert r_dis.json()["state"] == "DISABLED"
            assert r_dis.json()["credit_enabled"] is False
            app.strategy_registry.load_from_db()
            assert app.strategy_registry.generation.alloc_accounts["acc_credit"].state == "DISABLED"
    finally:
        app.db.close()


# ---- 4. TEST evidence caps, 7d expiry fail-closed, AND Sign-off C2 hard gate on 27/31/32 ----


@pytest.mark.asyncio
async def test_e1_test_mode_limits_expiry_and_c2_hard_reject_27_31_32(tmp_path: Path) -> None:
    app, clock = _make_e1_app(tmp_path)
    try:
        now = clock.now_us()
        await _seed_valid_zero_debt_credit_snapshot(app, clock, available=100_000.0, frozen=0.0)
        svc = GatewayService(app)
        exp_2d = now + 2 * 86_400 * 1_000_000

        # TEST evidence without test_mode -> rejected
        with pytest.raises(GatewayError) as exc:
            svc.enable_credit_allocation_web(
                "acc_credit",
                payload={
                    "request_id": "e1-test-notm",
                    "owners": ["s1"],
                    "debt_owner": "s1",
                    "fee_ver": 1,
                    "caps": _caps_payload(now, evidence_class="TEST", valid_until=exp_2d),
                    "ack_text": CREDIT_ENABLE_ACK_TEST,
                },
                actor="op",
            )
        assert exc.value.code == E_INVALID_PARAM

        # TEST evidence with > 7d expiry -> rejected
        with pytest.raises(GatewayError) as exc:
            svc.enable_credit_allocation_web(
                "acc_credit",
                payload={
                    "request_id": "e1-test-8d",
                    "owners": ["s1"],
                    "debt_owner": "s1",
                    "fee_ver": 1,
                    "caps": _caps_payload(now, evidence_class="TEST", valid_until=now + MAX_TEST_MODE_US + 1_000_000),
                    "test_mode": {
                        "max_fin_limit_e4": 100_000_000,
                        "max_order_notional_e4": 50_000_000,
                        "expires_us": now + MAX_TEST_MODE_US + 1_000_000,
                    },
                    "ack_text": CREDIT_ENABLE_ACK_TEST,
                },
                actor="op",
            )
        assert exc.value.code == E_INVALID_PARAM

        # Valid bounded TEST enablement (limit <= 10k yuan, single order <= 5k yuan, expires in 2d)
        en = svc.enable_credit_allocation_web(
            "acc_credit",
            payload={
                "request_id": "e1-test-ok",
                "owners": ["s1"],
                "debt_owner": "s1",
                "fee_ver": 1,
                "caps": _caps_payload(now, evidence_class="TEST", valid_until=exp_2d),
                "test_mode": {
                    "max_fin_limit_e4": 100_000_000,  # 10,000 yuan
                    "max_order_notional_e4": 50_000_000,  # 5,000 yuan
                    "expires_us": exp_2d,
                },
                "ack_text": CREDIT_ENABLE_ACK_TEST,
            },
            actor="op",
        )
        assert en["has_test_evidence"] is True

        # Fund s1 with 20,000 yuan cash from UNASSIGNED
        ps = app.cache.build_physical_snapshot("acc_credit")
        assert ps is not None
        app.allocation.transfer_cash(
            "acc_credit",
            from_owner=UNASSIGNED_OWNER,
            to_owner="s1",
            amount_e4=200_000_000,
            request_id="e1-fund-s1",
            actor="op",
            snap=ps,
            has_orphans=False,
            has_unproven_cash=False,
            now_us=now + 10,
        )

        # test_mode.max_fin_limit_e4 enforced on LIMIT_IN (15k > 10k rejected; 5k allowed)
        with pytest.raises(GatewayError) as exc:
            svc.alloc_credit_limit_transfer_web(
                "acc_credit",
                payload={
                    "request_id": "e1-lim-over",
                    "from_owner": UNASSIGNED_OWNER,
                    "to_owner": "s1",
                    "amount_e4": 150_000_000,
                },
                actor="op",
            )
        assert exc.value.code == E_ALLOC_CASH

        lim_ok = svc.alloc_credit_limit_transfer_web(
            "acc_credit",
            payload={
                "request_id": "e1-lim-ok",
                "from_owner": UNASSIGNED_OWNER,
                "to_owner": "s1",
                "amount_e4": 50_000_000,
            },
            actor="op",
        )
        assert lim_ok["fin_limit_e4"] == 50_000_000

        # Confirm takeover for s1 (required on shared-account strategies)
        app.takeover.on_session_active("s1", "sess-e1")
        s1_snap = app.strategy_registry.generation.strategies["s1"]
        tk_res = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s1",
                session_id="sess-e1",
                takeover_id="tk-e1",
                basis={"effective_rev": s1_snap.effective_rev},
                adopt_uids=[],
            )
        )
        assert tk_res.accepted is True

        # Sign-off C2 mandatory gate: 27 / 31 / 32 MUST be hard-rejected with CREDIT_FACT_PROJECTOR_MISSING!
        for cid, biz, kw in [
            ("cid-c2-27", OrderBiz.MARGIN_BUY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-c2-31", OrderBiz.SELL_TO_REPAY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-c2-32", OrderBiz.DIRECT_REPAY, {"symbol": "", "amount_e4": 10_000_000}),
        ]:
            res = app.oms.place_order(
                _caller("s1"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id=cid,
                    account_id="acc_credit",
                    biz=biz,
                    price_type=PriceType.LIMIT,
                    takeover_id="tk-e1",
                    **kw,
                ),
            )
            assert res.order.state is OrderState.REJECTED
            assert res.order.reject_code == E_ACCOUNT_NOT_READY
            assert "CREDIT_FACT_PROJECTOR_MISSING" in (res.order.reject_msg or "")

        # COLLATERAL_BUY(33) > test_mode.max_order_notional_e4 (6,000 > 5,000) -> rejected E_ALLOC_CASH!
        r33_over = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-33-over",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=600,  # 6,000 yuan > 5,000 limit
                takeover_id="tk-e1",
            ),
        )
        assert r33_over.order.state is OrderState.REJECTED
        assert r33_over.order.reject_code == E_ALLOC_CASH

        # COLLATERAL_BUY(33) within test_mode limit (3,000 <= 5,000) -> SUCCEEDS!
        r33_ok = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-33-ok",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=300,  # 3,000 yuan
                takeover_id="tk-e1",
            ),
        )
        assert r33_ok.order.state is OrderState.SUBMITTING

        # Advance clock past test_mode.expires_us (+3d) -> fail-closed even for small 33!
        clock.advance_ms(3 * 86_400 * 1000)
        # Keep account_day aligned with new trading day so we specifically test caps/test_mode expiry!
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "UPDATE alloc_accounts SET account_day = ? WHERE account_id = 'acc_credit'",
                (clock.trading_day(),),
            )
        app.strategy_registry.load_from_db()
        r33_exp = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-33-expired",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
                takeover_id="tk-e1",
            ),
        )
        assert r33_exp.order.state is OrderState.REJECTED
        assert r33_exp.order.reject_code == E_ACCOUNT_NOT_READY
    finally:
        app.db.close()


# ---- 5. CreditAllocThresholds validation ----


def test_e1_credit_alloc_thresholds_validation() -> None:
    cfg = AllocConfig(
        credit=CreditAllocThresholds(block_bp=15_500, emergency_bp=13_500, warn_bp=16_500)
    )
    validate_alloc_config(cfg)
    rt = AllocConfig.from_json(cfg.to_json())
    assert rt.credit == cfg.credit

    # STOCK AllocConfig (credit=None) omits "credit" key for 100% backward compatibility
    assert "credit" not in AllocConfig().to_dict()

    with pytest.raises(GatewayError) as exc:
        validate_alloc_config(
            AllocConfig(credit=CreditAllocThresholds(block_bp=12_000, emergency_bp=13_000, warn_bp=16_000))
        )
    assert exc.value.code == E_INVALID_PARAM
