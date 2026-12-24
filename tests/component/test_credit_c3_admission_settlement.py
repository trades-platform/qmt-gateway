"""Batch C3 component tests: shared CREDIT 5-layer whitelist, pre-NON_TRADE admission gate,
owner 4D / account 5 headroom / 4-line maint ratio / live_exit + NO_REPAY_EXIT,
single-flight lock acquisition/retention/release, single-UoW settlement & forbidden generic
settle_order, credit all-or-nothing EOD rollover, and C2 R1 advisories (repaid_e4, ADMIN lock).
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
    E_ALLOC_CASH,
    E_ALLOC_FROZEN,
    E_CONFLICT,
    E_FORBIDDEN,
    E_INVALID_PARAM,
    E_RISK_MARGIN_RATIO,
    STATUS_CANCELED,
    STATUS_SUCCEEDED,
)
from qmt_gateway.core.allocation import PhysicalPosition, PhysicalSnapshot
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.credit_allocation import (
    CreditLegSpec,
    parse_credit_terms,
)
from qmt_gateway.core.credit_snapshot import (
    CreditCapEntry,
    CreditCapabilities,
    CreditSnapshot,
    CreditSnapshotResult,
)
from qmt_gateway.core.strategy_registry import AllocConfig, FeeSchedule, StrategyRevConfig
from qmt_gateway.domain.enums import (
    AccountReadiness,
    OrderBiz,
    OrderState,
    PriceType,
)
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import CreditAsset, CreditDebt, ObsKey, Position
from qmt_gateway.domain.state_machine import BrokerOrderObs, apply_order_obs_ex
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerTradeDTO
from qmt_gateway.storage.db import UnitOfWork

AGENT_TOKEN = "credit_c3_agent_token_0123456789_abcdef_012345"


class _FakeSession:
    closed: bool = False

    def send(self, *_args: Any, **_kwargs: Any) -> bool:
        return True

    def close(self, *_args: Any, **_kwargs: Any) -> None:
        self.closed = True


class _DummyFuture:
    def add_done_callback(self, _cb: Any) -> None:
        return None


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
        self.instance_id = "inst-c3"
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


def _verified_s1_caps(
    now_us: int,
    *,
    credit_enabled: bool = True,
    auto_repay_34: str = "NEVER",
    fee_mode: str = "CASH",
    vc7: bool = True,
    vc9: bool = True,
) -> CreditCapabilities:
    exp = now_us + 86_400 * 1_000_000

    def _c(v: Any) -> CreditCapEntry:
        return CreditCapEntry(value=v, evidence_key="ev-c3", valid_until=exp)

    return CreditCapabilities(
        credit_enabled=credit_enabled,
        caps_version=1,
        cash_formula=_c("available"),
        cash_flow_atomic=_c(True),
        asset_trade_atomic=_c(True),
        maint_scale_verified=_c(1.0),
        maint_zero_debt_sentinel_bp=_c(999_999),
        margin_ratio_source=_c("broker"),
        debt_includes_interest=_c(True),
        auto_repay_34=_c(auto_repay_34),
        contract_link_key=_c("compact_id"),
        repay_cash_encoding=_c("amount_float_1102") if vc7 else None,
        fee_mode=_c(fee_mode),
        repay_sell_order=_c("fifo") if vc9 else None,
        flow_retention_days=_c(30),
        external_identify=_c(True),
        exclusive_broker_entry=_c(True),
        recovery_retention_days=_c(30),
    )


def _make_credit_snap(
    now_us: int,
    *,
    account_id: str = "acc_credit",
    total_asset_e4: int = 2_000_000_000,  # 200,000 yuan
    available_cash_e4: int = 1_000_000_000,  # 100,000 yuan
    total_debt_e4: int = 500_000_000,  # 50,000 yuan (maint=400% > 150%)
    available_margin_e4: int = 1_000_000_000,
    fin_quota_max_e4: int = 2_000_000_000,
    fin_quota_available_e4: int = 1_500_000_000,
    positions: dict[str, Position] | None = None,
    debts: tuple[CreditDebt, ...] = (),
) -> CreditSnapshotResult:
    pos_map = positions if positions is not None else {
        "600519.SH": Position(
            account_id=account_id,
            symbol="600519.SH",
            total_qty=1000,
            available_qty=1000,
            cost_price_e4=100_000,
            obs_us=now_us,
        )
    }
    asset = CreditAsset(
        account_id=account_id,
        account_type="CREDIT",
        total_asset_e4=total_asset_e4,
        available_cash_e4=available_cash_e4,
        frozen_cash_e4=0,
        total_debt_e4=total_debt_e4,
        fin_debt_e4=total_debt_e4,
        slo_debt_e4=0,
        maintenance_ratio_bp=(total_asset_e4 * 10_000 // total_debt_e4) if total_debt_e4 > 0 else 999_999,
        available_margin_e4=available_margin_e4,
        fin_quota_max_e4=fin_quota_max_e4,
        fin_quota_available_e4=fin_quota_available_e4,
        obs_us=now_us,
    )
    snap = CreditSnapshot(
        account_id=account_id,
        trading_day="20261221",
        req_start_us=now_us - 10_000,
        t2_us=now_us,
        link_epoch=1,
        instance_id="inst-c3",
        asset=asset,
        own_cash_e4=available_cash_e4,
        positions=pos_map,
        debts=debts,
        open_compact_ids=frozenset(d.compact_id for d in debts if d.compact_id),
        closed_compact_ids=frozenset(),
        total_principal_e4=total_debt_e4,
        total_interest_e4=0,
        zero_debt_verified=(total_debt_e4 == 0 and len(debts) == 0),
        caps_version=1,
    )
    return CreditSnapshotResult(status="VALID", snapshot=snap, reasons=())


def _setup_shared_credit_app(
    tmp_path: Path,
    *,
    caps: CreditCapabilities | None = None,
    debt_owner: str | None = "s1",
    s1_cash_e4: int = 1_000_000_000,  # 100,000 yuan
    s1_limit_e4: int = 1_000_000_000,  # 100,000 yuan
    s2_cash_e4: int = 500_000_000,  # 50,000 yuan
    s1_pos_qty: int = 500,
    s2_pos_qty: int = 300,
    open_contract_principal_e4: int = 0,
    open_contract_due_day: str | None = "20270601",
    snap_result: CreditSnapshotResult | None = None,
    overrides: dict[str, Any] | None = None,
) -> tuple[GatewayApp, FakeClock, dict[str, CreditSnapshotResult | None]]:
    clock = _clock_at(21, 10, 0)
    now_us = clock.now_us()
    today = clock.trading_day()
    db_path = tmp_path / "gw_c3.db"
    cfg_text = (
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
        'calendar:\n  open_days: ["20261221", "20261222"]\n'
        "northbound:\n"
        '  gateway_id: "gw-c3"\n'
        "  listeners:\n"
        '    - url: "tcp://127.0.0.1:0"\n'
    )
    cfg = load_config_text(cfg_text)
    app = GatewayApp(cfg, clock=clock)

    # Register strategies s1 and s2
    for sid in ("s1", "s2"):
        app.strategy_registry.create_strategy(
            sid,
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_credit", "acc_credit_excl"),
                can_trade=True,
                exclusive_accounts=False,
            ),
            request_id=f"cr-{sid}",
            actor="test",
            publish=True,
        )

    eff_caps = caps if caps is not None else _verified_s1_caps(now_us)
    # Seed fee schedule, shared CREDIT alloc_accounts, alloc_credit_gate, owners, positions, optional contract
    with UnitOfWork(app.db) as uow:
        uow.execute(
            "INSERT INTO alloc_fee_schedules(fee_ver, params_json, created_us) VALUES(1, ?, ?)",
            (FeeSchedule(fee_ver=1).params_json(), now_us),
        )
        uow.execute(
            "INSERT INTO alloc_accounts("
            "account_id, agent_id, broker_account_id, account_type, state, config_rev, "
            "members_version, account_day, last_post_us, enabled_us) "
            "VALUES('acc_credit', 'htsc-01', '9990001', 'CREDIT', 'DISABLED', 1, 1, ?, 0, ?)",
            (today, now_us),
        )
        uow.execute(
            "INSERT INTO alloc_config_revs("
            "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
            "VALUES('acc_credit', 1, 1, ?, 'req-cfg-1', 'test', 'init', ?)",
            (AllocConfig().to_json(), now_us),
        )
        uow.execute(
            "INSERT INTO alloc_owners("
            "account_id, owner, state, trade_suspended, cash_e4, fin_limit_e4, version, updated_us) "
            "VALUES('acc_credit', 's1', 'ACTIVE', 0, ?, 0, 1, ?)",
            (s1_cash_e4, now_us),
        )
        uow.execute(
            "INSERT INTO alloc_owners("
            "account_id, owner, state, trade_suspended, cash_e4, fin_limit_e4, version, updated_us) "
            "VALUES('acc_credit', 's2', 'ACTIVE', 0, ?, 0, 1, ?)",
            (s2_cash_e4, now_us),
        )
        uow.execute(
            "INSERT INTO alloc_credit_gate("
            "account_id, stage, debt_owner, risk_rev, caps_version, caps_json, snapshot_key) "
            "VALUES('acc_credit', 'S1', ?, 1, 1, ?, 'snap-c3-1')",
            (debt_owner, eff_caps.to_json()),
        )
        uow.execute("UPDATE alloc_accounts SET state = 'ACTIVE' WHERE account_id = 'acc_credit'")
        # Matching journal/leg seeds so self-audit stays 100% consistent
        uow.execute(
            "INSERT INTO alloc_journal("
            "account_id, owner, trading_day, kind, symbol, cash_delta_e4, actor, note, ts_us) "
            "VALUES('acc_credit', 's1', ?, 'TRANSFER', NULL, ?, 'test', 'seed', ?)",
            (today, s1_cash_e4, now_us),
        )
        uow.execute(
            "INSERT INTO alloc_journal("
            "account_id, owner, trading_day, kind, symbol, cash_delta_e4, actor, note, ts_us) "
            "VALUES('acc_credit', 's2', ?, 'TRANSFER', NULL, ?, 'test', 'seed', ?)",
            (today, s2_cash_e4, now_us),
        )
        if s1_limit_e4 > 0:
            uow.execute(
                "INSERT INTO alloc_credit_lock(account_id, kind, holder_order_uid, admin_request_id, acquired_us) "
                "VALUES('acc_credit', 'ADMIN', NULL, 'seed-admin-req', ?)",
                (now_us,),
            )
            cur = uow.execute(
                "INSERT INTO alloc_credit_fact("
                "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
                "VALUES('acc_credit', 'seed-limit-s1', 'LIMIT', NULL, NULL, '{\"seed\":true}', ?)",
                (now_us,),
            )
            fid = int(cur.lastrowid or 0)
            uow.execute(
                "INSERT INTO alloc_credit_leg("
                "account_id, fact_id, contract_key, owner, order_uid, limit_delta_e4) "
                "VALUES('acc_credit', ?, NULL, 's1', NULL, ?)",
                (fid, s1_limit_e4),
            )
            uow.execute(
                "UPDATE alloc_owners SET fin_limit_e4 = ?, version = version + 1, updated_us = ? "
                "WHERE account_id = 'acc_credit' AND owner = 's1'",
                (s1_limit_e4, now_us),
            )
            uow.execute("DELETE FROM alloc_credit_lock WHERE account_id = 'acc_credit'")
        if s1_pos_qty > 0:
            uow.execute(
                "INSERT INTO alloc_pos("
                "account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
                "VALUES('acc_credit', 's1', '600519.SH', ?, ?, ?, 0, ?)",
                (s1_pos_qty, s1_pos_qty, s1_pos_qty * 100_000, now_us),
            )
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                "actor, note, ts_us) VALUES("
                "'acc_credit', 's1', ?, 'TRANSFER', '600519.SH', ?, ?, ?, 'test', 'seed', ?)",
                (today, s1_pos_qty, s1_pos_qty, s1_pos_qty * 100_000, now_us),
            )
        if s2_pos_qty > 0:
            uow.execute(
                "INSERT INTO alloc_pos("
                "account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
                "VALUES('acc_credit', 's2', '600519.SH', ?, ?, ?, 0, ?)",
                (s2_pos_qty, s2_pos_qty, s2_pos_qty * 100_000, now_us),
            )
            uow.execute(
                "INSERT INTO alloc_journal("
                "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                "actor, note, ts_us) VALUES("
                "'acc_credit', 's2', ?, 'TRANSFER', '600519.SH', ?, ?, ?, 'test', 'seed', ?)",
                (today, s2_pos_qty, s2_pos_qty, s2_pos_qty * 100_000, now_us),
            )
        if open_contract_principal_e4 > 0:
            # Owned OPEN contract must come from its owner's MARGIN_BUY(27) OPEN fact with sealed margin_bp!
            qty_seed = max(100, open_contract_principal_e4 // 100_000)
            px_seed = open_contract_principal_e4 // qty_seed
            cur_o = uow.execute(
                "INSERT INTO orders("
                "strategy_id, client_order_id, account_id, account_type, trading_day, "
                "exchange, symbol, biz, risk_class, side, price_type, price_e4, qty, "
                "op_type, order_type, pr_type, ref_price_e4, notional_e4, broker_tag, "
                "state, state_source, filled_qty, filled_amount_e4, trade_qty_sum, trade_amount_sum_e4, "
                "req_fingerprint, agent_id, created_us, sent_us, updated_us, version, fee_ver, "
                "credit_terms_json, credit_phase) "
                "VALUES('s1', 'seed-27-cid', 'acc_credit', 'CREDIT', ?, "
                "'SH', '600519.SH', 'MARGIN_BUY', 'OPEN_LONG', 'BUY', 'LIMIT', ?, ?, "
                "27, 1101, 11, ?, ?, 'QGW1_SEED27', "
                "'FILLED', 'BROKER', ?, ?, ?, ?, "
                "'fp-seed-27', 'htsc-01', ?, ?, ?, 1, 1, "
                "'{\"fee_mode\":\"CASH\",\"margin_bp\":10000}', 'WAIT')",
                (
                    today,
                    px_seed,
                    qty_seed,
                    px_seed,
                    open_contract_principal_e4,
                    qty_seed,
                    open_contract_principal_e4,
                    qty_seed,
                    open_contract_principal_e4,
                    now_us,
                    now_us,
                    now_us,
                ),
            )
            seed_uid = int(cur_o.lastrowid or 0)
            uow.execute(
                "INSERT INTO alloc_order_posted("
                "order_uid, fill_qty, principal_e4, fee_e4, pos_epoch, net_generated_e4) "
                "VALUES(?, 0, 0, 0, 0, 0)",
                (seed_uid,),
            )
            seed_order = app.repo.get_order(seed_uid)
            assert seed_order is not None
            app.allocation.post_order_change_in_uow(uow, seed_order, now_us=now_us, actor="test:seed")
            cur = uow.execute(
                "INSERT INTO alloc_credit_fact("
                "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
                "VALUES('acc_credit', 'seed-open-k1', 'OPEN', ?, NULL, '{\"contract_key\":\"K-1\"}', ?)",
                (seed_uid, now_us),
            )
            fid_c = int(cur.lastrowid or 0)
            uow.execute(
                "INSERT INTO alloc_fin_contract("
                "account_id, contract_key, owner, symbol, open_day, due_day, state, "
                "principal_e4, interest_e4, fee_e4, margin_bp, version, last_fact_id) "
                "VALUES('acc_credit', 'K-1', 's1', '600519.SH', ?, ?, 'OPEN', ?, 0, 0, 10000, 1, ?)",
                (today, open_contract_due_day, open_contract_principal_e4, fid_c),
            )
            uow.execute(
                "INSERT INTO alloc_credit_leg("
                "account_id, fact_id, contract_key, owner, order_uid, "
                "principal_delta_e4, financed_delta_e4, financed_qty_delta) "
                "VALUES('acc_credit', ?, 'K-1', 's1', ?, ?, ?, ?)",
                (fid_c, seed_uid, open_contract_principal_e4, open_contract_principal_e4, qty_seed),
            )
            uow.execute(
                "UPDATE orders SET proved_financed_e4 = ?, proved_financed_qty = ? WHERE order_uid = ?",
                (open_contract_principal_e4, qty_seed, seed_uid),
            )
            cur_fin = uow.execute(
                "INSERT INTO alloc_credit_fact("
                "account_id, fact_key, kind, order_uid, corrects_fact_id, source_json, ts_us) "
                "VALUES('acc_credit', 'seed-fin-k1', 'FINAL', ?, NULL, '{\"settled\":true}', ?)",
                (seed_uid, now_us),
            )
            fid_fin = int(cur_fin.lastrowid or 0)
            uow.execute(
                "UPDATE orders SET credit_phase = 'SETTLED', settle_fact_id = ? WHERE order_uid = ?",
                (fid_fin, seed_uid),
            )

    app.strategy_registry.load_from_db()
    app.oms.load_from_db()

    # Fake online agent + READY credit accounts
    link = _FakeLink("htsc-01", link_epoch=1)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    app.agents.set_account_state("acc_credit", AccountReadiness.READY, reason="test")
    app.agents.set_account_state("acc_credit_excl", AccountReadiness.READY, reason="test")

    snap_box: dict[str, CreditSnapshotResult | None] = {
        "acc_credit": snap_result
        if snap_result is not None
        else _make_credit_snap(
            now_us,
            total_debt_e4=open_contract_principal_e4 if open_contract_principal_e4 > 0 else 0,
            debts=(
                CreditDebt(
                    compact_id="K-1",
                    kind="FIN",
                    symbol="600519.SH",
                    remaining_amount_e4=open_contract_principal_e4,
                ),
            )
            if open_contract_principal_e4 > 0
            else (),
        )
    }
    merged_ov: dict[str, Any] = {"allow_debt_biz": True}
    if overrides:
        merged_ov.update(overrides)
    app.oms.bind_credit_snapshot_provider(
        lambda aid: snap_box.get(aid),
        overrides={"acc_credit": merged_ov},
    )
    return app, clock, snap_box


def _caller(sid: str) -> CallerContext:
    return CallerContext(
        caller_id=sid,
        caller_kind="strategy",
        allowed_accounts=frozenset({"acc_credit", "acc_credit_excl"}),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
    )


def _lock_row(app: GatewayApp, account_id: str = "acc_credit") -> Any:
    return app.db.conn.execute(
        "SELECT kind, holder_order_uid FROM alloc_credit_lock WHERE account_id = ?",
        (account_id,),
    ).fetchone()


# ------------------------------------------------------------------ 1. Whitelist across 5 layers


def test_c3_whitelist_rejects_plain_buy_sell_short_sell_and_non_limit(tmp_path: Path) -> None:
    app, _clock, _snaps = _setup_shared_credit_app(tmp_path)
    try:
        # Plain BUY / SELL aliases rejected on shared CREDIT
        for plain_biz in (OrderBiz.BUY, OrderBiz.SELL):
            with pytest.raises(GatewayError) as exc:
                app.oms.place_order(
                    _caller("s1"),
                    PlaceOrderCmd(
                        strategy_id="s1",
                        client_order_id=f"cid-{plain_biz.value}",
                        account_id="acc_credit",
                        symbol="600519.SH",
                        biz=plain_biz,
                        price_type=PriceType.LIMIT,
                        price_e4=100_000,
                        qty=100,
                    ),
                )
            assert exc.value.code == E_INVALID_PARAM

        # Exclusive CREDIT still supports plain BUY alias (100% preserved!)
        res_excl = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-excl-buy",
                account_id="acc_credit_excl",
                symbol="600519.SH",
                biz=OrderBiz.BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert res_excl.order.biz is OrderBiz.COLLATERAL_BUY
        assert res_excl.order.state is OrderState.SUBMITTING

        # All short-selling biz rejected with SLO_PRESENT on shared CREDIT
        for slo_biz in (OrderBiz.SHORT_SELL, OrderBiz.BUY_TO_RETURN, OrderBiz.RETURN_STOCK):
            with pytest.raises(GatewayError) as exc:
                app.oms.place_order(
                    _caller("s1"),
                    PlaceOrderCmd(
                        strategy_id="s1",
                        client_order_id=f"cid-{slo_biz.value}",
                        account_id="acc_credit",
                        symbol="600519.SH",
                        biz=slo_biz,
                        price_type=PriceType.LIMIT,
                        price_e4=0 if slo_biz is OrderBiz.RETURN_STOCK else 100_000,
                        qty=100,
                    ),
                )
            assert exc.value.code == E_INVALID_PARAM
            assert "SLO_PRESENT" in exc.value.msg

        # Non-LIMIT rejected on shared CREDIT
        with pytest.raises(GatewayError) as exc:
            app.oms.place_order(
                _caller("s1"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id="cid-mkt",
                    account_id="acc_credit",
                    symbol="600519.SH",
                    biz=OrderBiz.COLLATERAL_BUY,
                    price_type=PriceType.COUNTER_BEST,
                    price_e4=None,
                    qty=100,
                ),
            )
        assert exc.value.code == E_INVALID_PARAM
    finally:
        app.db.close()


# ------------------------------------------------------------------ 2. DIRECT_REPAY(32) never bypasses via NON_TRADE


def test_c3_direct_repay_32_never_bypasses_credit_gate_via_non_trade(tmp_path: Path) -> None:
    app, clock, _snaps = _setup_shared_credit_app(
        tmp_path,
        open_contract_principal_e4=100_000_000,  # 10,000 yuan debt
    )
    try:
        # Insert an active block for 32 — DIRECT_REPAY (RiskClass.NON_TRADE) MUST be blocked!
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT INTO alloc_credit_block("
                "account_id, reason, scope_key, severity, blocked_ops, evidence_key, actor, ts_us) "
                "VALUES('acc_credit', 'MANUAL', '*', 'MANUAL', '[\"32\"]', 'ev-1', 'admin', ?)",
                (clock.now_us(),),
            )

        res_blocked = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-32-blocked",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=50_000_000,
            ),
        )
        assert res_blocked.order.state is OrderState.REJECTED
        assert res_blocked.order.reject_code == E_ALLOC_FROZEN
        # Local reject exemption: phase=NULL, sent_us=NULL, fee_ver=NULL, NO lock acquired!
        db_row = app.db.conn.execute(
            "SELECT credit_phase, sent_us, fee_ver, credit_terms_json FROM orders WHERE order_uid = ?",
            (res_blocked.order.order_uid,),
        ).fetchone()
        assert db_row is not None
        assert tuple(db_row) == (None, None, None, None)
        assert _lock_row(app) is None

        # Clear block -> amount > debt still rejected by owner 4D check inside credit gate
        with UnitOfWork(app.db) as uow:
            uow.execute("DELETE FROM alloc_credit_block WHERE account_id = 'acc_credit'")

        res_over = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-32-overdebt",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=200_000_000,  # > 100M debt
            ),
        )
        assert res_over.order.state is OrderState.REJECTED
        assert res_over.order.reject_code == E_INVALID_PARAM
        assert _lock_row(app) is None

        # Valid 32 succeeds, sets credit_phase='WAIT', and acquires ORDER lock atomically
        res_ok = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-32-ok",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=50_000_000,
            ),
        )
        assert res_ok.order.state is OrderState.SUBMITTING
        lk = _lock_row(app)
        assert lk is not None and (str(lk[0]), int(lk[1])) == ("ORDER", res_ok.order.order_uid)
    finally:
        app.db.close()


# ------------------------------------------------------------------ 3. Non-debt_owner & R15 auto_repay_34


def test_c3_s1_debt_owner_and_r15_auto_repay_34_restrictions(tmp_path: Path) -> None:
    app, clock, _snaps = _setup_shared_credit_app(
        tmp_path,
        debt_owner="s1",
        open_contract_principal_e4=100_000_000,
    )
    try:
        # s2 (non-debt_owner) rejected on 27 / 31 / 32
        for cid, biz, kw in [
            ("cid-s2-27", OrderBiz.MARGIN_BUY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-s2-31", OrderBiz.SELL_TO_REPAY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-s2-32", OrderBiz.DIRECT_REPAY, {"symbol": "", "amount_e4": 10_000_000}),
        ]:
            res = app.oms.place_order(
                _caller("s2"),
                PlaceOrderCmd(
                    strategy_id="s2",
                    client_order_id=cid,
                    account_id="acc_credit",
                    biz=biz,
                    price_type=PriceType.LIMIT,
                    **kw,
                ),
            )
            assert res.order.state is OrderState.REJECTED
            assert res.order.reject_code == E_FORBIDDEN
            assert _lock_row(app) is None

        # s2 CAN place COLLATERAL_BUY(33) and COLLATERAL_SELL(34) when auto_repay_34 == "NEVER"
        res33 = app.oms.place_order(
            _caller("s2"),
            PlaceOrderCmd(
                strategy_id="s2",
                client_order_id="cid-s2-33",
                account_id="acc_credit",
                symbol="000001.SZ",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert res33.order.state is OrderState.SUBMITTING
        assert _lock_row(app) is None  # 33 never acquires credit lock

        res34_ok = app.oms.place_order(
            _caller("s2"),
            PlaceOrderCmd(
                strategy_id="s2",
                client_order_id="cid-s2-34-ok",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_SELL,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert res34_ok.order.state is OrderState.SUBMITTING

        # Flip auto_repay_34 to ALWAYS -> 34 rejected per R15!
        caps_always = _verified_s1_caps(clock.now_us(), auto_repay_34="ALWAYS")
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "UPDATE alloc_credit_gate SET caps_json = ? WHERE account_id = 'acc_credit'",
                (caps_always.to_json(),),
            )
        res34_rej = app.oms.place_order(
            _caller("s2"),
            PlaceOrderCmd(
                strategy_id="s2",
                client_order_id="cid-s2-34-rej",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_SELL,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert res34_rej.order.state is OrderState.REJECTED
        assert res34_rej.order.reject_code == E_ALLOC_FROZEN
    finally:
        app.db.close()


# ------------------------------------------------------------------ 4. Concurrent 27 cover breach & single-flight lock


def test_c3_concurrent_27_margin_cover_and_single_flight_lock(tmp_path: Path) -> None:
    # Owner s1 has 12,000 yuan cash (120_000_000 e4) and 100,000 yuan limit; margin_bp = 10_000 (100%).
    app, clock, snaps = _setup_shared_credit_app(
        tmp_path,
        s1_cash_e4=120_000_000,
        s1_limit_e4=1_000_000_000,
    )
    try:
        # Place 1st MARGIN_BUY(27) for 10,000 yuan -> succeeds and acquires ORDER lock
        r1 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-27-1",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,  # 10,000 yuan
            ),
        )
        assert r1.order.state is OrderState.SUBMITTING
        lk = _lock_row(app)
        assert lk is not None and (str(lk[0]), int(lk[1])) == ("ORDER", r1.order.order_uid)

        # 2nd concurrent 27 while lock is held -> rejected by single-flight lock
        r2 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-27-2",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=1000,
            ),
        )
        assert r2.order.state is OrderState.REJECTED
        assert r2.order.reject_code == E_ALLOC_FROZEN
        assert _lock_row(app)[1] == r1.order.order_uid

        # Cover breach check: place a COLLATERAL_BUY(33) (no lock!) on a fresh app with 12k cash
        # leaving < 10k cover, then MARGIN_BUY(27) for 10k MUST be rejected with E_ALLOC_CASH!
        app2, _clock2, _snaps2 = _setup_shared_credit_app(
            tmp_path / "cover",
            s1_cash_e4=120_000_000,
            s1_limit_e4=1_000_000_000,
        )
        try:
            r33_eat = app2.oms.place_order(
                _caller("s1"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id="cid-33-eat-cover",
                    account_id="acc_credit",
                    symbol="600519.SH",
                    biz=OrderBiz.COLLATERAL_BUY,
                    price_type=PriceType.LIMIT,
                    price_e4=100_000,
                    qty=500,  # 5,000 yuan -> leaves ~7,000 yuan cover
                ),
            )
            assert r33_eat.order.state is OrderState.SUBMITTING
            assert _lock_row(app2) is None

            r27_breach = app2.oms.place_order(
                _caller("s1"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id="cid-27-cover-breach",
                    account_id="acc_credit",
                    symbol="600519.SH",
                    biz=OrderBiz.MARGIN_BUY,
                    price_type=PriceType.LIMIT,
                    price_e4=100_000,
                    qty=1000,  # needs 10,000 yuan margin cover > ~7,000 yuan remaining!
                ),
            )
            assert r27_breach.order.state is OrderState.REJECTED
            assert r27_breach.order.reject_code == E_ALLOC_CASH
            assert "cover" in (r27_breach.order.reject_msg or "")
            assert _lock_row(app2) is None
        finally:
            app2.db.close()
    finally:
        app.db.close()


# ---- 5. Lock survives timeout/cancel/EOD, releases ONLY on SETTLED ----


def test_c3_single_flight_lock_survives_timeout_cancel_eod_releases_only_on_settled(tmp_path: Path) -> None:
    app, clock, _snaps = _setup_shared_credit_app(
        tmp_path,
        open_contract_principal_e4=100_000_000,  # 10,000 yuan debt
    )
    try:
        r32 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-32-lock",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=50_000_000,  # 5,000 yuan
            ),
        )
        uid = r32.order.order_uid
        assert _lock_row(app)[1] == uid

        # Simulate broker CANCELLED report -> lock MUST NOT release!
        acct = app.router.get("acc_credit")
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-32-1",
                    exchange="NA",
                    symbol="",
                    status=STATUS_CANCELED,
                    traded_volume=0,
                    remark=r32.order.broker_tag,
                ),
                ObsKey(1, 1, 0),
                source="PUSH",
            )
        assert app.oms.orders[uid].state is OrderState.CANCELLED
        assert app.oms.orders[uid].credit_phase == "WAIT"
        assert _lock_row(app) is not None and _lock_row(app)[1] == uid

        # Simulate EOD day cache clear -> unsettled WAIT order stays in OMS hot cache & DB load, lock STILL held!
        app.oms.clear_day_caches("20261222")
        assert uid in app.oms.orders
        reloaded = app.repo.load_active_and_day_orders("20261222")
        assert any(o.order_uid == uid for o in reloaded)
        assert _lock_row(app) is not None and _lock_row(app)[1] == uid

        # Concurrent 31 STILL blocked while 32 lock is held
        r31 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-31-blocked-by-32",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.SELL_TO_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert r31.order.state is OrderState.REJECTED
        assert r31.order.reject_code == E_ALLOC_FROZEN

        # Attempting settle_credit_order BEFORE debit+not_exec == amount_e4 fails
        with pytest.raises(GatewayError) as exc:
            app.oms.settle_credit_order(
                uid,
                fact_key="fin-32-premature",
                source={"settled": True},
                legs=[],
            )
        assert exc.value.code == E_CONFLICT
        assert _lock_row(app)[1] == uid

        # Settle 32 with full not_exec_delta_e4 == 50_000_000 (broker cancelled -> 0 debited, 5,000 not_exec)
        fin = app.oms.settle_credit_order(
            uid,
            fact_key="fin-32-done",
            source={"not_exec_e4": 50_000_000},
            legs=[CreditLegSpec(order_uid=uid, not_exec_delta_e4=50_000_000)],
        )
        assert fin.fact_id > 0
        assert app.oms.orders[uid].credit_phase == "SETTLED"
        assert app.oms.orders[uid].settle_fact_id == fin.fact_id
        assert _lock_row(app) is None  # Released atomically on SETTLED!

        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()


# ------------------------------------------------------------------ 6. live_exit=False blocks 27 & writes NO_REPAY_EXIT


def test_c3_live_exit_false_blocks_27_and_inserts_no_repay_exit_block(tmp_path: Path) -> None:
    clock_ref = _clock_at(21, 10, 0)
    # Debt due in 2 days (within due_warn_days=7): need_due = 50,000 yuan.
    # Broker available_cash = 1,000 yuan (< 50,000), s1 has NO sellable positions -> both VC-7 & VC-9 fail!
    snap_low_cash = _make_credit_snap(
        clock_ref.now_us(),
        total_asset_e4=2_000_000_000,
        available_cash_e4=10_000_000,  # 1,000 yuan < 50,000 yuan due
        total_debt_e4=500_000_000,
        positions={},
    )
    app, _clock, _snaps = _setup_shared_credit_app(
        tmp_path,
        s1_cash_e4=1_000_000_000,
        s1_limit_e4=2_000_000_000,
        s1_pos_qty=0,
        open_contract_principal_e4=500_000_000,
        open_contract_due_day="20261223",  # <= 20261221 + 7d
        snap_result=snap_low_cash,
    )
    try:
        r27 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-27-no-exit",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert r27.order.state is OrderState.REJECTED
        assert r27.order.reject_code == E_ALLOC_FROZEN
        assert "NO_REPAY_EXIT" in (r27.order.reject_msg or "")
        assert _lock_row(app) is None

        # Verify NO_REPAY_EXIT block was persisted with blocked_ops = ["27"]
        blk = app.db.conn.execute(
            "SELECT reason, scope_key, severity, blocked_ops FROM alloc_credit_block "
            "WHERE account_id = 'acc_credit' AND reason = 'NO_REPAY_EXIT'"
        ).fetchone()
        assert blk is not None
        assert tuple(blk) == ("NO_REPAY_EXIT", "*", "TRANSIENT", '["27"]')
    finally:
        app.db.close()


# ---- 7. 4-line maint ratio gate & non-worsening deleveraging ----


def test_c3_maint_ratio_4line_gate_and_non_worsening_deleveraging(tmp_path: Path) -> None:
    clock_ref = _clock_at(21, 10, 0)
    # Maint ratio = 140% (14,000 bp): between emergency_bp (13,000) and block_bp (15,000)
    snap_140 = _make_credit_snap(
        clock_ref.now_us(),
        total_asset_e4=1_400_000_000,  # 140,000 yuan
        available_cash_e4=600_000_000,  # 60,000 yuan
        total_debt_e4=1_000_000_000,  # 100,000 yuan -> 140%
    )
    app, _clock, snaps = _setup_shared_credit_app(
        tmp_path,
        s1_cash_e4=1_500_000_000,
        s1_limit_e4=2_000_000_000,
        open_contract_principal_e4=1_000_000_000,
        snap_result=snap_140,
    )
    try:
        # Risk-increasing 27 rejected (< block_bp=150%)
        r27 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-27-maint140",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.MARGIN_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert r27.order.state is OrderState.REJECTED
        assert r27.order.reject_code == E_RISK_MARGIN_RATIO

        # Strictly non-worsening deleveraging DIRECT_REPAY(32) ALLOWED at 140% (140k-20k)/(100k-20k) = 150% >= 140%!
        r32 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-32-maint140",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=200_000_000,  # 20,000 yuan
            ),
        )
        assert r32.order.state is OrderState.SUBMITTING

        # Release lock and drop maint ratio below emergency_bp (125% < 130%) -> even 32 rejected!
        app.oms.settle_credit_order(
            r32.order.order_uid,
            fact_key="fin-32-140",
            source={"not_exec_e4": 200_000_000},
            legs=[CreditLegSpec(order_uid=r32.order.order_uid, not_exec_delta_e4=200_000_000)],
        )
        snaps["acc_credit"] = _make_credit_snap(
            clock_ref.now_us(),
            total_asset_e4=1_250_000_000,
            available_cash_e4=600_000_000,
            total_debt_e4=1_000_000_000,  # 125% < 130%
        )
        r32_emg = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-32-maint125",
                account_id="acc_credit",
                symbol="",
                biz=OrderBiz.DIRECT_REPAY,
                price_type=PriceType.LIMIT,
                amount_e4=200_000_000,
            ),
        )
        assert r32_emg.order.state is OrderState.REJECTED
        assert r32_emg.order.reject_code == E_RISK_MARGIN_RATIO
    finally:
        app.db.close()


# ------------------------------------------------------------------ 8. Generic settle_order forbidden on shared CREDIT


def test_c3_forbid_generic_settle_order_on_shared_credit(tmp_path: Path) -> None:
    app, _clock, _snaps = _setup_shared_credit_app(
        tmp_path,
        open_contract_principal_e4=100_000_000,
    )
    try:
        r31 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-31-no-generic-settle",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.SELL_TO_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        uid = r31.order.order_uid
        with pytest.raises(GatewayError) as exc:
            app.allocation.settle_order(
                uid,
                manual_qty=100,
                manual_amount_e4=10_000_000,
                request_id="req-forbid-1",
                actor="admin",
                note="attempt generic settle",
            )
        assert exc.value.code == E_INVALID_PARAM
        assert "credit_settle_order_forbidden" in str(exc.value.data)
        assert _lock_row(app)[1] == uid
    finally:
        app.db.close()


# ---- 9. Two-leg 31 FILL + single-UoW settlement + self-audit ----


def test_c3_two_leg_31_fill_and_settlement_with_self_audit(tmp_path: Path) -> None:
    app, _clock, _snaps = _setup_shared_credit_app(
        tmp_path,
        open_contract_principal_e4=100_000_000,
    )
    try:
        r31 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-31-fill",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.SELL_TO_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,  # 1,000 yuan; fee=5.51 yuan (55,100 e4) -> net=994.49 yuan (9,944,900 e4)
            ),
        )
        uid = r31.order.order_uid
        # Feed terminal FILLED order update + priced trade through real OMS single-UoW path
        acct = app.router.get("acc_credit")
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
                    traded_volume=100,
                    traded_amount=1000.0,
                    broker_op_type=31,
                    remark=r31.order.broker_tag,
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
                    trade_id="TR-31-1",
                    order_sys_id="SYS-31-1",
                    exchange="SH",
                    symbol="600519.SH",
                    price=10.0,
                    volume=100,
                    amount=1000.0,
                    op_type=31,
                    remark=r31.order.broker_tag,
                ),
                source="CALLBACK",
            )
        p_row = app.db.conn.execute(
            "SELECT fill_qty, principal_e4, fee_e4, net_generated_e4 FROM alloc_order_posted WHERE order_uid = ?",
            (uid,),
        ).fetchone()
        assert tuple(p_row) == (100, 10_000_000, 55_100, 9_944_900)

        # Cannot settle 31 while P_o = 9_944_900 != 0!
        with pytest.raises(GatewayError) as exc:
            app.oms.settle_credit_order(uid, fact_key="fin-31-early", source={"settled": True})
        assert exc.value.code == E_CONFLICT
        assert _lock_row(app)[1] == uid

        # Apply REPAY fact consuming P_o = 9_944_900 -> principal -9_944_900, pending -9_944_900
        app.oms.apply_credit_fact(
            account_id="acc_credit",
            fact_key="rep-31-1",
            kind="REPAY",
            order_uid=uid,
            source={"repaid_e4": 9_944_900},
            legs=[
                CreditLegSpec(
                    contract_key="K-1",
                    owner="s1",
                    order_uid=uid,
                    principal_delta_e4=-9_944_900,
                    pending_delta_e4=-9_944_900,
                )
            ],
        )
        # Now P_o == 0 -> settle_credit_order succeeds and releases lock!
        fin = app.oms.settle_credit_order(uid, fact_key="fin-31-ok", source={"settled": True})
        assert fin.fact_id > 0
        assert _lock_row(app) is None

        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()


# ------------------------------------------------------------------ 10. Credit EOD rollover: all-or-nothing per symbol


def test_c3_credit_eod_rollover_all_or_nothing_per_symbol(tmp_path: Path) -> None:
    app, clock, _snaps = _setup_shared_credit_app(tmp_path, s1_pos_qty=0, s2_pos_qty=0)
    try:
        now = clock.now_us()
        # Seed 2 symbols on acc_credit:
        #   600519.SH: s1 total=200 sellable=100 (locked 100), s2 total=100 sellable=0 (locked 100)
        #              => claims_sell_before=100, to_unlock=200; broker=250 -> surplus=150 < 200 -> UNLOCK ZERO!
        #   000001.SZ: s1 total=100 sellable=0 (locked 100); broker=100 -> surplus=100 >= 100 -> UNLOCK ALL!
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "INSERT INTO alloc_pos("
                "account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
                "VALUES('acc_credit', 's1', '600519.SH', 200, 100, 20000000, 0, ?)",
                (now,),
            )
            uow.execute(
                "INSERT INTO alloc_pos("
                "account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
                "VALUES('acc_credit', 's2', '600519.SH', 100, 0, 10000000, 0, ?)",
                (now,),
            )
            uow.execute(
                "INSERT INTO alloc_pos("
                "account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
                "VALUES('acc_credit', 's1', '000001.SZ', 100, 0, 1000000, 0, ?)",
                (now,),
            )

        snap = PhysicalSnapshot(
            account_id="acc_credit",
            req_start_us=now + 10,
            available_cash_e4=1_000_000_000,
            frozen_cash_e4=0,
            positions={
                "600519.SH": PhysicalPosition(symbol="600519.SH", total_qty=300, available_qty=250),
                "000001.SZ": PhysicalPosition(symbol="000001.SZ", total_qty=100, available_qty=100),
            },
        )
        rolled = app.allocation.rollover_account_day("acc_credit", new_day="20261222", snap=snap, now_us=now + 20)
        assert rolled == 1  # ONLY 000001.SZ unlocked; 600519.SH unlocked ZERO owners!

        pos_map = {
            (str(r[0]), str(r[1])): (int(r[2]), int(r[3]))
            for r in app.db.conn.execute(
                "SELECT owner, symbol, total_qty, sellable_qty FROM alloc_pos WHERE account_id = 'acc_credit'"
            )
        }
        assert pos_map[("s1", "000001.SZ")] == (100, 100)
        assert pos_map[("s1", "600519.SH")] == (200, 100)  # unchanged!
        assert pos_map[("s2", "600519.SH")] == (100, 0)  # unchanged!

        frz = app.db.conn.execute(
            "SELECT symbol, reason, side FROM alloc_freeze WHERE account_id = 'acc_credit'"
        ).fetchall()
        assert [(str(r[0]), str(r[1]), str(r[2])) for r in frz] == [("600519.SH", "ROLLOVER_UNCONFIRMED", "SELL")]
    finally:
        app.db.close()


# ---- 11. C2 R1 advisories: repaid_e4 & ADMIN lock pre-check ----


def test_c3_c2_r1_advisories_repaid_e4_and_admin_lock_precheck(tmp_path: Path) -> None:
    app, clock, _snaps = _setup_shared_credit_app(tmp_path, open_contract_principal_e4=100_000_000)
    try:
        # Advisory 1a: REPAY without repaid_e4 -> fail-closed E_INVALID_PARAM
        with pytest.raises(GatewayError) as exc:
            app.oms.apply_credit_fact(
                account_id="acc_credit",
                fact_key="rep-missing-field",
                kind="REPAY",
                source={"note": "no repaid_e4"},
                legs=[CreditLegSpec(contract_key="K-1", owner="s1", principal_delta_e4=-10_000)],
            )
        assert exc.value.code == E_INVALID_PARAM

        # Advisory 1b: REPAY with mismatched repaid_e4 -> fail-closed E_INVALID_PARAM
        with pytest.raises(GatewayError) as exc:
            app.oms.apply_credit_fact(
                account_id="acc_credit",
                fact_key="rep-mismatch",
                kind="REPAY",
                source={"repaid_e4": 999},
                legs=[CreditLegSpec(contract_key="K-1", owner="s1", principal_delta_e4=-10_000)],
            )
        assert exc.value.code == E_INVALID_PARAM

        # Advisory 2a: LIMIT write without ADMIN lock -> clean GatewayError(E_CONFLICT) before DB trigger
        with pytest.raises(GatewayError) as exc:
            app.oms.apply_credit_fact(
                account_id="acc_credit",
                fact_key="lim-no-lock",
                kind="LIMIT",
                source={"op": "grant"},
                legs=[CreditLegSpec(owner="s1", limit_delta_e4=100_000)],
            )
        assert exc.value.code == E_CONFLICT
        assert exc.value.data == {"reason": "admin_lock_required"}

        # Advisory 2b: CORRECTION with legs without ADMIN or same-order ORDER lock -> GatewayError(E_CONFLICT)
        with pytest.raises(GatewayError) as exc:
            app.oms.apply_credit_fact(
                account_id="acc_credit",
                fact_key="corr-no-lock",
                kind="CORRECTION",
                source={"reason": "fix"},
                legs=[CreditLegSpec(contract_key="K-1", owner="s1", principal_delta_e4=-10_000)],
            )
        assert exc.value.code == E_CONFLICT
        assert exc.value.data == {"reason": "credit_lock_required"}
        _ = clock
    finally:
        app.db.close()


# ------------------------------------------------------------------ 12. Default OFF & op_type mismatch & terms parsing


def test_c3_credit_enabled_default_off_and_op_type_mismatch_alert(tmp_path: Path) -> None:
    import sqlite3

    clock_ref = _clock_at(21, 10, 0)
    # credit_enabled=False -> SA-5 trigger / StrategyRegistry refuses activating shared CREDIT account by default!
    caps_off = _verified_s1_caps(clock_ref.now_us(), credit_enabled=False)
    with pytest.raises((ConfigError, sqlite3.IntegrityError)):
        _setup_shared_credit_app(tmp_path / "off", caps=caps_off)

    # Layer 2 state_machine: broker_op_type != order.op_type raises CREDIT_OP_TYPE_MISMATCH alert
    app, _clock, _snaps = _setup_shared_credit_app(tmp_path / "on")
    try:
        r33 = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-33-opcheck",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        o33 = app.oms.orders[r33.order.order_uid]
        assert parse_credit_terms(o33.credit_terms_json) == ("CASH", 10_000)
        _upd, alerts = apply_order_obs_ex(
            o33,
            BrokerOrderObs(
                order_sys_id="SYS-33-MISMATCH",
                exchange="SH",
                symbol="600519.SH",
                status=STATUS_SUCCEEDED,
                traded_volume=100,
                broker_op_type=27,  # mismatched vs 33!
                remark=o33.broker_tag,
            ),
            ObsKey(1, 1, 0),
        )
        assert "CREDIT_OP_TYPE_MISMATCH" in alerts
    finally:
        app.db.close()


# ------------------------------------------------------------------ 13. Rule 6c odd-lot & 31 negative-net two-leg fill


def test_c3_odd_lot_6c_and_31_negative_net_two_leg_fill(tmp_path: Path) -> None:
    app, clock, _snaps = _setup_shared_credit_app(
        tmp_path,
        s1_pos_qty=200,
        open_contract_principal_e4=100_000_000,
    )
    try:
        # Rule 6c: physical total is 1000 (odd-lot = 0), so selling 101 shares MUST be rejected (E_ALLOC_QTY)!
        app.cache.set_snapshot_direct(
            "acc_credit",
            asset=CreditAsset(
                account_id="acc_credit",
                account_type="CREDIT",
                total_asset_e4=2_000_000_000,
                available_cash_e4=1_000_000_000,
                frozen_cash_e4=0,
                total_debt_e4=100_000_000,
                obs_us=clock.now_us(),
            ),
            positions=[
                Position(
                    account_id="acc_credit",
                    symbol="600519.SH",
                    total_qty=1000,
                    available_qty=1000,
                    obs_us=clock.now_us(),
                )
            ],
            req_start_us=clock.now_us(),
            link_epoch=1,
        )
        r_odd = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-31-oddlot",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.SELL_TO_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=101,
            ),
        )
        assert r_odd.order.state is OrderState.REJECTED
        assert _lock_row(app) is None

        # 31 negative-net fill (rev5 R3.6/R4.6): sell 1 share @ 1 yuan when phys odd-lot == 1
        app.cache.set_snapshot_direct(
            "acc_credit",
            asset=CreditAsset(
                account_id="acc_credit",
                account_type="CREDIT",
                total_asset_e4=2_000_000_000,
                available_cash_e4=1_000_000_000,
                frozen_cash_e4=0,
                total_debt_e4=100_000_000,
                obs_us=clock.now_us(),
            ),
            positions=[
                Position(
                    account_id="acc_credit",
                    symbol="600519.SH",
                    total_qty=1001,
                    available_qty=1001,
                    obs_us=clock.now_us(),
                )
            ],
            req_start_us=clock.now_us(),
            link_epoch=1,
        )
        cash_before = int(
            app.db.conn.execute(
                "SELECT cash_e4 FROM alloc_owners WHERE account_id = 'acc_credit' AND owner = 's1'"
            ).fetchone()[0]
        )
        r_neg = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-31-negnet",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.SELL_TO_REPAY,
                price_type=PriceType.LIMIT,
                price_e4=10_000,  # 1 yuan
                qty=1,
            ),
        )
        assert r_neg.order.state is OrderState.SUBMITTING
        uid = r_neg.order.order_uid
        acct = app.router.get("acc_credit")
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow,
                acct,
                BrokerOrderDTO(
                    broker_account_id="9990001",
                    order_sys_id="SYS-31-NEG",
                    exchange="SH",
                    symbol="600519.SH",
                    status=STATUS_SUCCEEDED,
                    traded_volume=1,
                    traded_amount=1.0,
                    broker_op_type=31,
                    remark=r_neg.order.broker_tag,
                ),
                ObsKey(1, 5, 0),
                source="CALLBACK",
            )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_trade(
                uow,
                acct,
                BrokerTradeDTO(
                    broker_account_id="9990001",
                    trade_id="TR-31-NEG",
                    order_sys_id="SYS-31-NEG",
                    exchange="SH",
                    symbol="600519.SH",
                    price=1.0,
                    volume=1,
                    amount=1.0,
                    op_type=31,
                    remark=r_neg.order.broker_tag,
                ),
                source="CALLBACK",
            )
        # R3.6/R4.6 exact vector: a=10_000, f=50_006 -> net=-40_006 -> ΔC=-40_006, net_generated_e4=0, P_o=0!
        cash_after = int(
            app.db.conn.execute(
                "SELECT cash_e4 FROM alloc_owners WHERE account_id = 'acc_credit' AND owner = 's1'"
            ).fetchone()[0]
        )
        assert cash_after - cash_before == -40_006
        p_row = app.db.conn.execute(
            "SELECT fill_qty, principal_e4, fee_e4, net_generated_e4 FROM alloc_order_posted WHERE order_uid = ?",
            (uid,),
        ).fetchone()
        assert tuple(p_row) == (1, 10_000, 50_006, 0)

        # Because P_o == 0, 31 settles cleanly and releases lock, passing full self-audit!
        fin = app.oms.settle_credit_order(uid, fact_key="fin-31-neg", source={"settled": True})
        assert fin.fact_id > 0
        assert _lock_row(app) is None
        rep = app.allocation.run_self_audit(enter_safe_mode_on_failure=False)
        assert rep.ok is True, rep.failures
    finally:
        app.db.close()


# ---- 14. H1 regression: alloc_freeze & effective_frozen_sides enforced on shared CREDIT ----


def test_c3_h1_alloc_freeze_blocks_all_shared_credit_orders(tmp_path: Path) -> None:
    app, clock, _snaps = _setup_shared_credit_app(
        tmp_path,
        s1_pos_qty=500,
        open_contract_principal_e4=100_000_000,
    )
    try:
        now = clock.now_us()
        # Seed exact R1 probe freezes: MANUAL(600519.SH, BOTH) + NEGATIVE(*, BUY)
        with UnitOfWork(app.db) as uow:
            app.allocation.add_freeze_in_uow(
                uow,
                account_id="acc_credit",
                symbol="600519.SH",
                reason="MANUAL",
                side="BOTH",
                actor="op",
                now_us=now,
            )
            app.allocation.add_freeze_in_uow(
                uow,
                account_id="acc_credit",
                symbol="*",
                reason="NEGATIVE",
                side="BUY",
                actor="system",
                now_us=now,
            )

        # All 5 shared CREDIT businesses (33, 27, 34, 31 on 600519.SH, plus 32 DIRECT_REPAY)
        # MUST be rejected with E_ALLOC_FROZEN, local-reject phase=NULL, and ZERO lock!
        for cid, biz, kw in [
            ("cid-frz-33", OrderBiz.COLLATERAL_BUY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-frz-27", OrderBiz.MARGIN_BUY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-frz-34", OrderBiz.COLLATERAL_SELL, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-frz-31", OrderBiz.SELL_TO_REPAY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-frz-32", OrderBiz.DIRECT_REPAY, {"symbol": "", "amount_e4": 10_000_000}),
        ]:
            res = app.oms.place_order(
                _caller("s1"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id=cid,
                    account_id="acc_credit",
                    biz=biz,
                    price_type=PriceType.LIMIT,
                    **kw,
                ),
            )
            assert res.order.state is OrderState.REJECTED, f"{biz.value} bypassed alloc_freeze"
            assert res.order.reject_code == E_ALLOC_FROZEN
            row = app.db.conn.execute(
                "SELECT credit_phase, sent_us, fee_ver FROM orders WHERE order_uid = ?",
                (res.order.order_uid,),
            ).fetchone()
            assert tuple(row) == (None, None, None)
            assert _lock_row(app) is None

        # NEGATIVE(*, BUY) also blocks BUY(33) on another symbol 000001.SZ
        res_other_buy = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-frz-33-other",
                account_id="acc_credit",
                symbol="000001.SZ",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert res_other_buy.order.state is OrderState.REJECTED
        assert res_other_buy.order.reject_code == E_ALLOC_FROZEN

        # Clearing persisted freezes, then adding in-memory _temp_restricted (RESTORE_DEFERRED on *)
        # MUST also reject 33 and 32 via effective_frozen_sides!
        with UnitOfWork(app.db) as uow:
            uow.execute("DELETE FROM alloc_freeze WHERE account_id = 'acc_credit'")
        app.allocation._temp_restricted.add(("acc_credit", "*", "BOTH"))
        for cid, biz, kw in [
            ("cid-tmp-33", OrderBiz.COLLATERAL_BUY, {"symbol": "600519.SH", "price_e4": 100_000, "qty": 100}),
            ("cid-tmp-32", OrderBiz.DIRECT_REPAY, {"symbol": "", "amount_e4": 10_000_000}),
        ]:
            res_tmp = app.oms.place_order(
                _caller("s1"),
                PlaceOrderCmd(
                    strategy_id="s1",
                    client_order_id=cid,
                    account_id="acc_credit",
                    biz=biz,
                    price_type=PriceType.LIMIT,
                    **kw,
                ),
            )
            assert res_tmp.order.state is OrderState.REJECTED
            assert res_tmp.order.reject_code == E_ALLOC_FROZEN
            assert _lock_row(app) is None

        # Clearing temp restriction restores normal admission
        app.allocation._temp_restricted.clear()
        res_ok = app.oms.place_order(
            _caller("s1"),
            PlaceOrderCmd(
                strategy_id="s1",
                client_order_id="cid-unfrozen-33",
                account_id="acc_credit",
                symbol="600519.SH",
                biz=OrderBiz.COLLATERAL_BUY,
                price_type=PriceType.LIMIT,
                price_e4=100_000,
                qty=100,
            ),
        )
        assert res_ok.order.state is OrderState.SUBMITTING
    finally:
        app.db.close()
