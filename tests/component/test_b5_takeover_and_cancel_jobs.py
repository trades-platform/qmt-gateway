"""Batch B5 component/integration tests:
1. R3 sign-off rule ②: invalid/stale confirm_takeover (old session, stale run_id / stopping, retired round)
   MUST be rejected WITHOUT revoking the currently valid takeover confirmation; valid round's order STILL passes!
2. Multi-batch unresolved cid confirm (unresolved_total completeness, same-round replay, conflict on mutated params,
   basis/missing_orders checks, intent_checks persistence & resolution).
3. Reconnect storm NEVER resets/extends absolute t0 takeover deadline; timeout enqueues TAKEOVER cancel job,
   emits CRITICAL STRATEGY_TAKEOVER_TIMEOUT, and blocks late confirm with cancel_in_progress.
4. Unified no_cancel_windows (09:21) defers direct/DEFERRED/cancel-job cancels into WAITING_BROKER, survives
   Gateway restart with safe_to_shutdown=False, flushes after 09:25, retries FAILED cancel after 2s backoff with
   a fresh cancel_uid (never stuck on stale dedup), and transitions to DONE + safe_to_shutdown=True.
5. safe_to_shutdown 4 conditions (live cancel jobs, open orders on stopped/leave-grace sids, active takeover
   deadlines / disconnect grace timers, pending start/restart/switch_wait/runtime backoff) + stop-all scans
   already-stopped sids too.
6. Config-switch barrier (R§9.4): removing an account with open orders enters switch_wait, blocks new orders
   (config_switching), invalidates old takeover confirmation, drains under OLD scope, rejects start/restart
   (switch_pending), survives Gateway restart (requiring post-restart full recon), and completes cleanly.
7. Same-UoW auto-breaker PAUSE cancel job (from B2) is picked up and executed to DONE by B5 CancelJobExecutor.
8. B4 R2 carry-overs in StrategyRegistry: prior-day exclusive unproven order does NOT trap enable_allocation in
   ENABLING; cancel_enable_allocation restores pre-enable trading state without suspending prior traders.
"""

from __future__ import annotations

import asyncio
import datetime
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.app import GatewayApp
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_ACCOUNT_NOT_READY,
    E_CONFLICT,
    E_IDEMPOTENCY_CONFLICT,
    E_QMT_CANCEL_FAILED,
    E_RISK_BLACKLIST,
    E_TAKEOVER_PENDING,
    STATUS_CANCELED,
    STATUS_REPORTED,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.cancel_jobs import ShutdownBlocker, enqueue_cancel_job, list_live_cancel_jobs
from qmt_gateway.core.strategy_registry import AllocConfig, StrategyRevConfig
from qmt_gateway.core.takeover import TakeoverConfirmRequest, UnresolvedIntentItem
from qmt_gateway.domain.enums import AccountReadiness, CancelState, OrderBiz, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey, StockAsset
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.dto import BrokerOrderDTO
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork

AGENT_TOKEN = "agent_token_0123456789_abcdef_0123456789"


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
        self.futures: list[asyncio.Future[dict[str, Any]]] = []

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
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self.futures.append(fut)
        return rid, fut

    def fail_all(self, *_args: Any, **_kwargs: Any) -> None:
        return None


class _FakeLink:
    def __init__(self, agent_id: str = "htsc-01", link_epoch: int = 1) -> None:
        self.agent_id = agent_id
        self.instance_id = "inst-1"
        self.instance_gen = 1
        self.link_epoch = link_epoch
        self.codec = "json"
        self.session = _FakeSession()
        self.rpc = _FakeRpc()

    def p_acc(self, acct: Any) -> dict[str, Any]:
        return {"broker_account_id": acct.broker_account_id, "account_type": acct.account_type.value}


def _clock_at(hour: int = 10, minute: int = 0, day: int = 22) -> FakeClock:
    tz = datetime.timezone(datetime.timedelta(hours=8))
    dt = datetime.datetime(2026, 12, day, hour, minute, tzinfo=tz)
    return FakeClock(now_us=int(dt.timestamp() * 1_000_000))


def _yaml(db_path: Path, backup_dir: Path, *, extra: str = "") -> str:
    return (
        'node_id: "1"\n'
        "database:\n"
        f'  path: "{db_path}"\n'
        f'  backup_dir: "{backup_dir}"\n'
        "agent_listen:\n"
        '  endpoints: ["tcp://127.0.0.1:0"]\n'
        "agents:\n"
        f'  htsc-01: {{provider: htsc, auth_token: "{AGENT_TOKEN}"}}\n'
        "accounts:\n"
        '  acc_a: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}\n'
        '  acc_b: {agent_id: htsc-01, broker_account_id: "8880002", account_type: STOCK}\n'
        'calendar:\n  open_days: ["20261222", "20261223"]\n'
        "strategy_runner:\n"
        "  takeover_timeout_s: 60\n"
        "  cancel_job_per_sec: 20\n"
        f"{extra}"
    )


def _attach_ready(app: GatewayApp, *, link_epoch: int = 1) -> _FakeLink:
    link = _FakeLink("htsc-01", link_epoch=link_epoch)
    app.agents._links["htsc-01"] = link  # type: ignore[assignment]
    for acc_id in ("acc_a", "acc_b"):
        app.agents.set_account_state(acc_id, AccountReadiness.READY, reason="test")
        app.cache.set_snapshot_direct(
            acc_id,
            asset=StockAsset(
                account_id=acc_id,
                account_type="STOCK",
                available_cash_e4=5_000_000_000,
                frozen_cash_e4=0,
                obs_us=app.clock.now_us(),
            ),
            positions=[],
            req_start_us=app.clock.now_us(),
            link_epoch=link_epoch,
        )
    return link


def _ctx(sid: str, *accs: str, takeover_id: str | None = None) -> CallerContext:
    return CallerContext(
        caller_id=f"strategy:{sid}",
        caller_kind="strategy",
        allowed_accounts=frozenset(accs),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
        takeover_id=takeover_id,
    )


def _cmd(
    sid: str,
    cid: str,
    acc: str,
    sym: str = "600000.SH",
    *,
    px: int = 100_000,
    qty: int = 100,
    takeover_id: str | None = None,
) -> PlaceOrderCmd:
    return PlaceOrderCmd(
        strategy_id=sid,
        client_order_id=cid,
        account_id=acc,
        biz=OrderBiz.BUY,
        symbol=sym,
        qty=qty,
        price_type=PriceType.LIMIT,
        price_e4=px,
        takeover_id=takeover_id,
    )


# ---- 1. R3 sign-off rule ②: invalid/stale confirm NEVER revokes valid confirmation ----


async def test_b5_r3_rule2_stale_confirm_never_revokes_valid_confirmation(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r3.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s_m",
            StrategyRevConfig(
                kind="managed",
                mode="live",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                entry="strategies.demo:Demo",
            ),
            request_id="cr-sm",
            actor="op",
            publish=True,
        )
        reg.update_desired_action(
            "s_m",
            desired="running",
            action="none",
            expected_rev=0,
            expected_run_id=None,
            target_rev=1,
            run_id="run-1",
            actor="op",
        )

        # Unconfirmed place_order MUST fail with E_TAKEOVER_PENDING (4018) and NOT persist
        with pytest.raises(GatewayError) as e_gate:
            app.oms.place_order(_ctx("s_m", "acc_a"), _cmd("s_m", "cid-unconf", "acc_a"))
        assert e_gate.value.code == E_TAKEOVER_PENDING
        assert app.oms.repo.find_uid_by_cid("s_m", "cid-unconf") is None

        # Round 1 confirms cleanly on sess-1 / run-1, then Round 2 supersedes Round 1 (so tk-1 is retired)
        app.takeover.on_session_active("s_m", "sess-1")
        r1 = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s_m",
                session_id="sess-1",
                takeover_id="tk-1",
                run_id="run-1",
            )
        )
        assert r1.accepted is True and r1.round == 1

        r2 = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s_m",
                session_id="sess-1",
                takeover_id="tk-2",
                run_id="run-1",
            )
        )
        assert r2.accepted is True and r2.round == 2

        # Probe A: carrying_session_id != session_id -> stale_session, MUST NOT revoke tk-2!
        bad_a = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-old",
                strategy_id="s_m",
                session_id="sess-1",
                takeover_id="tk-bad-a",
                run_id="run-1",
            )
        )
        assert bad_a.accepted is False and bad_a.reason == "stale_session"
        assert app.takeover.confirmed_takeover_id("s_m") == "tk-2"

        # Probe B: old session carrying matching param session_id != active sess-1 -> stale_session, MUST NOT revoke!
        bad_b = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-old",
                strategy_id="s_m",
                session_id="sess-old",
                takeover_id="tk-bad-b",
                run_id="run-1",
            )
        )
        assert bad_b.accepted is False and bad_b.reason == "stale_session"
        assert app.takeover.confirmed_takeover_id("s_m") == "tk-2"

        # Probe C: stale run_id on current session -> stale_run, MUST NOT revoke tk-2!
        bad_c = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s_m",
                session_id="sess-1",
                takeover_id="tk-bad-c",
                run_id="run-OLD",
            )
        )
        assert bad_c.accepted is False and bad_c.reason == "stale_run"
        assert app.takeover.confirmed_takeover_id("s_m") == "tk-2"

        # Probe D: retired takeover_id (tk-1) -> stale_session, MUST NOT revoke tk-2!
        bad_d = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s_m",
                session_id="sess-1",
                takeover_id="tk-1",
                run_id="run-1",
            )
        )
        assert bad_d.accepted is False and bad_d.reason == "stale_session"
        assert app.takeover.confirmed_takeover_id("s_m") == "tk-2"

        # MANDATORY POST-CONDITION: current round tk-2's legitimate order STILL passes takeover gate!
        ok_res = app.oms.place_order(
            _ctx("s_m", "acc_a"), _cmd("s_m", "cid-legit", "acc_a", takeover_id="tk-2")
        )
        assert ok_res.order.order_uid > 0

        # Same-cid idempotent retry passes even if takeover_id is omitted (§5.1)!
        dup = app.oms.place_order(_ctx("s_m", "acc_a"), _cmd("s_m", "cid-legit", "acc_a"))
        assert dup.duplicate is True and dup.order.order_uid == ok_res.order.order_uid

        # Wrong takeover_id on a NEW order is rejected with E_TAKEOVER_PENDING
        with pytest.raises(GatewayError) as e_wrong:
            app.oms.place_order(_ctx("s_m", "acc_a"), _cmd("s_m", "cid-new", "acc_a", takeover_id="tk-1"))
        assert e_wrong.value.code == E_TAKEOVER_PENDING
    finally:
        app.db.close()


# ---- 2. Multi-batch unresolved cid confirm + basis / missing_orders / idempotency ----


async def test_b5_multibatch_unresolved_cids_basis_and_idempotent_replay(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "mb.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        app.strategy_registry.create_strategy(
            "s_ext",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-ext",
            actor="op",
            publish=True,
        )
        app.takeover.on_session_active("s_ext", "sess-e1")

        # Stale basis check -> rejected with stale_basis
        bad_basis = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s_ext",
                session_id="sess-e1",
                takeover_id="tk-basis",
                basis={"effective_rev": 99},
            )
        )
        assert bad_basis.accepted is False and bad_basis.reason == "stale_basis"

        # Multi-batch unresolved (unresolved_total=2): batch 1 MUST return collecting (NOT confirm early!)
        item1 = UnresolvedIntentItem("u-1", "acc_a", "600000.SH", "BUY", 100, 100_000)
        item2 = UnresolvedIntentItem("u-2", "acc_a", "600000.SH", "BUY", 200, 100_000)
        b1 = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s_ext",
                session_id="sess-e1",
                takeover_id="tk-mb1",
                basis={"effective_rev": 1},
                unresolved=[item1],
                unresolved_total=2,
                batch_seq=1,
            )
        )
        assert b1.accepted is False and b1.reason == "collecting" and b1.collected_unresolved == 1
        assert app.takeover.is_confirmed("s_ext") is False

        # Same round with mutated params raises E_IDEMPOTENCY_CONFLICT
        with pytest.raises(GatewayError) as e_idem:
            app.takeover.confirm_takeover(
                TakeoverConfirmRequest(
                    carrying_session_id="sess-e1",
                    strategy_id="s_ext",
                    session_id="sess-e1",
                    takeover_id="tk-mb1",
                    basis={"effective_rev": 1},
                    unresolved=[item2],
                    unresolved_total=3,
                )
            )
        assert e_idem.value.code == E_IDEMPOTENCY_CONFLICT

        # Batch 2 completes collection -> both cids persisted as OPEN in intent_checks -> unresolved_intents
        b2 = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s_ext",
                session_id="sess-e1",
                takeover_id="tk-mb1",
                basis={"effective_rev": 1},
                unresolved=[item2],
                unresolved_total=2,
                batch_seq=2,
            )
        )
        assert b2.accepted is False and b2.reason == "unresolved_intents"
        assert b2.unresolved_cids == ("u-1", "u-2")

        # Same-round retry replays cached result
        b2_rep = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s_ext",
                session_id="sess-e1",
                takeover_id="tk-mb1",
                basis={"effective_rev": 1},
                unresolved=[],
                unresolved_total=2,
            )
        )
        assert b2_rep.replayed is True and b2_rep.reason == "unresolved_intents"

        # Operator resolves both cids in intent_checks -> new round confirms!
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "UPDATE intent_checks SET state = 'NOT_SENT', actor = 'op', resolved_us = ? "
                "WHERE strategy_id = 's_ext'",
                (clock.now_us(),),
            )
        c1 = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s_ext",
                session_id="sess-e1",
                takeover_id="tk-mb2",
                basis={"effective_rev": 1},
                unresolved=[item1],
                unresolved_total=2,
            )
        )
        assert c1.accepted is False and c1.reason == "collecting"
        c2 = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s_ext",
                session_id="sess-e1",
                takeover_id="tk-mb2",
                basis={"effective_rev": 1},
                unresolved=[item2],
                unresolved_total=2,
            )
        )
        assert c2.accepted is True and app.takeover.confirmed_takeover_id("s_ext") == "tk-mb2"

        # Same-round retry replays accepted=True
        c2_rep = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s_ext",
                session_id="sess-e1",
                takeover_id="tk-mb2",
                basis={"effective_rev": 1},
                unresolved=[],
                unresolved_total=2,
            )
        )
        assert c2_rep.accepted is True and c2_rep.replayed is True

        # Place an open order -> new round omitting it in adopt_uids fails with missing_orders!
        ord_res = app.oms.place_order(
            _ctx("s_ext", "acc_a"), _cmd("s_ext", "cid-open", "acc_a", takeover_id="tk-mb2")
        )
        miss = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-e1",
                strategy_id="s_ext",
                session_id="sess-e1",
                takeover_id="tk-mb3",
                basis={"effective_rev": 1},
                adopt_uids=[],
            )
        )
        assert miss.accepted is False and miss.reason == "missing_orders"
        assert ord_res.order.order_uid in miss.missing_order_uids
    finally:
        app.db.close()


# ---- 3. Reconnect storm NEVER resets/extends absolute t0 deadline; timeout -> TAKEOVER job blocks late confirm ----


async def test_b5_reconnect_storm_never_extends_t0_and_timeout_blocks_late_confirm(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "storm.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        app.strategy_registry.create_strategy(
            "s_t0",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                disconnect_grace_ms=10_000,
                takeover_required=True,
            ),
            request_id="cr-t0",
            actor="op",
            publish=True,
        )
        app.takeover.on_session_active("s_t0", "sess-init")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-init",
                strategy_id="s_t0",
                session_id="sess-init",
                takeover_id="tk-init",
            )
        ).accepted is True
        ord_res = app.oms.place_order(
            _ctx("s_t0", "acc_a"), _cmd("s_t0", "cid-t0", "acc_a", takeover_id="tk-init")
        )

        # Disconnect arms t0 (grace=10s, takeover_timeout=60s -> takeover deadline = t0 + 70s)
        t0 = clock.mono()
        app.takeover.on_session_closed("s_t0", "sess-init")
        dls = app.takeover.active_deadlines()
        assert len(dls) == 1 and dls[0].t0_mono == pytest.approx(t0)

        # Simulate reconnect storm (5 reconnect/disconnect loops over 55s): t0 MUST NEVER move!
        for i in range(5):
            clock.advance(11.0)
            app.takeover.on_session_active("s_t0", f"sess-flap-{i}")
            app.takeover.tick()
            app.takeover.on_session_closed("s_t0", f"sess-flap-{i}")
            dls_now = app.takeover.active_deadlines()
            assert len(dls_now) == 1 and dls_now[0].t0_mono == pytest.approx(t0)

        # Reconnect at t0+65s (still before t0+70s) and advance past t0+70s without confirming
        clock.advance(10.0)  # t0 + 65s
        app.takeover.on_session_active("s_t0", "sess-late")
        app.takeover.tick()
        assert not any(j.kind == "TAKEOVER" for j in app.cancel_jobs.live_jobs())

        clock.advance(6.0)  # t0 + 71s >= t0 + 70s -> fires TAKEOVER cancel job + CRITICAL alert!
        app.takeover.tick()
        jobs = app.cancel_jobs.live_jobs()
        assert any(j.kind == "TAKEOVER" and j.scope == "STRATEGY" and j.scope_id == "s_t0" for j in jobs)
        assert any(a.code == "STRATEGY_TAKEOVER_TIMEOUT" and a.level == "CRITICAL" for a in app.alerts.recent(20))

        # Late confirm_takeover MUST be rejected with cancel_in_progress (mutual exclusion!)
        late = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-late",
                strategy_id="s_t0",
                session_id="sess-late",
                takeover_id="tk-late",
                adopt_uids=[ord_res.order.order_uid],
            )
        )
        assert late.accepted is False and late.reason == "cancel_in_progress"
    finally:
        app.db.close()


# ---- 4. Unified no_cancel_windows (09:21) + WAITING_BROKER + restart + FAILED retry -> DONE ----


async def test_b5_no_cancel_window_waiting_broker_restart_and_failed_retry(tmp_path: Path) -> None:
    # Start at 09:21 (inside 09:20-09:25 no_cancel_windows!) with session_guard=enforce
    clock = _clock_at(9, 21)
    db_path = tmp_path / "ncw.db"
    bkp_dir = tmp_path / "bkp"
    cfg = load_config_text(_yaml(db_path, bkp_dir, extra='risk:\n  session_guard: "enforce"\n'))
    app1 = GatewayApp(cfg, clock=clock)
    try:
        link1 = _attach_ready(app1)
        app1.strategy_registry.create_strategy(
            "s_ncw",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-ncw",
            actor="op",
            publish=True,
        )
        app1.takeover.on_session_active("s_ncw", "sess-1")
        assert app1.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1", strategy_id="s_ncw", session_id="sess-1", takeover_id="tk-1",
            )
        ).accepted is True
        r = app1.oms.place_order(_ctx("s_ncw", "acc_a"), _cmd("s_ncw", "cid-ncw", "acc_a", takeover_id="tk-1"))
        uid = r.order.order_uid
        with UnitOfWork(app1.db) as uow:
            app1.oms.ingest_order(
                uow, app1.router.get("acc_a"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-ncw", exchange="SH",
                    symbol="600000.SH", status=STATUS_REPORTED, volume=100,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0), "CALLBACK",
            )
        link1.rpc.sent.clear()

        # Enqueue STOP cancel job at 09:21 -> order defers (DEFERRED), job stays OPEN (has broker_order_id), ZERO RPC!
        with UnitOfWork(app1.db) as uow:
            jid = enqueue_cancel_job(
                uow, kind="STOP", scope="STRATEGY", scope_id="s_ncw", actor="op", now_us=clock.now_us(),
            )
        app1.cancel_jobs.tick(force=True)
        assert app1.oms.orders[uid].cancel_state is CancelState.DEFERRED
        assert not any(m == "cancel_order" for m, _ in link1.rpc.sent)
        live1 = list_live_cancel_jobs(app1.db.conn)
        assert len(live1) == 1 and live1[0].job_id == jid and live1[0].state == "OPEN"
        # safe_to_shutdown MUST be False while live cancel job & open order exist!
        readiness1 = app1.cancel_jobs.safe_to_shutdown()
        assert readiness1.safe is False
        assert any(b.code == "active_cancel_jobs" for b in readiness1.blockers)
    finally:
        app1.db.close()

    # Restart Gateway while still at 09:22 -> OPEN job + DEFERRED survive restart, safe_to_shutdown=False!
    clock.advance(60.0)  # 09:22
    app2 = GatewayApp(cfg, clock=clock)
    try:
        link2 = _attach_ready(app2, link_epoch=2)
        assert app2.oms.orders[uid].cancel_state is CancelState.DEFERRED
        assert app2.cancel_jobs.safe_to_shutdown().safe is False

        # Flush at 09:22 still blocked by no_cancel_windows!
        app2.oms.cancel_tick()
        assert not any(m == "cancel_order" for m, _ in link2.rpc.sent)

        # Advance past 09:25 (to 09:25:05) -> cancel_tick dispatches DEFERRED cancel to broker!
        clock.advance(185.0)  # 09:25:05
        app2.oms.cancel_tick()
        cancel_rpcs = [(m, p) for m, p in link2.rpc.sent if m == "cancel_order"]
        assert len(cancel_rpcs) == 1

        # Simulate broker rejecting first cancel -> CancelState.FAILED!
        first_fut = link2.rpc.futures[-1]
        first_fut.set_exception(GatewayError(E_QMT_CANCEL_FAILED, "transient broker error"))
        await asyncio.sleep(0)
        assert app2.oms.orders[uid].cancel_state is CancelState.FAILED

        # Job STAYS OPEN during 2s backoff (B5-03: has broker_order_id), does NOT immediately spam retry
        app2.cancel_jobs.tick(force=True)
        assert list_live_cancel_jobs(app2.db.conn)[0].state == "OPEN"
        assert len([m for m, _ in link2.rpc.sent if m == "cancel_order"]) == 1

        # After 2.5s backoff -> job retries with a BRAND-NEW cancel_uid (never stuck on stale dedup!)
        clock.advance(2.5)
        app2.cancel_jobs.tick(force=True)
        cancel_rpcs2 = [(m, p) for m, p in link2.rpc.sent if m == "cancel_order"]
        assert len(cancel_rpcs2) == 2

        # Broker confirms order CANCELLED -> next tick marks job DONE and safe_to_shutdown becomes True!
        with UnitOfWork(app2.db) as uow:
            app2.oms.ingest_order(
                uow, app2.router.get("acc_a"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-ncw", exchange="SH",
                    symbol="600000.SH", status=STATUS_CANCELED, volume=100, traded_volume=0,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(2, 5, 0), "CALLBACK",
            )
        app2.takeover.tick()
        app2.cancel_jobs.tick(force=True)
        assert app2.cancel_jobs.live_jobs() == []
        assert app2.cancel_jobs.safe_to_shutdown().safe is True
    finally:
        app2.db.close()


# ---- 5. safe_to_shutdown 4 conditions + stop-all scans already-stopped sids ----


async def test_b5_safe_to_shutdown_all_4_conditions_and_stop_all_scans_stopped_sids(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "shut.db", tmp_path / "bkp"))
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    try:
        app = svc._app
        _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s_stopped",
            StrategyRevConfig(
                kind="managed",
                mode="live",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                entry="strategies.demo:Demo",
            ),
            request_id="cr-st",
            actor="op",
            publish=True,
        )
        # Start strategy, confirm takeover, place open order, then set desired='stopped' (simulating exited child)
        reg.update_desired_action(
            "s_stopped", desired="running", action="none", expected_rev=0, expected_run_id=None,
            target_rev=1, run_id="run-s1", actor="op",
        )
        svc.on_strategy_session_active("s_stopped", "sess-s")
        assert svc.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-s", strategy_id="s_stopped", session_id="sess-s",
                takeover_id="tk-s", run_id="run-s1",
            )
        ).accepted is True
        r = await svc.place_order(_ctx("s_stopped", "acc_a"), _cmd("s_stopped", "cid-s", "acc_a", takeover_id="tk-s"))

        # Mark strategy desired='stopped' & simulate leave grace window active (even though process exited!)
        reg.update_desired_action(
            "s_stopped", desired="stopped", action="none", expected_rev=1, expected_run_id="run-s1",
            run_id=None, actor="op",
        )
        svc.bind_shutdown_grace_probe(lambda: ["s_stopped"])
        app.cancel_jobs.bind_runtime_blocker_probe(
            lambda: [ShutdownBlocker(code="runtime_backoff", detail="s_stopped in backoff")]
        )

        # safe_to_shutdown MUST be False with open_orders, disconnect_grace_active, runtime_backoff!
        sr = svc.safe_to_shutdown()
        assert sr.safe is False
        codes = {b.code for b in sr.blockers}
        assert {"open_orders", "disconnect_grace_active", "runtime_backoff"} <= codes

        # stop-all MUST scan already-stopped sids too and enqueue a STOP cancel job for s_stopped!
        jids = app.cancel_jobs.enqueue_stop_all(actor="op")
        assert len(jids) == 1
        jobs = app.cancel_jobs.live_jobs()
        assert jobs[0].scope == "STRATEGY" and jobs[0].scope_id == "s_stopped"

        # Clear grace, runtime blocker, and terminate the order -> safe_to_shutdown becomes True!
        svc.bind_shutdown_grace_probe(lambda: [])
        app.cancel_jobs.bind_runtime_blocker_probe(lambda: [])
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_a"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-s", exchange="SH",
                    symbol="600000.SH", status=STATUS_CANCELED, volume=100, traded_volume=0,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 3, 0), "CALLBACK",
            )
        app.takeover.tick()
        app.cancel_jobs.tick(force=True)
        assert svc.safe_to_shutdown().safe is True
    finally:
        await svc.stop(0.2)


# ---- 6. Config-switch barrier (R§9.4): blocks new orders, cleans OLD scope, survives restart ----


async def test_b5_config_switch_barrier_old_scope_cleanup_and_restart_survival(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    db_path = tmp_path / "sw.db"
    bkp_dir = tmp_path / "bkp"
    cfg = load_config_text(_yaml(db_path, bkp_dir))
    app1 = GatewayApp(cfg, clock=clock)
    try:
        link1 = _attach_ready(app1)
        reg = app1.strategy_registry
        reg.create_strategy(
            "s_sw",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a", "acc_b"),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-sw-1",
            actor="op",
            publish=True,
        )
        # Save rev 2 removing acc_b (restricted switch!)
        reg.save_config_revision(
            "s_sw",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            expected_config_rev=1,
            request_id="cr-sw-2",
            actor="op",
        )
        app1.takeover.on_session_active("s_sw", "sess-sw")
        assert app1.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-sw", strategy_id="s_sw", session_id="sess-sw", takeover_id="tk-sw",
            )
        ).accepted is True

        # Place an open order on acc_b (the account about to be removed)
        ord_b = app1.oms.place_order(
            _ctx("s_sw", "acc_a", "acc_b"), _cmd("s_sw", "cid-b", "acc_b", takeover_id="tk-sw")
        )
        with UnitOfWork(app1.db) as uow:
            app1.oms.ingest_order(
                uow, app1.router.get("acc_b"),
                BrokerOrderDTO(
                    broker_account_id="8880002", order_sys_id="brk-sw-b", exchange="SH",
                    symbol="600000.SH", status=STATUS_REPORTED, volume=100,
                    remark=ord_b.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0), "CALLBACK",
            )

        # Request restricted switch to rev 2 -> enters switch_wait, keeps effective_rev=1, enqueues STOP cancel job!
        sw_res = reg.request_config_switch(
            "s_sw", 2, expected_action_rev=0, expected_run_id=None, actor="op",
        )
        assert sw_res.switched is False
        assert sw_res.action == "switch_wait"
        assert sw_res.effective_rev == 1
        assert sw_res.cleanup_accounts == ("acc_b",)
        assert sw_res.cancel_job_id is not None

        # Takeover confirmation was invalidated immediately on switch_wait publish!
        assert app1.takeover.is_confirmed("s_sw") is False

        # New orders on BOTH acc_a and acc_b are blocked with config_switching!
        with pytest.raises(GatewayError) as e_blk:
            app1.oms.place_order(
                _ctx("s_sw", "acc_a", "acc_b"), _cmd("s_sw", "cid-new-a", "acc_a", takeover_id="tk-sw")
            )
        assert e_blk.value.code == E_ACCOUNT_NOT_READY and e_blk.value.data == {"reason": "config_switching"}

        # Starting/restarting while switch_wait is rejected with switch_pending!
        with pytest.raises(GatewayError) as e_sp:
            reg.update_desired_action(
                "s_sw", desired="running", action="start", expected_rev=1, expected_run_id=None,
                target_rev=1, actor="op",
            )
        assert e_sp.value.code == E_CONFLICT and e_sp.value.data == {"reason": "switch_pending"}

        # safe_to_shutdown is False during switch_wait!
        assert app1.cancel_jobs.safe_to_shutdown().safe is False

        # Executor cancels the order on removed acc_b under OLD scope!
        link1.rpc.sent.clear()
        app1.cancel_jobs.tick(force=True)
        assert any(m == "cancel_order" for m, _ in link1.rpc.sent)
    finally:
        app1.db.close()

    # Restart Gateway while switch_wait is still pending -> barrier persists and requires post-restart recon!
    app2 = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app2, link_epoch=2)
        snap2 = app2.strategy_registry.generation.strategies["s_sw"]
        assert snap2.desired.action == "switch_wait" and snap2.effective_rev == 1

        # Drain order on acc_b to terminal CANCELLED
        with UnitOfWork(app2.db) as uow:
            app2.oms.ingest_order(
                uow, app2.router.get("acc_b"),
                BrokerOrderDTO(
                    broker_account_id="8880002", order_sys_id="brk-sw-b", exchange="SH",
                    symbol="600000.SH", status=STATUS_CANCELED, volume=100, traded_volume=0,
                    remark=ord_b.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(2, 3, 0), "CALLBACK",
            )
        # Before acc_b completes post-restart full recon, switch MUST wait (recon_pending:acc_b)!
        pre_done = app2.strategy_registry.try_complete_config_switch(
            "s_sw", reconciled_accounts=app2.reconciler.reconciled_accounts
        )
        assert pre_done is not None and pre_done.switched is False
        assert "recon_pending:acc_b" in pre_done.blockers

        # Mark acc_b reconciled -> tick_switches completes switch atomically to rev 2!
        app2.reconciler.reconciled_accounts.add("acc_b")
        done_list = app2.strategy_registry.tick_switches(app2.reconciler.reconciled_accounts)
        assert len(done_list) == 1 and done_list[0].switched is True
        final_snap = app2.strategy_registry.generation.strategies["s_sw"]
        assert final_snap.effective_rev == 2
        assert final_snap.desired.action == "none" and final_snap.desired.desired == "stopped"
    finally:
        app2.db.close()


# ---- 7. Same-UoW auto-breaker PAUSE job (from B2) picked up & completed by B5 executor ----


async def test_b5_auto_breaker_pause_job_executed_to_done(tmp_path: Path) -> None:
    clock = _clock_at(10, 0)
    bl_extra = 'risk:\n  global:\n    blacklist: ["600999.SH"]\n'
    cfg = load_config_text(_yaml(tmp_path / "brk.db", tmp_path / "bkp", extra=bl_extra))
    app = GatewayApp(cfg, clock=clock)
    try:
        link = _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s_brk",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=False,
            ),
            request_id="cr-brk",
            actor="op",
            publish=True,
        )
        reg.update_limits(
            "s_brk", max_daily_buy_notional_e4=None, max_open_orders=None,
            max_consecutive_rejects=2, expected_limits_version=1, actor="op",
        )
        # Place 1 live open order on acc_a
        live = app.oms.place_order(_ctx("s_brk", "acc_a"), _cmd("s_brk", "cid-live", "acc_a", "600001.SH"))
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_a"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-live", exchange="SH",
                    symbol="600001.SH", status=STATUS_REPORTED, volume=100,
                    remark=live.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0), "CALLBACK",
            )
        link.rpc.sent.clear()

        # 2 blacklist rejects -> auto-breaker trips and inserts PAUSE cancel_job in same UoW!
        for i in range(2):
            rj = app.oms.place_order(_ctx("s_brk", "acc_a"), _cmd("s_brk", f"cid-bl-{i}", "acc_a", "600999.SH"))
            assert rj.order.reject_code == E_RISK_BLACKLIST
        jobs = app.cancel_jobs.live_jobs()
        assert len(jobs) == 1 and jobs[0].kind == "PAUSE" and jobs[0].scope_id == "s_brk"

        # B5 executor dispatches cancel_order for live open order
        app.cancel_jobs.tick(force=True)
        assert any(m == "cancel_order" for m, _ in link.rpc.sent)

        # Broker confirms live order cancelled -> executor marks PAUSE job DONE!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_a"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-live", exchange="SH",
                    symbol="600001.SH", status=STATUS_CANCELED, volume=100, traded_volume=0,
                    remark=live.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 3, 0), "CALLBACK",
            )
        app.cancel_jobs.tick(force=True)
        assert app.cancel_jobs.live_jobs() == []
    finally:
        app.db.close()


# ---- 8. B4 R2 carry-overs: prior-day exclusive unproven ignored; cancel_enable restores trading state ----


async def test_b5_b4_r2_carryovers_prior_day_unproven_and_cancel_enable_restore(tmp_path: Path) -> None:
    clock = _clock_at(10, 0, day=22)
    cfg = load_config_text(_yaml(tmp_path / "co.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s_co",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a", "acc_b"),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-co",
            actor="op",
            publish=True,
        )
        app.takeover.on_session_active("s_co", "sess-co")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-co", strategy_id="s_co", session_id="sess-co", takeover_id="tk-co",
            )
        ).accepted is True

        # Carry-over (a): Place an exclusive order on acc_a, backdate it to yesterday (20261221) as CANCELLED
        # with unproven_qty=100 & fee_ver=NULL -> MUST NOT trap enable_allocation in ENABLING!
        old_ord = app.oms.place_order(_ctx("s_co", "acc_a"), _cmd("s_co", "cid-yday", "acc_a", takeover_id="tk-co"))
        with UnitOfWork(app.db) as uow:
            uow.execute(
                "UPDATE orders SET state = 'CANCELLED', trading_day = '20261221', "
                "unproven_qty = 100, unproven_reason = 'FILL_QTY_MISSING', fee_ver = NULL "
                "WHERE order_uid = ?",
                (old_ord.order.order_uid,),
            )
        fs = reg.get_or_create_fee_schedule()
        aa_a = reg.enable_allocation(
            "acc_a", owners=["s_co"], alloc_cfg=AllocConfig(), fee_ver=fs.fee_ver,
            account_day=clock.trading_day(), request_id="en-a", actor="op",
        )
        assert aa_a.state == "ACTIVE"

        # Carry-over (b): On acc_b, place an open pre-share order -> enable_allocation enters ENABLING;
        # then cancel_enable_allocation MUST restore pre-enable trading right (trade_suspended=0)!
        pre_b = app.oms.place_order(_ctx("s_co", "acc_b"), _cmd("s_co", "cid-pre-b", "acc_b", takeover_id="tk-co"))
        aa_b = reg.enable_allocation(
            "acc_b", owners=["s_co"], alloc_cfg=AllocConfig(), fee_ver=fs.fee_ver,
            account_day=clock.trading_day(), request_id="en-b", actor="op",
        )
        assert aa_b.state == "ENABLING"

        aa_b_can = reg.cancel_enable_allocation("acc_b", expected_members_version=aa_b.members_version)
        assert aa_b_can.state == "DISABLED"
        assert aa_b_can.owners["s_co"].trade_suspended is False

        # s_co can immediately place a normal non-shared order on acc_b again (not trapped as suspended!)
        after_can = app.oms.place_order(
            _ctx("s_co", "acc_b"), _cmd("s_co", "cid-after-can", "acc_b", takeover_id="tk-co")
        )
        assert after_can.order.order_uid > pre_b.order.order_uid
    finally:
        app.db.close()


# ---- B5 R1 fix regression tests (B5-01 .. B5-03, #4, #5, #6) ----


async def test_b5_r1_01_basis_owner_seq_and_seq_epoch_against_real_tables(tmp_path: Path) -> None:
    """B5-01: owner_seq reads account_events.owner_strategy_id and seq_epoch reads meta.db_uuid."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_01.db", tmp_path / "bkp"))
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    try:
        app = svc._app
        _attach_ready(app)
        app.strategy_registry.create_strategy(
            "s_b1",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-b1",
            actor="op",
            publish=True,
        )
        svc.on_strategy_session_active("s_b1", "sess-1")
        # Confirm once with valid seq_epoch = svc.seq_epoch and owner_seq = 0
        ok0 = svc.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s_b1",
                session_id="sess-1",
                takeover_id="tk-0",
                basis={"seq_epoch": svc.seq_epoch, "owner_seq": {"acc_a": 0}},
            )
        )
        assert ok0.accepted is True

        # Place an order so account_events has seq >= 1 for (acc_a, owner_strategy_id='s_b1')
        ord_res = await svc.place_order(_ctx("s_b1", "acc_a"), _cmd("s_b1", "cid-ev1", "acc_a", takeover_id="tk-0"))
        cur_seq = int(
            app.db.conn.execute(
                "SELECT COALESCE(MAX(seq), 0) FROM account_events "
                "WHERE account_id = 'acc_a' AND owner_strategy_id = 's_b1'"
            ).fetchone()[0]
        )
        assert cur_seq >= 1

        # Stale owner_seq (< cur_seq) -> stale_basis
        bad_seq = svc.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s_b1",
                session_id="sess-1",
                takeover_id="tk-stale-seq",
                basis={"seq_epoch": svc.seq_epoch, "owner_seq": {"acc_a": cur_seq - 1}},
                adopt_uids=[ord_res.order.order_uid],
            )
        )
        assert bad_seq.accepted is False and bad_seq.reason == "stale_basis"

        # Exact current owner_seq + svc.seq_epoch + unresolved item -> stores real db_uuid in intent_checks!
        unres = svc.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s_b1",
                session_id="sess-1",
                takeover_id="tk-unres",
                basis={"seq_epoch": svc.seq_epoch, "owner_seq": {"acc_a": cur_seq}},
                adopt_uids=[ord_res.order.order_uid],
                unresolved=[UnresolvedIntentItem("cid-u", "acc_a", "600000.SH", "BUY", 100, 100_000)],
                unresolved_total=1,
            )
        )
        assert unres.accepted is False and unres.reason == "unresolved_intents"
        stored_epoch = str(
            app.db.conn.execute(
                "SELECT seq_epoch FROM intent_checks WHERE strategy_id = 's_b1' AND client_order_id = 'cid-u'"
            ).fetchone()[0]
        )
        assert stored_epoch == svc.seq_epoch

        # Valid confirm with BOTH owner_seq (dict & scalar) and seq_epoch=svc.seq_epoch succeeds!
        ok1 = svc.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1",
                strategy_id="s_b1",
                session_id="sess-1",
                takeover_id="tk-1",
                basis={"seq_epoch": svc.seq_epoch, "owner_seq": cur_seq},
                adopt_uids=[ord_res.order.order_uid],
            )
        )
        assert ok1.accepted is True
    finally:
        await svc.stop(0.2)


async def test_b5_r1_02_superseded_reconnect_arms_t0_and_closed_session_confirm_rejected(tmp_path: Path) -> None:
    """B5-02: Superseded/replaced session with open orders arms t0; late confirm from closed session is rejected."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_02.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        app.strategy_registry.create_strategy(
            "s_sup",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                disconnect_grace_ms=10_000,
                takeover_required=True,
            ),
            request_id="cr-sup",
            actor="op",
            publish=True,
        )
        app.takeover.on_session_active("s_sup", "sess-1")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1", strategy_id="s_sup", session_id="sess-1", takeover_id="tk-1",
            )
        ).accepted is True
        ord_res = app.oms.place_order(_ctx("s_sup", "acc_a"), _cmd("s_sup", "cid-sup", "acc_a", takeover_id="tk-1"))

        # Part A: Fast reconnect (superseded/replaced) directly calls on_session_active("sess-2") without closed hook!
        t0_expected = clock.mono()
        app.takeover.on_session_active("s_sup", "sess-2")
        assert app.takeover.is_confirmed("s_sup") is False
        dls = app.takeover.active_deadlines()
        assert len(dls) == 1 and dls[0].t0_mono == pytest.approx(t0_expected)

        # Unconfirmed past grace (10s) + takeover_timeout (60s) -> TAKEOVER job + CRITICAL alert!
        clock.advance(75.0)
        app.takeover.tick()
        assert any(j.kind == "TAKEOVER" and j.scope_id == "s_sup" for j in app.cancel_jobs.live_jobs())
        assert any(a.code == "STRATEGY_TAKEOVER_TIMEOUT" and a.level == "CRITICAL" for a in app.alerts.recent(20))

        # Part B: Close sess-2 so NO session is active -> late confirm from closed sess-2 MUST be rejected!
        app.takeover.on_session_closed("s_sup", "sess-2")
        late = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-2",
                strategy_id="s_sup",
                session_id="sess-2",
                takeover_id="tk-closed",
                adopt_uids=[ord_res.order.order_uid],
            )
        )
        assert late.accepted is False and late.reason == "stale_session"
        assert app.takeover.is_confirmed("s_sup") is False
        assert len(app.takeover.active_deadlines()) == 1
    finally:
        app.db.close()


async def test_b5_r1_03_refused_cancel_blocks_confirm_no_adopt_cancel_race(tmp_path: Path) -> None:
    """B5-03: Refused cancel stays OPEN during backoff & blocks confirm_takeover; WAITING_BROKER only without sysid."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_03.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        link = _attach_ready(app)
        app.strategy_registry.create_strategy(
            "s_race",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-race",
            actor="op",
            publish=True,
        )
        app.takeover.on_session_active("s_race", "sess-1")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1", strategy_id="s_race", session_id="sess-1", takeover_id="tk-1",
            )
        ).accepted is True
        r = app.oms.place_order(_ctx("s_race", "acc_a"), _cmd("s_race", "cid-race", "acc_a", takeover_id="tk-1"))
        uid = r.order.order_uid
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_a"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-race", exchange="SH",
                    symbol="600000.SH", status=STATUS_REPORTED, volume=100,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0), "CALLBACK",
            )
        link.rpc.sent.clear()

        # TAKEOVER cancel job fires -> broker refuses cancel -> CancelState.FAILED
        with UnitOfWork(app.db) as uow:
            enqueue_cancel_job(
                uow,
                kind="TAKEOVER",
                scope="STRATEGY",
                scope_id="s_race",
                actor="system:takeover",
                now_us=clock.now_us(),
            )
        app.cancel_jobs.tick(force=True)
        link.rpc.futures[-1].set_exception(GatewayError(E_QMT_CANCEL_FAILED, "refused"))
        await asyncio.sleep(0)
        assert app.oms.orders[uid].cancel_state is CancelState.FAILED

        # Next tick records 2s backoff: job MUST stay OPEN (order has broker_order_id)!
        app.cancel_jobs.tick(force=True)
        assert list_live_cancel_jobs(app.db.conn)[0].state == "OPEN"

        # confirm_takeover adopting uid during backoff MUST be rejected (zero adopt+cancel race!)
        app.takeover.on_session_active("s_race", "sess-2")
        rej = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-2",
                strategy_id="s_race",
                session_id="sess-2",
                takeover_id="tk-race",
                adopt_uids=[uid],
            )
        )
        assert rej.accepted is False and rej.reason == "cancel_in_progress"
        assert app.takeover.is_confirmed("s_race") is False

        # Verify WAITING_BROKER applies strictly to an order WITHOUT broker_order_id and ALSO blocks confirm!
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_a"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-race", exchange="SH",
                    symbol="600000.SH", status=STATUS_CANCELED, volume=100, traded_volume=0,
                    remark=r.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 3, 0), "CALLBACK",
            )
        app.cancel_jobs.tick(force=True)
        assert app.cancel_jobs.live_jobs() == []

        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-2", strategy_id="s_race", session_id="sess-2", takeover_id="tk-ok2",
            )
        ).accepted is True
        r_unk = app.oms.place_order(_ctx("s_race", "acc_a"), _cmd("s_race", "cid-unk", "acc_a", takeover_id="tk-ok2"))
        assert app.oms.orders[r_unk.order.order_uid].broker_order_id is None
        with UnitOfWork(app.db) as uow:
            enqueue_cancel_job(
                uow, kind="STOP", scope="STRATEGY", scope_id="s_race", actor="op", now_us=clock.now_us(),
            )
        app.cancel_jobs.tick(force=True)
        assert list_live_cancel_jobs(app.db.conn)[0].state == "WAITING_BROKER"
        rej_wb = app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-2",
                strategy_id="s_race",
                session_id="sess-2",
                takeover_id="tk-during-wb",
                adopt_uids=[r_unk.order.order_uid],
            )
        )
        assert rej_wb.accepted is False and rej_wb.reason == "cancel_in_progress"
    finally:
        app.db.close()


async def test_b5_r1_04_stop_or_restart_action_revokes_confirmation_immediately(tmp_path: Path) -> None:
    """#4: Recording action=stop or action=restart immediately revokes active takeover confirmation."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_04.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s_stop",
            StrategyRevConfig(
                kind="managed",
                mode="live",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                entry="strategies.demo:Demo",
            ),
            request_id="cr-stop",
            actor="op",
            publish=True,
        )
        reg.update_desired_action(
            "s_stop", desired="running", action="none", expected_rev=0, expected_run_id=None,
            target_rev=1, run_id="run-1", actor="op",
        )
        app.takeover.on_session_active("s_stop", "sess-1")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1", strategy_id="s_stop", session_id="sess-1",
                takeover_id="tk-1", run_id="run-1",
            )
        ).accepted is True

        # Recording action='stop' revokes confirmation immediately -> place_order fails with E_TAKEOVER_PENDING!
        reg.update_desired_action(
            "s_stop", desired="stopped", action="stop", expected_rev=1, expected_run_id="run-1",
            run_id="run-1", actor="op",
        )
        assert app.takeover.is_confirmed("s_stop") is False
        with pytest.raises(GatewayError) as e_stop:
            app.oms.place_order(_ctx("s_stop", "acc_a"), _cmd("s_stop", "cid-after-stop", "acc_a", takeover_id="tk-1"))
        assert e_stop.value.code == E_TAKEOVER_PENDING

        # Re-start, re-confirm, then action='restart' MUST also immediately revoke!
        reg.update_desired_action(
            "s_stop", desired="running", action="none", expected_rev=2, expected_run_id="run-1",
            target_rev=1, run_id="run-2", actor="op",
        )
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-1", strategy_id="s_stop", session_id="sess-1",
                takeover_id="tk-2", run_id="run-2",
            )
        ).accepted is True
        reg.update_desired_action(
            "s_stop", desired="running", action="restart", expected_rev=3, expected_run_id="run-2",
            target_rev=1, run_id="run-2", actor="op",
        )
        assert app.takeover.is_confirmed("s_stop") is False
        with pytest.raises(GatewayError) as e_rst:
            app.oms.place_order(_ctx("s_stop", "acc_a"), _cmd("s_stop", "cid-after-rst", "acc_a", takeover_id="tk-2"))
        assert e_rst.value.code == E_TAKEOVER_PENDING
    finally:
        app.db.close()


async def test_b5_r1_05_startup_normalizes_restricted_start_action_to_switch_wait(tmp_path: Path) -> None:
    """#5: Restricted switch persisted with action='start' is normalized to switch_wait on Gateway boot."""
    clock = _clock_at(10, 0)
    db_path = tmp_path / "r1_05.db"
    bkp_dir = tmp_path / "bkp"
    cfg = load_config_text(_yaml(db_path, bkp_dir))
    app1 = GatewayApp(cfg, clock=clock)
    try:
        reg = app1.strategy_registry
        reg.create_strategy(
            "s_st",
            StrategyRevConfig(
                kind="managed",
                mode="live",
                allowed_accounts=("acc_a", "acc_b"),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                entry="strategies.demo:Demo",
            ),
            request_id="cr-st1",
            actor="op",
            publish=True,
        )
        reg.save_config_revision(
            "s_st",
            StrategyRevConfig(
                kind="managed",
                mode="live",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
                entry="strategies.demo:Demo",
            ),
            expected_config_rev=1,
            request_id="cr-st2",
            actor="op",
        )
        reg.update_desired_action(
            "s_st", desired="running", action="start", expected_rev=0, expected_run_id=None,
            target_rev=2, actor="op",
        )
    finally:
        app1.db.close()

    # Boot normalizes restricted action='start' -> action='switch_wait' preserving target_rev=2 and action_rev=1!
    app2 = GatewayApp(cfg, clock=clock)
    try:
        snap = app2.strategy_registry.generation.strategies["s_st"]
        assert snap.effective_rev == 1
        assert snap.desired.action == "switch_wait"
        assert snap.desired.target_rev == 2
        assert snap.desired.action_rev == 1
    finally:
        app2.db.close()


async def test_b5_r1_06_publish_revision_blocked_and_barrier_stop_only_cancels_removed_account(tmp_path: Path) -> None:
    """#6: publish_revision refuses bypassing switch barrier; barrier STOP job only cancels removed accounts."""
    clock = _clock_at(10, 0)
    cfg = load_config_text(_yaml(tmp_path / "r1_06.db", tmp_path / "bkp"))
    app = GatewayApp(cfg, clock=clock)
    try:
        link = _attach_ready(app)
        reg = app.strategy_registry
        reg.create_strategy(
            "s_bar",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a", "acc_b"),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            request_id="cr-bar1",
            actor="op",
            publish=True,
        )
        reg.save_config_revision(
            "s_bar",
            StrategyRevConfig(
                kind="unmanaged_sdk",
                allowed_accounts=("acc_a",),
                can_trade=True,
                cancel_on_disconnect=True,
                takeover_required=True,
            ),
            expected_config_rev=1,
            request_id="cr-bar2",
            actor="op",
        )
        app.takeover.on_session_active("s_bar", "sess-bar")
        assert app.takeover.confirm_takeover(
            TakeoverConfirmRequest(
                carrying_session_id="sess-bar", strategy_id="s_bar", session_id="sess-bar", takeover_id="tk-bar",
            )
        ).accepted is True

        # Place open orders on BOTH kept acc_a and removed acc_b
        ord_a = app.oms.place_order(
            _ctx("s_bar", "acc_a", "acc_b"), _cmd("s_bar", "cid-kept-a", "acc_a", takeover_id="tk-bar")
        )
        ord_b = app.oms.place_order(
            _ctx("s_bar", "acc_a", "acc_b"), _cmd("s_bar", "cid-rem-b", "acc_b", takeover_id="tk-bar")
        )
        with UnitOfWork(app.db) as uow:
            app.oms.ingest_order(
                uow, app.router.get("acc_a"),
                BrokerOrderDTO(
                    broker_account_id="8880001", order_sys_id="brk-kept-a", exchange="SH",
                    symbol="600000.SH", status=STATUS_REPORTED, volume=100,
                    remark=ord_a.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 2, 0), "CALLBACK",
            )
            app.oms.ingest_order(
                uow, app.router.get("acc_b"),
                BrokerOrderDTO(
                    broker_account_id="8880002", order_sys_id="brk-rem-b", exchange="SH",
                    symbol="600000.SH", status=STATUS_REPORTED, volume=100,
                    remark=ord_b.order.broker_tag, insert_date=clock.trading_day(),
                ),
                ObsKey(1, 3, 0), "CALLBACK",
            )

        # Direct publish_revision MUST be blocked with switch_barrier_required!
        with pytest.raises(GatewayError) as e_pub:
            reg.publish_revision("s_bar", target_rev=2, actor="op")
        assert e_pub.value.code == E_CONFLICT
        assert (e_pub.value.data or {}).get("reason") == "switch_barrier_required"
        assert reg.generation.strategies["s_bar"].effective_rev == 1

        # request_config_switch enters switch_wait and enqueues scoped STOP job for removed acc_b ONLY
        sw = reg.request_config_switch("s_bar", 2, expected_action_rev=0, expected_run_id=None, actor="op")
        assert sw.switched is False and sw.action == "switch_wait"

        link.rpc.sent.clear()
        app.cancel_jobs.tick(force=True)
        # ONLY the order on removed acc_b is cancelled; kept acc_a order remains UNTOUCHED (CancelState.NONE)!
        assert app.oms.orders[ord_b.order.order_uid].cancel_state is CancelState.SENT
        assert app.oms.orders[ord_a.order.order_uid].cancel_state is CancelState.NONE
        cancel_rpcs = [p for m, p in link.rpc.sent if m == "cancel_order"]
        assert len(cancel_rpcs) == 1 and cancel_rpcs[0]["broker_order_id"] == "brk-rem-b"
    finally:
        app.db.close()

