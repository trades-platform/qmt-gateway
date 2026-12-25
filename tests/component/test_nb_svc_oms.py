"""Northbound service/OMS hardening: query pushdown, existence hiding, cancel idempotency and crash recovery.

T-NB-SVC-01, T-NB-SVC-02, T-NB-SVC-03, T-NB-SVC-04, T-NB-SVC-05, T-NB-SVC-06, T-NB-SVC-07, T-NB-SVC-08,
T-NB-SVC-12, T-NB-SVC-13, T-NB-SVC-14, T-NB-SVC-15, T-NB-SVC-16.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace
from typing import Any

import msgspec
import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import GatewayConfig, load_config_text
from qmt_gateway.constants import (
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_ORDER_NOT_FOUND,
    E_ORDER_TERMINAL,
    E_QMT_CANCEL_FAILED,
    E_QMT_EXCEPTION,
    E_RISK_CANCEL_RATE,
    E_UNKNOWN_ACCOUNT,
    JOURNAL_DISPATCHING,
    JOURNAL_DONE_ERR,
    JOURNAL_DONE_OK,
    JOURNAL_DROPPED_STALE,
    MSG_HB,
    MSG_RPC_RESP,
)
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.core.oms import OrderQuery, TradeQuery
from qmt_gateway.domain.enums import CancelState, OrderBiz, OrderState
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerTradeDTO, DispatchStatusDTO
from qmt_gateway.protocol.envelope import ErrorBody
from qmt_gateway.service import GatewayService
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.transport.spi import Prio
from tests.helpers.scripted_agent import TOK_A, RpcHandler, ScriptedAgent, connect_ready_agent, wait_until
from qmt_gateway.constants import (
    E_QMT_API_UNAVAILABLE,
    E_QMT_DATA_NOT_READY,
    E_QMT_PERMISSION,
)
from qmt_gateway.service import DisconnectCancelReport
from tests.component.test_nb_events_core import _RecSub
from qmt_gateway.constants import MSG_REGISTER, MSG_REGISTER_ACK
from qmt_gateway.domain.enums import AccountReadiness
from qmt_gateway.protocol.codec import decode_envelope, decode_payload_dict
from tests.helpers.scripted_agent import reg_payload

STOCK = "htsc_stock_01"
CREDIT = "htsc_credit_01"
_BROKER_ACC = {STOCK: ("8880001", "STOCK"), CREDIT: ("8880002", "CREDIT")}
_LOGICAL = {"8880001": STOCK, "8880002": CREDIT}
SEED = CallerContext.internal("seed")
T0_US = 1764633600000000
DROPPED_STALE_FIXTURE = (
    Path(__file__).resolve().parent.parent / "fixtures" / "agent_dispatch_status" / "dropped_stale.json"
)
# Keys of qmt_agent JournalEntry.to_status_dict(): no result/accepted ever leaves the Agent journal.
ENTRY_KEYS = frozenset({"state", "sid", "t_recv_us", "t_done_us", "err_code", "err_msg"})


def _cfg(db_path: Path, *, cancels_per_sec: float = 1000.0) -> GatewayConfig:
    return load_config_text(
        f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
  hb_interval_ms: 1000
  hb_timeout_ms: 5000
  auth_timeout_ms: 2000
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK_A}"}}
accounts:
  htsc_stock_01:  {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  htsc_credit_01: {{agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}}
risk:
  global: {{orders_per_sec: 5000, burst: 5000}}
  accounts:
    htsc_stock_01:  {{orders_per_sec: 5000, burst: 5000, max_open_orders: 5000, cancels_per_sec: {cancels_per_sec}}}
    htsc_credit_01: {{orders_per_sec: 5000, burst: 5000, max_open_orders: 5000}}
quotes:
  source_agents: [htsc-01]
orders:
  # Below rpc_timeouts_ms.cancel_order (3000): T-NB-SVC-14/16 step past the resend window with a cancel in flight.
  cancel_resend_ms: 2000
"""
    )


async def _start(db_path: Path, clock: FakeClock, *, cancels_per_sec: float = 1000.0) -> GatewayService:
    return await GatewayService.start(
        _cfg(db_path, cancels_per_sec=cancels_per_sec),
        clock=clock,
        auth_fail_delay_range=(0.0, 0.01),
        run_ticker=False,
    )


def _sctx(sid: str, accounts: list[str], *, observe_all: bool = False, can_trade: bool = True) -> CallerContext:
    """Context a northbound session for ``sid`` gets (D9 step 6)."""
    return CallerContext(
        caller_id=f"strategy:{sid}",
        caller_kind="strategy",
        allowed_accounts=frozenset(accounts),
        allowed_owners=frozenset({sid}),
        can_trade=can_trade,
        observe_all=observe_all,
    )


def _cmd(sid: str, cid: str, account: str = STOCK, qty: int = 100) -> PlaceOrderCmd:
    biz = OrderBiz.BUY if account == STOCK else OrderBiz.COLLATERAL_BUY
    return PlaceOrderCmd(sid, cid, account, biz, "600000.SH", qty=qty, price_e4=100_000)


def _order(svc: GatewayService, uid: int) -> Any:
    o = svc._app.oms.get_or_load(uid)
    assert o is not None
    return o


def _broker_order(svc: GatewayService, uid: int, *, sysid: str, status: int) -> dict[str, Any]:
    o = _order(svc, uid)
    acc, atype = _BROKER_ACC[o.account_id]
    return {
        "broker_account_id": acc,
        "account_type": atype,
        "order_sys_id": sysid,
        "exchange": "SH",
        "instrument": "600000",
        "symbol": "600000.SH",
        "status": status,
        "price": 10.0,
        "volume": o.qty,
        "traded_volume": 0,
        "remark": o.broker_tag,
        "insert_date": svc._app.clock.trading_day(),
    }


def _ingest(svc: GatewayService, raw: dict[str, Any]) -> None:
    app = svc._app
    link = app.agents.current_link("htsc-01")
    obs = ObsKey(link.instance_gen if link is not None else 1, 0, app.reconciler.next_query_seq())
    with UnitOfWork(app.db) as uow:
        app.oms.ingest_order(
            uow, app.router.get(_LOGICAL[raw["broker_account_id"]]), msgspec.convert(raw, BrokerOrderDTO), obs, "RECON"
        )


def _ingest_trade(svc: GatewayService, uid: int, trade_id: str, *, sysid: str | None = None) -> None:
    app = svc._app
    o = _order(svc, uid)
    acc, atype = _BROKER_ACC[o.account_id]
    dto = BrokerTradeDTO(
        broker_account_id=acc,
        account_type=atype,
        trade_id=trade_id,
        order_sys_id=sysid or f"SYS{uid}",
        exchange="SH",
        instrument="600000",
        symbol="600000.SH",
        price=10.0,
        volume=100,
        amount=1000.0,
        remark=o.broker_tag,
        trade_date=app.clock.trading_day(),
    )
    with UnitOfWork(app.db) as uow:
        app.oms.ingest_trade(uow, app.router.get(o.account_id), dto, "RECON")


async def _submitted(svc: GatewayService, ctx: CallerContext, cmd: PlaceOrderCmd) -> int:
    uid = (await svc.place_order(ctx, cmd)).order.order_uid
    await wait_until(lambda: _order(svc, uid).state is OrderState.SUBMITTED)
    return uid


async def _accepted(
    svc: GatewayService,
    ctx: CallerContext,
    cmd: PlaceOrderCmd,
    *,
    sysid: str,
    book: dict[str, dict[str, Any]] | None = None,
) -> int:
    """Place, wait for the Agent ack, then let the broker report it accepted (status 50) under ``sysid``."""
    uid = await _submitted(svc, ctx, cmd)
    raw = _broker_order(svc, uid, sysid=sysid, status=50)
    _ingest(svc, raw)
    if book is not None:
        book[sysid] = raw
    assert _order(svc, uid).state is OrderState.ACCEPTED
    return uid


def _orders_reply(book: dict[str, dict[str, Any]], p: dict[str, Any]) -> dict[str, Any]:
    """query_orders reply of a scripted broker book (the Gateway filters ``only_sysids`` itself)."""
    rows = [dict(o) for o in book.values() if o["broker_account_id"] == p["broker_account_id"]]
    return {"orders": rows, "count": len(rows), "total_seen": len(rows), "aseq_at": 0}


def _cancel_keys(cli: ScriptedAgent) -> list[str]:
    return [str(p["cancel_key"]) for _rid, m, p in cli.rpc_reqs if m == "cancel_order"]


def _cancel_rows(svc: GatewayService) -> list[sqlite3.Row]:
    return list(svc._app.db.conn.execute("SELECT * FROM cancel_requests ORDER BY cancel_uid").fetchall())


def _cancel_state(svc: GatewayService, cancel_uid: int) -> str:
    row = svc._app.repo.get_cancel_request(cancel_uid)
    assert row is not None
    return row.state


def _audit_actions(svc: GatewayService) -> list[str]:
    return [str(a["action"]) for a in svc._app.repo.list_audit_logs(1000)]


def _uncertain(svc: GatewayService) -> list[dict[str, Any]]:
    return [dict(a.data or {}) for a in svc._app.alerts.recent(1000) if a.code == "CANCEL_OUTCOME_UNCERTAIN"]


def _err(exc: GatewayError) -> tuple[str, str, Any, str]:
    return exc.code, exc.msg, exc.data, str(exc)


# ---------------------------------------------------------------------------------------------------------------
# §12.4 query pushdown and existence hiding
# ---------------------------------------------------------------------------------------------------------------


async def test_nb_svc_01_pagination_not_crowded_out_by_other_accounts(tmp_path: Path) -> None:
    """T-NB-SVC-01: account/owner scope is pushed into SQL before LIMIT/OFFSET, so 100 newer orders on another
    account (and another owner's orders) never crowd the caller's own orders off the page."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc01.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        app = svc._app
        alpha = _sctx("alpha", [STOCK])
        own = [(await svc.place_order(SEED, _cmd("alpha", f"own-{i}"))).order.order_uid for i in range(3)]
        for i in range(100):
            await svc.place_order(SEED, _cmd("alpha", f"other-acc-{i}", CREDIT))
        for i in range(30):
            await svc.place_order(SEED, _cmd("beta", f"other-owner-{i}"))
        await wait_until(lambda: all(o.state is OrderState.SUBMITTED for o in app.oms.orders.values()))

        # An unscoped page of 100 holds none of alpha's stock orders: post-filtering it would return [].
        assert not {o.order_uid for o in app.repo.query_orders(limit=100)} & set(own)
        newest_first = sorted(own, reverse=True)
        got = await svc.query_orders(alpha, OrderQuery(limit=100))
        assert [o.order_uid for o in got] == newest_first
        got = await svc.query_orders(alpha, OrderQuery(account_id=STOCK, limit=2))
        assert [o.order_uid for o in got] == newest_first[:2]
        got = await svc.query_orders(alpha, OrderQuery(limit=2, offset=2))
        assert [o.order_uid for o in got] == newest_first[2:]

        # Trades: same pushdown (a newer trade page of other accounts/owners does not hide alpha's trade).
        _ingest_trade(svc, own[0], "T-own")
        others = [o.order_uid for o in app.oms.orders.values() if o.order_uid not in own]
        for n, uid in enumerate(others[:40]):
            _ingest_trade(svc, uid, f"T-other-{n}")
        trades = await svc.query_trades(alpha, TradeQuery(limit=5))
        assert [t.order_uid for t in trades] == [own[0]]

        # Unscoped (Workbench-style) callers are unchanged.
        assert len(await svc.query_orders(SEED, OrderQuery(limit=500))) == 133
        assert len(await svc.query_trades(SEED, TradeQuery(limit=500))) == 41
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_02_foreign_strategy_id_query_returns_empty(tmp_path: Path) -> None:
    """T-NB-SVC-02: with observe_all=false, asking for another strategy_id returns [] (orders and trades);
    observe_all=true widens reads to every owner on the session's accounts."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc02.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        alpha = _sctx("alpha", [STOCK, CREDIT])
        alpha_obs = _sctx("alpha", [STOCK, CREDIT], observe_all=True)
        a1 = await _submitted(svc, alpha, _cmd("alpha", "a1"))
        b1 = await _submitted(svc, SEED, _cmd("beta", "b1"))
        b2 = await _submitted(svc, SEED, _cmd("beta", "b2", CREDIT))
        _ingest_trade(svc, a1, "TA")
        _ingest_trade(svc, b1, "TB")

        assert await svc.query_orders(alpha, OrderQuery(strategy_id="beta")) == []
        assert await svc.query_trades(alpha, TradeQuery(strategy_id="beta")) == []
        assert await svc.query_trades(alpha, TradeQuery(strategy_id="beta", order_uid=b1)) == []
        assert await svc.query_orders(alpha, OrderQuery(account_id=STOCK, strategy_id="beta")) == []
        assert [o.order_uid for o in await svc.query_orders(alpha, OrderQuery())] == [a1]
        assert [o.order_uid for o in await svc.query_orders(alpha, OrderQuery(strategy_id="alpha"))] == [a1]
        assert [t.order_uid for t in await svc.query_trades(alpha, TradeQuery())] == [a1]

        assert {o.order_uid for o in await svc.query_orders(alpha_obs, OrderQuery(strategy_id="beta"))} == {b1, b2}
        assert [t.order_uid for t in await svc.query_trades(alpha_obs, TradeQuery(strategy_id="beta"))] == [b1]
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_03_get_order_not_found_is_uniform(tmp_path: Path) -> None:
    """T-NB-SVC-03: missing, other-account and invisible orders give byte-identical E_ORDER_NOT_FOUND without any
    account name."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc03.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        alpha = _sctx("alpha", [STOCK])
        own = await _submitted(svc, alpha, _cmd("alpha", "own"))
        other_account = await _submitted(svc, SEED, _cmd("alpha", "credit-side", CREDIT))
        invisible = await _submitted(svc, SEED, _cmd("beta", "beta-own"))

        errs = []
        for uid in (999_999, other_account, invisible):
            with pytest.raises(GatewayError) as ei:
                await svc.get_order(alpha, uid)
            errs.append(_err(ei.value))
        assert errs[0] == errs[1] == errs[2]
        assert errs[0][:3] == (E_ORDER_NOT_FOUND, "order not found", None)
        for _code, msg, _data, text in errs:
            assert "htsc" not in msg and "htsc" not in text

        assert (await svc.get_order(alpha, own)).order_uid == own
        assert (await svc.get_order(SEED, invisible)).order_uid == invisible
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_04_read_events_unauthorized_equals_unknown_account(tmp_path: Path) -> None:
    """T-NB-SVC-04: read_events checks the account scope before existence, so an unauthorized existing account and
    a non-existent account produce the same E_FORBIDDEN."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc04.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        alpha = _sctx("alpha", [STOCK])
        await _submitted(svc, SEED, _cmd("beta", "credit-ev", CREDIT))
        await _submitted(svc, alpha, _cmd("alpha", "stock-ev"))

        errs = {}
        for acc in (CREDIT, "nope_stock_99"):
            with pytest.raises(GatewayError) as ei:
                await svc.read_events(alpha, acc, 0)
            errs[acc] = ei.value
        unauth, unknown = errs[CREDIT], errs["nope_stock_99"]
        assert unauth.code == unknown.code == E_FORBIDDEN
        assert unauth.data is None and unknown.data is None
        # The only difference is the caller's own input echoed back: the error never depends on existence.
        assert unauth.msg.replace(CREDIT, "<acc>") == unknown.msg.replace("nope_stock_99", "<acc>")

        assert [e.type for e in await svc.read_events(alpha, STOCK, 0)] == ["ack", "order_update"]
        with pytest.raises(GatewayError) as ei_unscoped:
            await svc.read_events(SEED, "nope_stock_99", 0)
        assert ei_unscoped.value.code == E_UNKNOWN_ACCOUNT
    finally:
        cli.close()
        await svc.stop()


# ---------------------------------------------------------------------------------------------------------------
# §12.5 idempotency scrubbing, cancel ordering, DISCONNECT, cancel_all pre-checks
# ---------------------------------------------------------------------------------------------------------------


async def test_nb_svc_05_place_conflict_out_of_scope_is_scrubbed(tmp_path: Path) -> None:
    """T-NB-SVC-05: a place_order conflict against an order outside the session scope carries only
    {"reason":"conflict_out_of_scope"}; an in-scope conflict keeps the snapshot; no new broker order either way."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc05.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        app = svc._app
        alpha_all = _sctx("alpha", [STOCK, CREDIT])
        alpha_credit = _sctx("alpha", [CREDIT])
        uid = await _submitted(svc, alpha_all, _cmd("alpha", "c-1", STOCK))
        tag = _order(svc, uid).broker_tag
        places = sum(1 for _r, m, _p in cli.rpc_reqs if m == "place_order")

        with pytest.raises(GatewayError) as ei:
            await svc.place_order(alpha_credit, _cmd("alpha", "c-1", CREDIT))
        assert ei.value.code == E_IDEMPOTENCY_CONFLICT
        assert ei.value.data == {"reason": "conflict_out_of_scope"}
        text = f"{ei.value.msg} {ei.value.data} {ei.value}"
        assert STOCK not in text and tag not in text and str(uid) not in text

        with pytest.raises(GatewayError) as ei_in:
            await svc.place_order(alpha_all, _cmd("alpha", "c-1", STOCK, qty=200))
        assert ei_in.value.code == E_IDEMPOTENCY_CONFLICT
        assert ei_in.value.data == _order(svc, uid).snapshot()

        dup = await svc.place_order(alpha_all, _cmd("alpha", "c-1", STOCK))
        assert dup.duplicate and dup.order.order_uid == uid
        assert sum(1 for _r, m, _p in cli.rpc_reqs if m == "place_order") == places
        assert len(app.repo.query_orders(limit=10)) == 1
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_06_client_cancel_id_conflict_out_of_scope_is_scrubbed(tmp_path: Path) -> None:
    """T-NB-SVC-06: a client_cancel_id already bound to an order outside the session scope yields only
    {"reason":"conflict_out_of_scope"}; in scope it names existing_order_uid/cancel_uid; no request is created."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc06.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        alpha_all = _sctx("alpha", [STOCK, CREDIT])
        alpha_credit = _sctx("alpha", [CREDIT])
        o1 = await _accepted(svc, alpha_all, _cmd("alpha", "o1", STOCK), sysid="S1")
        o2 = await _accepted(svc, alpha_all, _cmd("alpha", "o2", CREDIT), sysid="S2")
        first = await svc.cancel_order(alpha_all, STOCK, order_uid=o1, client_cancel_id="k-1")
        rows = len(_cancel_rows(svc))

        with pytest.raises(GatewayError) as ei:
            await svc.cancel_order(alpha_credit, CREDIT, order_uid=o2, client_cancel_id="k-1")
        assert ei.value.code == E_IDEMPOTENCY_CONFLICT
        assert ei.value.data == {"reason": "conflict_out_of_scope"}
        assert STOCK not in str(ei.value) and str(o1) not in ei.value.msg

        with pytest.raises(GatewayError) as ei_in:
            await svc.cancel_order(alpha_all, CREDIT, order_uid=o2, client_cancel_id="k-1")
        assert ei_in.value.code == E_IDEMPOTENCY_CONFLICT
        assert ei_in.value.data == {"existing_order_uid": o1, "cancel_uid": first.cancel_uid}

        assert len(_cancel_rows(svc)) == rows
        await wait_until(lambda: _cancel_keys(cli) == [str(first.cancel_uid)])
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_07_disconnect_cancel_exempt_from_rate_limit_only(tmp_path: Path) -> None:
    """T-NB-SVC-07: DISCONNECT cancels still go out once the cancel rate limit is exhausted, the restricted
    context's check_trade still runs, and CALLER/STRATEGY cancels stay rate limited; the facade classifies each
    order and audits DISCONNECT_CANCEL."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc07.db", clock, cancels_per_sec=1.0)  # burst 2
    cli = await connect_ready_agent(svc)
    try:
        app = svc._app
        alpha = _sctx("alpha", [STOCK, CREDIT])
        o = [await _accepted(svc, alpha, _cmd("alpha", f"o{i}"), sysid=f"S{i}") for i in range(4)]
        no_sysid = await _submitted(svc, alpha, _cmd("alpha", "no-sysid"))
        on_credit = await _accepted(svc, alpha, _cmd("alpha", "credit", CREDIT), sysid="SC")
        beta = await _accepted(svc, SEED, _cmd("beta", "b0"), sysid="SB")

        await svc.cancel_order(alpha, STOCK, order_uid=o[0])
        await svc.cancel_order(alpha, STOCK, order_uid=o[1])
        with pytest.raises(GatewayError) as ei_rate:
            await svc.cancel_order(alpha, STOCK, order_uid=o[2])
        assert ei_rate.value.code == E_RISK_CANCEL_RATE
        with pytest.raises(GatewayError) as ei_caller:
            app.oms.cancel_order(SEED, STOCK, order_uid=o[2], source="CALLER")
        assert ei_caller.value.code == E_RISK_CANCEL_RATE

        restricted = CallerContext.internal(
            "nb-disconnect:alpha",
            allowed_accounts=frozenset({STOCK}),
            allowed_owners=frozenset({"alpha"}),
            can_trade=True,
            observe_all=False,
        )
        res = app.oms.cancel_order(restricted, STOCK, order_uid=o[2], source="DISCONNECT")
        assert res.cancel_uid > 0 and res.cancel_state is CancelState.SENT
        await wait_until(lambda: str(res.cancel_uid) in _cancel_keys(cli))

        with pytest.raises(GatewayError) as ei_owner:
            app.oms.cancel_order(restricted, STOCK, order_uid=beta, source="DISCONNECT")
        assert ei_owner.value.code == E_FORBIDDEN
        no_trade = CallerContext.internal(
            "nb-disconnect:ro",
            allowed_accounts=frozenset({STOCK}),
            allowed_owners=frozenset({"alpha"}),
            can_trade=False,
            observe_all=False,
        )
        with pytest.raises(GatewayError) as ei_trade:
            app.oms.cancel_order(no_trade, STOCK, order_uid=o[3], source="DISCONNECT")
        assert ei_trade.value.code == E_FORBIDDEN
        with pytest.raises(GatewayError) as ei_rate2:
            await svc.cancel_order(alpha, STOCK, order_uid=o[3])
        assert ei_rate2.value.code == E_RISK_CANCEL_RATE

        assert svc.open_order_counts_by_strategy() == {"alpha": 6, "beta": 1}
        assert svc.open_order_counts_by_strategy({"alpha": [STOCK]}) == {"alpha": 5}
        report = svc.cancel_orders_on_disconnect("alpha", [STOCK])
        by_uid = {i.order_uid: i for i in report.items}
        assert set(by_uid) == {*o, no_sysid, on_credit}
        assert [by_uid[u].outcome for u in o] == ["existing", "existing", "existing", "sent"]
        assert by_uid[no_sysid].outcome == "deferred"
        assert (by_uid[on_credit].outcome, by_uid[on_credit].code) == ("skipped", "out_of_scope")
        assert report.data() == {"existing": 3, "sent": 1, "deferred": 1, "skipped": {"out_of_scope": 1}}
        await wait_until(lambda: str(by_uid[o[3]].cancel_uid) in _cancel_keys(cli))
        assert _order(svc, on_credit).cancel_state is CancelState.NONE

        sources = {int(r["order_uid"]): str(r["source"]) for r in _cancel_rows(svc)}
        assert sources[o[0]] == "STRATEGY" and sources[o[2]] == "DISCONNECT" and sources[o[3]] == "DISCONNECT"
        audit = [a for a in app.repo.list_audit_logs(100) if a["action"] == "DISCONNECT_CANCEL"]
        assert len(audit) == 1 and audit[0]["target"] == "alpha"
        assert json.loads(audit[0]["detail_json"]) == {"strategy_id": "alpha", **report.data()}
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_08_cancel_all_forbidden_without_audit(tmp_path: Path) -> None:
    """T-NB-SVC-08: read-only callers and explicit out-of-scope accounts get E_FORBIDDEN from service.cancel_all
    before any scan or audit row."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc08.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        ro = _sctx("alpha", [STOCK], can_trade=False)
        narrow = _sctx("alpha", [STOCK])
        uid = await _accepted(svc, narrow, _cmd("alpha", "o1"), sysid="S1")
        audits = _audit_actions(svc)

        for ctx, kwargs in (
            (ro, {}),
            (ro, {"account_id": STOCK, "strategy_id": "alpha"}),
            (narrow, {"account_id": CREDIT, "strategy_id": "alpha"}),
            (narrow, {"account_id": "nope_stock_99", "strategy_id": "alpha"}),
        ):
            with pytest.raises(GatewayError) as ei:
                await svc.cancel_all(ctx, **kwargs)
            assert ei.value.code == E_FORBIDDEN
        assert _audit_actions(svc) == audits
        assert _cancel_rows(svc) == [] and _cancel_keys(cli) == []

        res = await svc.cancel_all(narrow, account_id=STOCK, strategy_id="alpha")
        assert [c.order.order_uid for c in res.cancelled] == [uid]
        assert _audit_actions(svc).count("CANCEL_ALL") == audits.count("CANCEL_ALL") + 1
        assert [str(r["source"]) for r in _cancel_rows(svc)] == ["STRATEGY"]
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_12_client_cancel_id_retry_before_rate_and_terminal(tmp_path: Path) -> None:
    """T-NB-SVC-12: a client_cancel_id retry returns the first cancel_uid while the cancel rate limit is exhausted
    and after that cancel made the order terminal; no new request, no E_RISK_CANCEL_RATE / E_ORDER_TERMINAL."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc12.db", clock, cancels_per_sec=1.0)  # burst 2
    cli = await connect_ready_agent(svc)
    try:
        alpha = _sctx("alpha", [STOCK])
        o1 = await _accepted(svc, alpha, _cmd("alpha", "cid-o1"), sysid="S1")
        o2 = await _accepted(svc, alpha, _cmd("alpha", "cid-o2"), sysid="S2")
        first = await svc.cancel_order(alpha, STOCK, order_uid=o1, client_cancel_id="k-1")
        await svc.cancel_order(alpha, STOCK, order_uid=o2)
        with pytest.raises(GatewayError) as ei_rate:
            await svc.cancel_order(alpha, STOCK, order_uid=o2)
        assert ei_rate.value.code == E_RISK_CANCEL_RATE
        rows = len(_cancel_rows(svc))

        again = await svc.cancel_order(alpha, STOCK, order_uid=o1, client_cancel_id="k-1")
        assert again.cancel_uid == first.cancel_uid and again.ack_seq is None
        by_cid = await svc.cancel_order(
            alpha, STOCK, strategy_id="alpha", client_order_id="cid-o1", client_cancel_id="k-1"
        )
        assert by_cid.cancel_uid == first.cancel_uid

        _ingest(svc, _broker_order(svc, o1, sysid="S1", status=54))
        assert _order(svc, o1).state is OrderState.CANCELLED
        after = await svc.cancel_order(alpha, STOCK, order_uid=o1, client_cancel_id="k-1")
        assert after.cancel_uid == first.cancel_uid and after.order.state is OrderState.CANCELLED
        assert len(_cancel_rows(svc)) == rows
        await wait_until(lambda: str(first.cancel_uid) in _cancel_keys(cli))
        assert _cancel_keys(cli).count(str(first.cancel_uid)) == 1

        clock.advance(5.0)  # refill: without the key the terminal order is refused
        with pytest.raises(GatewayError) as ei_term:
            await svc.cancel_order(alpha, STOCK, order_uid=o1)
        assert ei_term.value.code == E_ORDER_TERMINAL
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_13_send_failure_reverts_to_deferred_and_periodic_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-SVC-13: when send_request fails (in-flight cap) the request and order go back to DEFERRED with an
    order_update; the 1 s periodic retry sends it after in-flight drains, exactly once. A failed revert UoW is
    remembered and redone first by the next period."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc13.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        app = svc._app
        alpha = _sctx("alpha", [STOCK])
        o1 = await _accepted(svc, alpha, _cmd("alpha", "o1"), sysid="S1")
        o2 = await _accepted(svc, alpha, _cmd("alpha", "o2"), sysid="S2")
        link = app.agents.current_link("htsc-01")
        assert link is not None
        held: list[int] = []

        def _hold(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
            held.append(rid)

        cli.handlers["sys.info"] = _hold
        link.rpc.max_inflight = link.rpc.inflight_count + 2
        for _ in range(2):
            link.rpc.send_request("sys.info", {}, timeout_s=600.0)
        assert not link.rpc.has_capacity()

        head = app.bus.head.get(STOCK, 0)
        res = await svc.cancel_order(alpha, STOCK, order_uid=o1)
        assert res.cancel_uid > 0 and res.cancel_state is CancelState.DEFERRED
        assert _cancel_state(svc, res.cancel_uid) == "DEFERRED"
        assert _order(svc, o1).cancel_state is CancelState.DEFERRED
        assert app.repo.get_cancel_target(res.cancel_uid) is None
        evs = app.bus.read_events(SEED, STOCK, head)
        assert [(e.type, e.order_uid) for e in evs] == [("ack", o1), ("order_update", o1)]
        assert evs[-1].payload.cancel_state is CancelState.DEFERRED  # type: ignore[union-attr]

        app.reconciler.tick()  # still saturated: stays DEFERRED
        assert _cancel_state(svc, res.cancel_uid) == "DEFERRED" and _cancel_keys(cli) == []

        await wait_until(lambda: len(held) == 2)
        for rid in held:
            cli.send(t=MSG_RPC_RESP, id=rid, p={"ok": True})
        await wait_until(link.rpc.has_capacity)
        clock.advance(1.0)
        app.reconciler.tick()
        await wait_until(lambda: _cancel_state(svc, res.cancel_uid) == "ACCEPTED")
        for _ in range(3):
            clock.advance(1.0)
            app.reconciler.tick()
            await asyncio.sleep(0.01)
        assert _cancel_keys(cli) == [str(res.cancel_uid)]

        # Revert UoW failure: the cancel stays SENT in the DB, is remembered, and the next period redoes it.
        link.rpc.max_inflight = link.rpc.inflight_count
        real_delete = app.repo.delete_cancel_target
        failed: list[int] = []

        def _flaky_delete(uow: UnitOfWork, cancel_uid: int) -> None:
            if not failed:
                failed.append(cancel_uid)
                raise sqlite3.OperationalError("injected revert failure")
            real_delete(uow, cancel_uid)

        monkeypatch.setattr(app.repo, "delete_cancel_target", _flaky_delete)
        res2 = await svc.cancel_order(alpha, STOCK, order_uid=o2)
        assert res2.cancel_state is CancelState.DEFERRED and failed == [res2.cancel_uid]
        assert _cancel_state(svc, res2.cancel_uid) == "SENT"
        assert app.oms._cancel_revert_pending == {res2.cancel_uid: o2}
        link.rpc.max_inflight = 256
        clock.advance(1.0)
        app.reconciler.tick()
        await wait_until(lambda: _cancel_state(svc, res2.cancel_uid) == "ACCEPTED")
        assert app.oms._cancel_revert_pending == {}
        assert _cancel_keys(cli) == [str(res.cancel_uid), str(res2.cancel_uid)]
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_14_quick_resend_without_key_returns_zero(tmp_path: Path) -> None:
    """T-NB-SVC-14: a key-less resend within cancel_resend_ms returns cancel_uid=0 and creates no request."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc14.db", clock)
    cli = await connect_ready_agent(svc)
    try:
        alpha = _sctx("alpha", [STOCK])
        o1 = await _accepted(svc, alpha, _cmd("alpha", "o1"), sysid="S1")
        first = await svc.cancel_order(alpha, STOCK, order_uid=o1)
        assert first.cancel_uid > 0 and first.cancel_state is CancelState.SENT
        quick = await svc.cancel_order(alpha, STOCK, order_uid=o1)
        assert quick.cancel_uid == 0 and quick.ack_seq is None
        await wait_until(lambda: _order(svc, o1).cancel_state is CancelState.ACCEPTED)
        clock.advance(1.5)  # still inside cancel_resend_ms (2000)
        later = await svc.cancel_order(alpha, STOCK, order_uid=o1)
        assert later.cancel_uid == 0 and later.cancel_state is CancelState.ACCEPTED
        assert len(_cancel_rows(svc)) == 1 and _cancel_keys(cli) == [str(first.cancel_uid)]

        # A new client_cancel_id inside the window is never short-circuited: it gets its own key-bound request,
        # so a same-key replay returns that real cancel_uid and a cross-order reuse is a conflict.
        o2 = await _accepted(svc, alpha, _cmd("alpha", "o2"), sysid="S2")
        keyed = await svc.cancel_order(alpha, STOCK, order_uid=o1, client_cancel_id="k1")
        assert keyed.cancel_uid > first.cancel_uid and keyed.ack_seq is not None
        row = svc._app.repo.find_cancel_by_idem("alpha", "k1")
        assert row is not None and row.cancel_uid == keyed.cancel_uid
        replay = await svc.cancel_order(alpha, STOCK, order_uid=o1, client_cancel_id="k1")
        assert replay.cancel_uid == keyed.cancel_uid and replay.ack_seq is None
        with pytest.raises(GatewayError) as ei_conf:
            await svc.cancel_order(alpha, STOCK, order_uid=o2, client_cancel_id="k1")
        assert ei_conf.value.code == E_IDEMPOTENCY_CONFLICT
        assert len(_cancel_rows(svc)) == 2
        await wait_until(lambda: str(keyed.cancel_uid) in _cancel_keys(cli))

        clock.advance(2.5)  # window (restarted by the keyed send) passed: a new cancel is a new request
        assert (await svc.cancel_order(alpha, STOCK, order_uid=o1)).cancel_uid > keyed.cancel_uid
    finally:
        cli.close()
        await svc.stop()


async def test_nb_svc_15_hi_overflow_send_false_defers_and_resends_once(tmp_path: Path) -> None:
    """T-NB-SVC-15: with in-flight below the cap but the HI backlog just under hi_queue_max_bytes, the cancel frame
    overflows it: PeerSession.send() is False, the link closes as slow_consumer, send_request raises E_AGENT_OFFLINE
    leaving no pending entry, and the cancel is DEFERRED; it is sent exactly once after the link is READY again."""
    clock = FakeClock()
    svc = await _start(tmp_path / "svc15.db", clock)
    book: dict[str, dict[str, Any]] = {}

    def _book_orders(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        agent.send(t=MSG_RPC_RESP, id=rid, p=_orders_reply(book, p))

    cli = await connect_ready_agent(svc, handlers={"query_orders": _book_orders})
    cli2: ScriptedAgent | None = None
    try:
        app = svc._app
        alpha = _sctx("alpha", [STOCK])
        o1 = await _accepted(svc, alpha, _cmd("alpha", "o1"), sysid="S1", book=book)
        link = app.agents.current_link("htsc-01")
        assert link is not None and link.rpc.has_capacity()
        sess: Any = link.session
        filler = encode_envelope(t=MSG_HB, ts_us=clock.now_us(), codec=CODEC_JSON, p={"pad": "x" * 4096})
        sched = sess._sched
        sched.hi_max = sched.hi_bytes + len(filler) + 64  # the backlog now sits just under the cap
        assert sess.send(filler, prio=Prio.HI) is True

        res = await svc.cancel_order(alpha, STOCK, order_uid=o1)
        assert sess.closed and sess._close_reason == "slow_consumer"
        assert res.cancel_uid > 0 and res.cancel_state is CancelState.DEFERRED
        assert not [p for p in link.rpc._pending.values() if p.method == "cancel_order"]
        assert _cancel_state(svc, res.cancel_uid) == "DEFERRED"
        assert _order(svc, o1).cancel_state is CancelState.DEFERRED
        assert app.repo.get_cancel_target(res.cancel_uid) is None

        await wait_until(cli.disconnected.is_set)
        await wait_until(lambda: app.agents.current_link("htsc-01") is None)
        cli2 = await connect_ready_agent(svc, handlers={"query_orders": _book_orders})
        await wait_until(lambda: _cancel_state(svc, res.cancel_uid) == "ACCEPTED")
        assert _cancel_keys(cli) == [] and _cancel_keys(cli2) == [str(res.cancel_uid)]
    finally:
        cli.close()
        if cli2 is not None:
            cli2.close()
        await svc.stop()


# ---------------------------------------------------------------------------------------------------------------
# §12.5 crash recovery of SENT cancels (T-NB-SVC-16)
# ---------------------------------------------------------------------------------------------------------------


class _GatewayCrash(BaseException):
    """Process death at an injected point: not an Exception, so no handler on the way out can absorb it."""


_REPLYING_PLANS = frozenset({"ok", "rejected", "cancelled", "cancel_pending", "done_err", "dropped"})


def _real_dropped_stale(req_id: int, sid: int, params: dict[str, Any]) -> tuple[dict[str, Any], tuple[str, str]]:
    """Run the real qmt_agent ``Dispatcher.submit()`` with a full resident dispatch queue and read the entry back
    through the real ``m_sys_dispatch_status``: returns (journal entry, error reply)."""
    from qmt_agent import dispatcher as agent_dispatcher
    from qmt_agent.methods import m_sys_dispatch_status

    rt = SimpleNamespace(
        config=SimpleNamespace(journal_capacity=64, readonly_coalesce=False),
        instance_id="journal-probe",
        boot_us=0,
        link=SimpleNamespace(is_current_live=lambda conn: True, aseq_head=lambda: 0),
    )
    disp = agent_dispatcher.Dispatcher(rt)
    rt.dispatcher = disp
    disp._heap.extend([None] * agent_dispatcher.QUEUE_MAX_SIZE)
    replies: list[tuple[str, str]] = []
    disp._send_err = lambda conn, rid, code, msg, data=None: replies.append((code, msg))
    conn = SimpleNamespace(sid=sid, live=True, closed=False, gen=1, codec="json")
    disp.submit(conn, {"id": req_id, "m": "cancel_order", "sid": sid, "p": dict(params)})
    key = "C:" + str(params["cancel_key"])
    status = m_sys_dispatch_status(rt, {"keys": [key]})
    return dict(status["entries"][key]), replies[0]


class _AgentProcess:
    """One simulated Agent process. Its instance_id, DispatchJournal snapshot and the broker book survive Gateway
    restarts; ``plans`` (by broker_order_id) script what happens to each cancel."""

    def __init__(self, instance_id: str, book: dict[str, dict[str, Any]], *, evicted: int = 0) -> None:
        self.instance_id = instance_id
        self.book = book
        self.evicted = evicted
        self.boot_us = 1764630000000000
        self.journal: dict[str, dict[str, Any]] = {}
        self.plans: dict[str, str] = {}
        self.cancels_seen: list[str] = []
        self.status_calls: list[list[str]] = []
        self.status_raw: list[bytes] = []
        self.dropped_real: list[dict[str, Any]] = []

    def handlers(self) -> dict[str, RpcHandler]:
        return {
            "query_orders": self._query_orders,
            "sys.dispatch_status": self._dispatch_status,
            "cancel_order": self._cancel_order,
        }

    def _query_orders(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        agent.send(t=MSG_RPC_RESP, id=rid, p=_orders_reply(self.book, p))

    def _dispatch_status(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        keys = [str(k) for k in p["keys"]]
        reply = {
            "instance_id": self.instance_id,
            "evicted": self.evicted,
            "boot_us": self.boot_us,
            "entries": {k: dict(self.journal[k]) for k in keys if k in self.journal},
            "aseq_at": 0,
        }
        self.status_calls.append(keys)
        self.status_raw.append(msgspec.json.encode(reply))
        agent.send(t=MSG_RPC_RESP, id=rid, p=reply)

    def _error(self, agent: ScriptedAgent, rid: int, code: str, msg: str) -> None:
        agent.send_raw(
            encode_envelope(t=MSG_RPC_RESP, ts_us=T0_US, codec=CODEC_JSON, id=rid, e=ErrorBody(code=code, msg=msg))
        )

    def _cancel_order(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        key = "C:" + str(p["cancel_key"])
        sysid = str(p["broker_order_id"])
        self.cancels_seen.append(str(p["cancel_key"]))
        sid = agent.last_sid or 0
        plan = self.plans.get(sysid, "ok")
        done_ok = {"state": JOURNAL_DONE_OK, "sid": sid, "t_recv_us": T0_US, "t_done_us": T0_US + 800}
        if plan in ("ok", "rejected", "cancelled", "cancel_pending"):
            if plan == "cancelled":
                self.book[sysid]["status"] = 54
            elif plan == "cancel_pending":
                self.book[sysid]["status"] = 51
            self.journal[key] = done_ok
            agent.send(t=MSG_RPC_RESP, id=rid, p={"accepted": plan != "rejected", "aseq_at": 0})
        elif plan == "done_err":
            self.journal[key] = {
                **done_ok,
                "state": JOURNAL_DONE_ERR,
                "err_code": E_QMT_EXCEPTION,
                "err_msg": "cancel_order_stock raised",
            }
            self._error(agent, rid, E_QMT_EXCEPTION, "cancel_order_stock raised")
        elif plan == "dropped":
            entry, (code, msg) = _real_dropped_stale(rid, sid, p)
            self.dropped_real.append(entry)
            self.journal[key] = entry
            self._error(agent, rid, code, msg)
        elif plan == "unknown":
            self.journal[key] = {"state": "PARKED_BY_A_FUTURE_AGENT", "sid": sid, "t_recv_us": T0_US}
        elif plan == "dispatching":
            self.journal[key] = {"state": JOURNAL_DISPATCHING, "sid": sid, "t_recv_us": T0_US}
        # "hold": received, never answered, no journal entry left (evicted / other process)


def _assert_real_status_contract(agent: _AgentProcess) -> None:
    """Every scripted sys.dispatch_status reply has exactly the real Agent shape (no result/accepted fields)."""
    for raw in agent.status_raw:
        reply = msgspec.json.decode(raw)
        msgspec.convert(reply, DispatchStatusDTO, strict=True)
        assert set(reply) == {"instance_id", "evicted", "boot_us", "entries", "aseq_at"}
        for entry in reply["entries"].values():
            assert {"state", "sid", "t_recv_us"} <= set(entry) <= ENTRY_KEYS


def _inject_crash_before_persist(svc: GatewayService) -> list[int]:
    """The Agent's cancel result reaches the Gateway, which dies before persisting it: nothing is written."""
    hits: list[int] = []

    def _die(order_uid: int, cancel_uid: int, **_kw: Any) -> None:
        hits.append(cancel_uid)

    svc._app.oms._apply_cancel_rpc_result = _die  # type: ignore[method-assign]
    return hits


async def _crash_after_dispatch(
    db: Path,
    clock: FakeClock,
    agent: _AgentProcess,
    plans: dict[str, str],
    *,
    before_crash: Callable[[GatewayService, dict[str, tuple[int, int]]], None] | None = None,
) -> dict[str, tuple[int, int]]:
    """Run 1: one accepted order per plan, send each cancel (SENT, anchored to ``agent``) and kill the Gateway
    after the Agent handled them but before any result was persisted. Returns ``{sysid: (order_uid, cancel_uid)}``."""
    svc = await _start(db, clock)
    cli = await connect_ready_agent(svc, instance_id=agent.instance_id, handlers=agent.handlers())
    out: dict[str, tuple[int, int]] = {}
    try:
        alpha = _sctx("alpha", [STOCK])
        uids = {s: await _accepted(svc, alpha, _cmd("alpha", f"cid-{s}"), sysid=s, book=agent.book) for s in plans}
        agent.plans.update(plans)
        hits = _inject_crash_before_persist(svc)
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None
        for sysid, uid in uids.items():
            res = await svc.cancel_order(alpha, STOCK, order_uid=uid)
            assert res.cancel_state is CancelState.SENT
            out[sysid] = (uid, res.cancel_uid)
        replying = sum(1 for p in plans.values() if p in _REPLYING_PLANS)
        await wait_until(lambda: len(agent.cancels_seen) >= len(plans) and len(hits) == replying)
        for _uid, cancel_uid in out.values():
            assert _cancel_state(svc, cancel_uid) == "SENT"
            assert svc._app.repo.get_cancel_target(cancel_uid) == f"{link.instance_id}:{link.instance_gen}"
        if before_crash is not None:
            before_crash(svc, out)
    finally:
        cli.close()
        await svc.stop()
    return out


async def _restart(
    db: Path,
    clock: FakeClock,
    agent: _AgentProcess,
    *,
    pre_connect: Callable[[GatewayService], None] | None = None,
) -> tuple[GatewayService, ScriptedAgent, list[int]]:
    """Run 2: rebuild the Gateway on the same database and let ``agent`` register (register recon + READY hook)."""
    svc = await _start(db, clock)
    if pre_connect is not None:
        pre_connect(svc)
    probes: list[int] = []
    real_probe = svc._app.reconciler.request_order_probe

    def _probe(order_uid: int) -> None:
        probes.append(order_uid)
        real_probe(order_uid)

    svc._app.reconciler.request_order_probe = _probe  # type: ignore[method-assign]
    cli = await connect_ready_agent(svc, instance_id=agent.instance_id, handlers=agent.handlers())
    await wait_until(lambda: not svc._app.oms._cancel_status_inflight)
    return svc, cli, probes


async def _periods(svc: GatewayService, clock: FakeClock, n: int) -> None:
    for _ in range(n):
        clock.advance(1.0)
        svc._app.reconciler.tick()
        await asyncio.sleep(0)
        await wait_until(lambda: not svc._app.oms._cancel_status_inflight)


async def test_nb_svc_16_sent_cancel_crash_recovery(tmp_path: Path) -> None:
    """T-NB-SVC-16: real crash points + Gateway rebuilt on the same DB; the scripted Agent's sys.dispatch_status
    replies follow the real DispatchStatusDTO contract. Cases A-F and one-shot suppression of uncertain cancels."""
    clock = FakeClock()
    fixture = json.loads(DROPPED_STALE_FIXTURE.read_text(encoding="utf-8"))
    frozen = {"instance_id": "i", "evicted": 0, "boot_us": 0, "entries": {"C:1": fixture}}
    msgspec.convert(frozen, DispatchStatusDTO, strict=True)
    assert fixture["state"] == JOURNAL_DROPPED_STALE and set(fixture) == {"state", "sid", "t_recv_us", "t_done_us"}

    # --- A: not enqueued (crash after the SENT commit, before send()) -> provably undelivered -> resent once ---
    db_a = tmp_path / "case_a.db"
    agent_a = _AgentProcess("inst-1", {})
    svc = await _start(db_a, clock)
    cli = await connect_ready_agent(svc, instance_id="inst-1", handlers=agent_a.handlers())
    try:
        alpha = _sctx("alpha", [STOCK])
        uid_a = await _accepted(svc, alpha, _cmd("alpha", "cid-a"), sysid="SA", book=agent_a.book)
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None
        sess: Any = link.session
        real_send = sess.send

        def _send(frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            if b'"cancel_order"' in frame:
                raise _GatewayCrash()
            return bool(real_send(frame, prio, coalesce_key))

        sess.send = _send
        with pytest.raises(_GatewayCrash):
            await svc.cancel_order(alpha, STOCK, order_uid=uid_a)
        sess.send = real_send
        cuid_a = int(_cancel_rows(svc)[-1]["cancel_uid"])
        target_a = f"{link.instance_id}:{link.instance_gen}"
    finally:
        cli.close()
        await svc.stop()
    assert agent_a.cancels_seen == [] and target_a == "inst-1:1"

    def _still_sent(svc_new: GatewayService) -> None:
        assert _cancel_state(svc_new, cuid_a) == "SENT"
        assert svc_new._app.repo.get_cancel_target(cuid_a) == target_a
        assert svc_new._app.oms._cancel_verify == {cuid_a: uid_a}

    svc, cli, probes = await _restart(db_a, clock, agent_a, pre_connect=_still_sent)
    try:
        app = svc._app
        await wait_until(lambda: _cancel_state(svc, cuid_a) == "ACCEPTED")
        assert agent_a.cancels_seen == [str(cuid_a)]  # original cancel_uid, exactly once at the counter
        assert agent_a.status_calls == [[f"C:{cuid_a}"]]
        assert app.repo.get_cancel_target(cuid_a) is None and probes == [] and _uncertain(svc) == []
        _assert_real_status_contract(agent_a)
    finally:
        cli.close()
        await svc.stop()

    # --- A': as A, but a newer cancel is created after the restart and flushed on READY before the status reply:
    # latest request wins -> the provably undelivered old one is ABANDONED and never reaches the counter ---
    db_a2 = tmp_path / "case_a2.db"
    agent_a2 = _AgentProcess("inst-1", {})
    svc = await _start(db_a2, clock)
    cli = await connect_ready_agent(svc, instance_id="inst-1", handlers=agent_a2.handlers())
    try:
        alpha = _sctx("alpha", [STOCK])
        uid_a2 = await _accepted(svc, alpha, _cmd("alpha", "cid-a2"), sysid="SA2", book=agent_a2.book)
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None
        sess = link.session
        real_send2 = sess.send

        def _send2(frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            if b'"cancel_order"' in frame:
                raise _GatewayCrash()
            return bool(real_send2(frame, prio, coalesce_key))

        sess.send = _send2
        with pytest.raises(_GatewayCrash):
            await svc.cancel_order(alpha, STOCK, order_uid=uid_a2)
        sess.send = real_send2
        cuid_old = int(_cancel_rows(svc)[-1]["cancel_uid"])
    finally:
        cli.close()
        await svc.stop()
    newer: list[int] = []

    def _cancel_again(svc_new: GatewayService) -> None:
        res = svc_new._app.oms.cancel_order(_sctx("alpha", [STOCK]), STOCK, order_uid=uid_a2, source="STRATEGY")
        assert res.cancel_uid > cuid_old and res.cancel_state is CancelState.DEFERRED
        newer.append(res.cancel_uid)

    svc, cli, probes = await _restart(db_a2, clock, agent_a2, pre_connect=_cancel_again)
    try:
        await wait_until(lambda: _cancel_state(svc, newer[0]) == "ACCEPTED")
        await _periods(svc, clock, 2)
        assert agent_a2.cancels_seen == [str(newer[0])]
        assert agent_a2.status_calls == [[f"C:{cuid_old}"]]
        assert _cancel_state(svc, cuid_old) == "ABANDONED"
        assert svc._app.repo.get_cancel_target(cuid_old) is None
        assert cuid_old not in svc._app.oms._cancel_verify and probes == [] and _uncertain(svc) == []
        _assert_real_status_contract(agent_a2)
    finally:
        cli.close()
        await svc.stop()

    # --- A'': as A' but the old cancel's journal entry is DONE_ERR: its late FAILED settles only its own row and
    # anchor; the order's aggregate cancel_state stays with the newer in-flight request, no order_update ---
    db_a3 = tmp_path / "case_a3.db"
    agent_a3 = _AgentProcess("inst-1", {})
    out_a3 = await _crash_after_dispatch(db_a3, clock, agent_a3, {"SA3": "done_err"})
    uid_a3, cuid_a3 = out_a3["SA3"]
    agent_a3.plans["SA3"] = "hold"
    newer3: list[int] = []

    def _cancel_again3(svc_new: GatewayService) -> None:
        res = svc_new._app.oms.cancel_order(_sctx("alpha", [STOCK]), STOCK, order_uid=uid_a3, source="STRATEGY")
        assert res.cancel_uid > cuid_a3
        newer3.append(res.cancel_uid)

    svc, cli, probes = await _restart(db_a3, clock, agent_a3, pre_connect=_cancel_again3)
    try:
        await wait_until(lambda: _cancel_state(svc, cuid_a3) == "FAILED")
        row3 = svc._app.repo.get_cancel_request(cuid_a3)
        assert row3 is not None and row3.err_code == E_QMT_CANCEL_FAILED
        assert svc._app.repo.get_cancel_target(cuid_a3) is None
        assert _cancel_state(svc, newer3[0]) == "SENT"
        assert _order(svc, uid_a3).cancel_state is CancelState.SENT
        assert str(newer3[0]) in agent_a3.cancels_seen
    finally:
        cli.close()
        await svc.stop()

    # --- A''': online late reply: c1 still in flight when c2 (past cancel_resend_ms) is sent; c1's error reply then
    # arrives -> c1 row FAILED, order stays SENT for c2 and no order_update is emitted; c2's ACCEPTED applies ---
    held_c: list[int] = []

    def _hold_cancel(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        held_c.append(rid)

    svc = await _start(tmp_path / "case_a4.db", clock)
    cli = await connect_ready_agent(svc, handlers={"cancel_order": _hold_cancel})
    try:
        app = svc._app
        alpha = _sctx("alpha", [STOCK])
        uid4 = await _accepted(svc, alpha, _cmd("alpha", "cid-a4"), sysid="SA4")
        c1 = await svc.cancel_order(alpha, STOCK, order_uid=uid4)
        await wait_until(lambda: len(held_c) == 1)
        clock.advance(2.5)  # past cancel_resend_ms, inside rpc_timeouts_ms.cancel_order
        c2 = await svc.cancel_order(alpha, STOCK, order_uid=uid4)
        assert c2.cancel_uid > c1.cancel_uid and c2.cancel_state is CancelState.SENT
        await wait_until(lambda: len(held_c) == 2)
        head4 = app.bus.head.get(STOCK, 0)
        cli.send_raw(
            encode_envelope(
                t=MSG_RPC_RESP,
                ts_us=T0_US,
                codec=CODEC_JSON,
                id=held_c[0],
                e=ErrorBody(code=E_QMT_EXCEPTION, msg="late failure of c1"),
            )
        )
        await wait_until(lambda: _cancel_state(svc, c1.cancel_uid) == "FAILED")
        assert _order(svc, uid4).cancel_state is CancelState.SENT
        assert _cancel_state(svc, c2.cancel_uid) == "SENT"
        assert app.repo.get_cancel_target(c1.cancel_uid) is None
        assert app.repo.get_cancel_target(c2.cancel_uid) is not None
        assert app.bus.read_events(SEED, STOCK, head4) == []
        cli.send(t=MSG_RPC_RESP, id=held_c[1], p={"accepted": True, "aseq_at": 0})
        await wait_until(lambda: _order(svc, uid4).cancel_state is CancelState.ACCEPTED)
        assert _cancel_state(svc, c2.cancel_uid) == "ACCEPTED"
    finally:
        cli.close()
        await svc.stop()

    # --- B: executed, crash before the result was persisted (one Gateway restart covers every journal state) ---
    db_b = tmp_path / "case_b.db"
    agent_b = _AgentProcess("inst-1", {})
    plans_b = {
        "SB-CXL": "cancelled",
        "SB-PEND": "cancel_pending",
        "SB-ERR": "done_err",
        "SB-DROP": "dropped",
        "SB-UNK": "unknown",
        "SB-DISP": "dispatching",
    }
    out_b = await _crash_after_dispatch(db_b, clock, agent_b, plans_b)
    assert len(agent_b.dropped_real) == 1
    real_entry = agent_b.dropped_real[0]
    assert set(real_entry) == set(fixture) and real_entry["state"] == fixture["state"]
    assert all(isinstance(real_entry[k], int) for k in ("sid", "t_recv_us", "t_done_us"))
    seen_before = len(agent_b.cancels_seen)
    svc, cli, probes = await _restart(db_b, clock, agent_b)
    try:
        app = svc._app
        cx = {s: c for s, (_u, c) in out_b.items()}
        ux = {s: u for s, (u, _c) in out_b.items()}
        await _periods(svc, clock, 4)  # DISPATCHING exceeds rpc_timeouts_ms.cancel_order (3 s)

        assert _cancel_state(svc, cx["SB-CXL"]) == "DONE" and app.repo.get_cancel_target(cx["SB-CXL"]) is None
        assert _order(svc, ux["SB-PEND"]).state is OrderState.CANCEL_PENDING
        assert _cancel_state(svc, cx["SB-PEND"]) == "SENT" and app.repo.get_cancel_target(cx["SB-PEND"]) is not None
        for sysid, msg in (("SB-ERR", "cancel_order_stock raised"), ("SB-DROP", "agent queue full")):
            row = app.repo.get_cancel_request(cx[sysid])
            assert row is not None and (row.state, row.err_code, row.err_msg) == ("FAILED", E_QMT_CANCEL_FAILED, msg)
            assert _order(svc, ux[sysid]).cancel_state is CancelState.FAILED
            assert app.repo.get_cancel_target(cx[sysid]) is None
        for sysid in ("SB-UNK", "SB-DISP"):
            assert _cancel_state(svc, cx[sysid]) == "SENT"
        reasons = {(d["cancel_uid"], d["reason"]) for d in _uncertain(svc)}
        assert reasons == {(cx["SB-UNK"], "unknown_state"), (cx["SB-DISP"], "pending_timeout")}
        assert sorted(probes) == sorted([ux["SB-UNK"], ux["SB-DISP"]])
        queried = [k for call in agent_b.status_calls for k in call]
        assert f"C:{cx['SB-CXL']}" not in queried and f"C:{cx['SB-PEND']}" not in queried
        assert queried.count(f"C:{cx['SB-DISP']}") == 4
        assert len(agent_b.cancels_seen) == seen_before  # nothing was resent
        _assert_real_status_contract(agent_b)
    finally:
        cli.close()
        await svc.stop()

    # --- B: DONE_OK with broker accepted=True vs accepted=False: identical journal snapshot, both uncertain ---
    snapshots: list[bytes] = []
    for accepted in (True, False):
        db_ok = tmp_path / f"case_b_ok_{accepted}.db"
        agent_ok = _AgentProcess("inst-1", {})
        out_ok = await _crash_after_dispatch(db_ok, clock, agent_ok, {"SOK": "ok" if accepted else "rejected"})
        uid_ok, cuid_ok = out_ok["SOK"]
        svc, cli, probes = await _restart(db_ok, clock, agent_ok)
        try:
            app = svc._app
            assert _cancel_state(svc, cuid_ok) == "SENT" and app.repo.get_cancel_target(cuid_ok) == "inst-1:1"
            assert probes == [uid_ok] and agent_ok.cancels_seen == [str(cuid_ok)]
            assert _uncertain(svc) == [{"order_uid": uid_ok, "cancel_uid": cuid_ok, "reason": "done_ok_no_result"}]
            snapshots.append(agent_ok.status_raw[0])
            _assert_real_status_contract(agent_ok)
            if accepted:
                # One-shot suppression across 30 periods while the order stays open.
                await _periods(svc, clock, 30)
                assert agent_ok.status_calls == [[f"C:{cuid_ok}"]] and len(_uncertain(svc)) == 1
                assert _cancel_state(svc, cuid_ok) == "SENT"
                # The probe then finds the order cancelled -> the next period settles DONE and drops the anchor.
                agent_ok.book["SOK"]["status"] = 54
                assert await app.reconciler._probe_order_at_broker(uid_ok) is True
                assert _order(svc, uid_ok).state is OrderState.CANCELLED
                await _periods(svc, clock, 1)
                assert _cancel_state(svc, cuid_ok) == "DONE" and app.repo.get_cancel_target(cuid_ok) is None
                assert app.oms._cancel_verify == {} and app.oms._cancel_uncertain == set()
                assert agent_ok.status_calls == [[f"C:{cuid_ok}"]] and len(_uncertain(svc)) == 1
            assert agent_ok.cancels_seen == [str(cuid_ok)]
        finally:
            cli.close()
            await svc.stop()
    assert snapshots[0] == snapshots[1]

    # --- C: target journal evicted the entry (evicted > 0) -> uncertain, not resent ---
    db_c = tmp_path / "case_c.db"
    agent_c = _AgentProcess("inst-1", {})
    out_c = await _crash_after_dispatch(db_c, clock, agent_c, {"SC": "hold"})
    agent_c.evicted = 3
    svc, cli, probes = await _restart(db_c, clock, agent_c)
    try:
        uid_c, cuid_c = out_c["SC"]
        assert _uncertain(svc) == [{"order_uid": uid_c, "cancel_uid": cuid_c, "reason": "journal_evicted"}]
        assert _cancel_state(svc, cuid_c) == "SENT" and probes == [uid_c]
        assert agent_c.cancels_seen == [str(cuid_c)] and agent_c.status_calls == [[f"C:{cuid_c}"]]
        _assert_real_status_contract(agent_c)
    finally:
        cli.close()
        await svc.stop()

    # --- D: the Agent restarted (new instance_id) -> anchor mismatch -> uncertain, journal never consulted ---
    db_d = tmp_path / "case_d.db"
    agent_d = _AgentProcess("inst-1", {})
    out_d = await _crash_after_dispatch(db_d, clock, agent_d, {"SD": "hold"})
    agent_d2 = _AgentProcess("inst-2", agent_d.book)
    svc, cli, probes = await _restart(db_d, clock, agent_d2)
    try:
        uid_d, cuid_d = out_d["SD"]
        assert _uncertain(svc) == [{"order_uid": uid_d, "cancel_uid": cuid_d, "reason": "target_changed"}]
        assert _cancel_state(svc, cuid_d) == "SENT" and probes == [uid_d]
        assert agent_d2.status_calls == [] and agent_d2.cancels_seen == []
    finally:
        cli.close()
        await svc.stop()

    # --- E: placed via instance A, cancel SENT to takeover instance B, crash; A comes back (same gen) ---
    db_e = tmp_path / "case_e.db"
    book_e: dict[str, dict[str, Any]] = {}
    proc_a = _AgentProcess("inst-A", book_e)
    proc_b = _AgentProcess("inst-B", book_e)
    proc_b.plans["SE"] = "hold"
    svc = await _start(db_e, clock)
    cli = await connect_ready_agent(svc, instance_id="inst-A", handlers=proc_a.handlers())
    cli_b: ScriptedAgent | None = None
    try:
        alpha = _sctx("alpha", [STOCK])
        uid_e = await _accepted(svc, alpha, _cmd("alpha", "cid-e"), sysid="SE", book=book_e)
        gen_a = svc._app.agents.current_link("htsc-01").instance_gen  # type: ignore[union-attr]
        cli.close()
        await wait_until(lambda: svc._app.agents.current_link("htsc-01") is None)
        cli_b = await connect_ready_agent(svc, instance_id="inst-B", handlers=proc_b.handlers())
        link_b = svc._app.agents.current_link("htsc-01")
        assert link_b is not None and link_b.instance_gen != gen_a
        cuid_e = (await svc.cancel_order(alpha, STOCK, order_uid=uid_e)).cancel_uid
        await wait_until(lambda: proc_b.cancels_seen == [str(cuid_e)])
        assert svc._app.repo.get_cancel_target(cuid_e) == f"inst-B:{link_b.instance_gen}"
    finally:
        if cli_b is not None:
            cli_b.close()
        await svc.stop()
    svc, cli, probes = await _restart(db_e, clock, proc_a)
    try:
        assert svc._app.agents.current_link("htsc-01").instance_gen == gen_a  # type: ignore[union-attr]
        assert _uncertain(svc) == [{"order_uid": uid_e, "cancel_uid": cuid_e, "reason": "target_changed"}]
        assert _cancel_state(svc, cuid_e) == "SENT" and probes == [uid_e]
        assert proc_a.status_calls == [] and proc_a.cancels_seen == []
    finally:
        cli.close()
        await svc.stop()

    # --- F: SENT left by a pre-upgrade Gateway (no anchor) -> uncertain "no_target" ---
    db_f = tmp_path / "case_f.db"
    agent_f = _AgentProcess("inst-1", {})
    out_f = await _crash_after_dispatch(db_f, clock, agent_f, {"SF": "hold"})
    uid_f, cuid_f = out_f["SF"]
    conn = sqlite3.connect(str(db_f))
    try:
        conn.execute("DELETE FROM meta WHERE key = ?", (f"cancel_target:{cuid_f}",))
        conn.commit()
    finally:
        conn.close()
    svc, cli, probes = await _restart(db_f, clock, agent_f)
    try:
        assert _uncertain(svc) == [{"order_uid": uid_f, "cancel_uid": cuid_f, "reason": "no_target"}]
        assert _cancel_state(svc, cuid_f) == "SENT" and probes == [uid_f]
        assert agent_f.status_calls == [] and agent_f.cancels_seen == [str(cuid_f)]
    finally:
        cli.close()
        await svc.stop()

    # --- startup: SENT on orders that reached a terminal state before the crash settles at load_from_db() ---
    db_t = tmp_path / "case_t.db"
    agent_t = _AgentProcess("inst-1", {})

    def _terminal_before_crash(svc_run: GatewayService, out: dict[str, tuple[int, int]]) -> None:
        _ingest(svc_run, _broker_order(svc_run, out["ST-C"][0], sysid="ST-C", status=54))
        _ingest_trade(svc_run, out["ST-F"][0], "T-ST-F", sysid="ST-F")
        assert _order(svc_run, out["ST-C"][0]).state is OrderState.CANCELLED
        assert _order(svc_run, out["ST-F"][0]).state is OrderState.FILLED

    out_t = await _crash_after_dispatch(
        db_t, clock, agent_t, {"ST-C": "hold", "ST-F": "hold"}, before_crash=_terminal_before_crash
    )
    svc = await _start(db_t, clock)
    try:
        for sysid, expect in (("ST-C", "DONE"), ("ST-F", "ABANDONED")):
            cuid = out_t[sysid][1]
            assert _cancel_state(svc, cuid) == expect and svc._app.repo.get_cancel_target(cuid) is None
        assert svc._app.oms._cancel_verify == {}
    finally:
        await svc.stop()


# --- Merged from tests/component/test_p2b_cancel_probe.py ---

TOK = "p2b13_agent_secret_token_at_least_32_characters_01"


def _make_gw_cfg(tmp_path: Path) -> Any:
    return load_config_text(
        f"""
node_id: "1"
database:
  path: "{(tmp_path / 'gw.db').as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
  codec_preference: [json]
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK}"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
quotes:
  source_agents: [htsc-01]
"""
    )


def test_p2b_13_http_error_status_mapping() -> None:
    pytest.importorskip("fastapi")
    from qmt_gateway.web.errors import HTTP_STATUS

    assert HTTP_STATUS[E_QMT_PERMISSION] == 403
    assert HTTP_STATUS[E_QMT_DATA_NOT_READY] == 503
    assert HTTP_STATUS[E_QMT_API_UNAVAILABLE] == 501


async def test_p2b_review_probe_attempts_survives_first_attempt_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Opus P2-6: _probe_order_at_broker_attempts catches attempt-1 exception and executes attempt-2."""
    import qmt_gateway.core.reconciler as recon_mod

    monkeypatch.setattr(recon_mod, "UNCANCELLABLE_PROBE_RETRY_S", 0.01)
    svc = await GatewayService.start(_make_gw_cfg(tmp_path), auth_fail_delay_range=(0.0, 0.01))
    try:
        attempts: list[int] = []

        async def _flaky_probe(uid: int) -> bool:
            attempts.append(uid)
            if len(attempts) == 1:
                raise RuntimeError("transient sqlite lock")
            return True

        monkeypatch.setattr(svc._app.reconciler, "_probe_order_at_broker", _flaky_probe)
        await svc._app.reconciler._probe_order_at_broker_attempts(42)
        assert attempts == [42, 42]
    finally:
        await svc.stop()


# --- Merged from tests/component/test_nb_service_facade.py ---

async def test_nb_svc_10_northbound_facade_smoke(tmp_path: Path) -> None:
    """T-NB-SVC-10: each northbound facade method works end to end; ``clock`` is the service clock (read-only)."""
    clock = FakeClock()
    db_path = tmp_path / "svc10.db"
    svc = await _start(db_path, clock)
    cli = await connect_ready_agent(svc)
    try:
        assert svc.clock is clock
        assert svc.clock.now_us() == clock.now_us()
        with pytest.raises(AttributeError):
            svc.clock = FakeClock()  # type: ignore[misc]

        epoch = svc.seq_epoch
        with sqlite3.connect(db_path) as conn:
            row = conn.execute("SELECT value FROM meta WHERE key = 'db_uuid'").fetchone()
        assert isinstance(epoch, str) and epoch and row is not None and row[0] == epoch

        alpha = _sctx("alpha", [STOCK])
        accepted = await _accepted(svc, alpha, _cmd("alpha", "a1"), sysid="S1")
        submitted = await _submitted(svc, alpha, _cmd("alpha", "a2"))
        await _accepted(svc, SEED, _cmd("beta", "b1"), sysid="SB")

        cur = svc.event_cursor(STOCK)
        assert cur.head > 0 and cur.retention_low == 1
        alpha_head = svc.owner_head(STOCK, "alpha")
        assert 0 < alpha_head < cur.head == svc.owner_head(STOCK, "beta")
        assert svc.owner_head(STOCK, "nobody") == 0
        assert tuple(svc.event_cursor(CREDIT)) == (0, 1)

        sub = _RecSub(alpha, name="svc10")
        with pytest.raises(GatewayError) as ei:
            svc.attach_event_subscriber_sync(alpha, _RecSub(alpha, name="denied"), CREDIT, 0)
        assert ei.value.code == E_FORBIDDEN
        assert svc.attach_event_subscriber_sync(alpha, sub, STOCK, 0) == "replaying"
        assert await svc.continue_event_replay(sub, STOCK) == "live"
        replayed = sub.evs(STOCK)
        assert replayed and replayed[-1] == alpha_head and replayed == sorted(replayed)
        assert ("replay_done", STOCK, cur.head) in sub.items

        third = await _submitted(svc, alpha, _cmd("alpha", "a3"))
        assert sub.evs(STOCK)[-1] == svc.owner_head(STOCK, "alpha") > alpha_head
        svc.detach_event_subscriber(sub)
        assert sub.detached == ["closed"]
        delivered = len(sub.items)
        await _submitted(svc, alpha, _cmd("alpha", "a4"))
        assert len(sub.items) == delivered

        assert svc.open_order_counts_by_strategy() == {"alpha": 4, "beta": 1}
        report = svc.cancel_orders_on_disconnect("alpha", [STOCK])
        assert isinstance(report, DisconnectCancelReport) and report.strategy_id == "alpha"
        outcomes = {i.order_uid: i.outcome for i in report.items}
        assert outcomes[accepted] == "sent"
        assert outcomes[submitted] == outcomes[third] == "deferred"
        assert report.data()["sent"] == 1 and report.data()["skipped"] == {}

        svc.emit_alert("NB_FACADE_SMOKE", msg="facade smoke", data={"strategy_id": "alpha"})
        alert = svc.health().recent_alerts[-1]
        assert (alert.code, alert.level, alert.msg, alert.data) == (
            "NB_FACADE_SMOKE",
            "WARNING",
            "facade smoke",
            {"strategy_id": "alpha"},
        )

        res = await svc.subscribe_quotes(alpha, ["600000.SH"], rollback_failed=True)
        assert res.subscribed == ["600000.SH"]
        assert svc.release_quote_caller(alpha) == ["600000.SH"]
        assert svc.release_quote_caller(alpha) == []
    finally:
        cli.close()
        await svc.stop()


# --- Merged from tests/component/test_nb_account_cache.py ---

ACCOUNT = "htsc_stock_01"
CACHE_TOK_A = "htsc01_nb_cache_test_token_at_least_32_characters"


def _cache_cfg(db_path: Path) -> Any:
    return load_config_text(
        f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
  hb_interval_ms: 1000
  hb_timeout_ms: 5000
  auth_timeout_ms: 2000
agents:
  htsc-01: {{provider: htsc, auth_token: "{CACHE_TOK_A}"}}
accounts:
  {ACCOUNT}: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
quotes:
  source_agents: [htsc-01]
"""
    )


class _GatedPositionsAgent(ScriptedAgent):
    """Scripted Agent that holds ``query_positions`` replies while ``gated`` until ``release_positions()``."""

    def __init__(self, url: str) -> None:
        super().__init__(url)
        self.gated = False
        self.positions_reqs: list[int] = []
        self.held_ids: list[int] = []

    def on_frame(self, frame: bytes) -> None:
        env, c = decode_envelope(frame)
        if env.m == "query_positions" and env.id is not None:
            self.positions_reqs.append(env.id)
            if self.gated:
                self.rpc_reqs.append((env.id, env.m, decode_payload_dict(env.p, c)))
                self.held_ids.append(env.id)
                return
        super().on_frame(frame)

    def release_positions(self, positions: list[dict[str, Any]]) -> None:
        for rid in self.held_ids:
            self.send(t=MSG_RPC_RESP, id=rid, p={"positions": positions, "aseq_at": 0})
        self.held_ids.clear()


async def test_nb_svc_09_concurrent_position_refreshes_share_one_agent_request(tmp_path: Path) -> None:
    """T-NB-SVC-09: 8 concurrent get_positions(max_age_ms=0) trigger one Agent request; cancelling one caller
    neither cancels that request nor deprives the other callers of its result."""
    clock = FakeClock()
    svc = await GatewayService.start(
        _cache_cfg(tmp_path / "svc09.db"), clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False
    )
    cli = _GatedPositionsAgent(svc.bound_addresses[0])
    try:
        await cli.connect()
        cli.send(
            t=MSG_REGISTER,
            id=1,
            p=reg_payload("htsc-01", "htsc", CACHE_TOK_A, [{"broker_account_id": "8880001", "account_type": "STOCK"}]),
        )
        await cli.recv_type(MSG_REGISTER_ACK, timeout=5.0)
        await wait_until(lambda: svc._app.agents.account_state(ACCOUNT) is AccountReadiness.READY)
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None
        ctx = CallerContext.internal("svc09")

        clock.advance_ms(5)  # the recovery snapshot is now older than max_age_ms=0
        cli.gated = True
        baseline = len(cli.positions_reqs)
        callers = [asyncio.create_task(svc.get_positions(ctx, ACCOUNT, max_age_ms=0)) for _ in range(8)]
        await wait_until(lambda: len(cli.held_ids) == 1)
        await asyncio.sleep(0.05)  # any extra (uncoalesced) request would have reached the Agent by now
        assert len(cli.positions_reqs) == baseline + 1

        callers[0].cancel()
        with pytest.raises(asyncio.CancelledError):
            await callers[0]
        await asyncio.sleep(0.01)
        shared = svc._app.cache._inflight[(ACCOUNT, "positions")]
        assert not shared.done() and link.rpc.inflight_count >= 1  # the Agent request is still in flight

        row = {
            "broker_account_id": "8880001",
            "exchange": "SH",
            "instrument": "600000",
            "symbol": "600000.SH",
            "volume": 300,
            "can_use_volume": 200,
        }
        cli.release_positions([row])
        results = await asyncio.wait_for(asyncio.gather(*callers[1:]), timeout=5.0)
        for res in results:
            assert [(p.symbol, p.total_qty, p.available_qty) for p in res] == [("600000.SH", 300, 200)]
        assert len({id(res) for res in results}) == 7  # each caller gets its own list
        assert len(cli.positions_reqs) == baseline + 1
        assert (ACCOUNT, "positions") not in svc._app.cache._inflight and not shared.cancelled()

        # The flight ends with the request: a later forced refresh issues a new Agent request
        cli.gated = False
        clock.advance_ms(5)
        again = await svc.get_positions(ctx, ACCOUNT, max_age_ms=0)
        assert again == [] and len(cli.positions_reqs) == baseline + 2
    finally:
        cli.close()
        await svc.stop()
