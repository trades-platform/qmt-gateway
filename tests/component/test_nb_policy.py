"""Northbound disconnect and startup-grace cancel policy (design D15, tasks §18).

T-NB-DSC-01 .. T-NB-DSC-20. Real ``GatewayService`` + ``ScriptedAgent`` + started hub (``NbHarness``); FakeClock with
``run_ticker=False``: grace deadlines, ticks and activation entries are positioned explicitly, so every race is
deterministic. Orders are set up through the facade (strategy context) and broker reports ingested like the
reconciler does; the grace decision itself always runs through the hub (``tick()`` or the activation entry).
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping
import json
from pathlib import Path
import sqlite3
from typing import Any

import msgspec
import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_RISK_CANCEL_RATE, E_SAFE_MODE, E_SESSION_CLOSED, MSG_HB, MSG_RPC_RESP
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import AccountReadiness, CancelState, OrderBiz, OrderState
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.policy import INTROSPECTION_MAX, DisconnectDecision
from qmt_gateway.northbound.runtime import NorthboundHandle
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope
from qmt_gateway.protocol.dto import BrokerOrderDTO
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.transport.spi import Prio
from qmt_gateway.transport.tls import TlsClientSettings
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.helpers.pki import PkiMaterial
from tests.helpers.scripted_agent import ScriptedAgent, connect_ready_agent

SID = "alpha1"
GRACE_MS = 1000
DSC: dict[str, Any] = {"cancel_on_disconnect": True, "disconnect_grace_ms": GRACE_MS}
_BROKER_ACC = {STOCK: ("8880001", "STOCK"), CREDIT: ("8880002", "CREDIT")}
_LOGICAL = {"8880001": STOCK, "8880002": CREDIT}

Book = dict[str, dict[str, Any]]


# --------------------------------------------------------------------------------------------------- helpers


def _sctx(sid: str, accounts: tuple[str, ...] = (STOCK, CREDIT)) -> CallerContext:
    """The context an ACTIVE session of ``sid`` gets (owner = sid)."""
    return CallerContext(
        caller_id=f"strategy:{sid}",
        caller_kind="strategy",
        allowed_accounts=frozenset(accounts),
        allowed_owners=frozenset({sid}),
        can_trade=True,
        observe_all=False,
    )


def _order(h: NbHarness, uid: int) -> Any:
    o = h.svc._app.oms.get_or_load(uid)
    assert o is not None
    return o


async def _submitted(h: NbHarness, sid: str, cid: str, account: str = STOCK) -> int:
    """Place an order owned by ``sid`` (facade, strategy context) and wait for the Agent's dispatch ack."""
    biz = OrderBiz.BUY if account == STOCK else OrderBiz.COLLATERAL_BUY
    cmd = PlaceOrderCmd(sid, cid, account, biz, "600000.SH", qty=100, price_e4=100_000)
    uid = (await h.svc.place_order(_sctx(sid), cmd)).order.order_uid
    await h.wait_until(lambda: _order(h, uid).state is OrderState.SUBMITTED)
    return uid


def _broker_report(h: NbHarness, uid: int, sysid: str, status: int = 50) -> dict[str, Any]:
    o = _order(h, uid)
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
        "insert_date": h.svc._app.clock.trading_day(),
    }


def _ingest(h: NbHarness, raw: dict[str, Any]) -> None:
    app = h.svc._app
    link = app.agents.current_link("htsc-01")
    obs = ObsKey(link.instance_gen if link is not None else 1, 0, app.reconciler.next_query_seq())
    with UnitOfWork(app.db) as uow:
        app.oms.ingest_order(
            uow, app.router.get(_LOGICAL[raw["broker_account_id"]]), msgspec.convert(raw, BrokerOrderDTO), obs, "RECON"
        )


async def _accepted(h: NbHarness, sid: str, cid: str, account: str = STOCK, *, book: Book | None = None) -> int:
    """Place, then let the broker report it accepted (status 50) under a contract number: cancellable as SENT."""
    uid = await _submitted(h, sid, cid, account)
    raw = _broker_report(h, uid, f"S-{cid}")
    _ingest(h, raw)
    if book is not None:
        book[raw["order_sys_id"]] = raw
    assert _order(h, uid).state is OrderState.ACCEPTED
    return uid


def _book_handler(book: Book) -> Callable[[ScriptedAgent, int, dict[str, Any]], None]:
    """``query_orders`` handler of a scripted broker book (reconciliation after an Agent re-register)."""

    def handler(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        rows = [dict(o) for o in book.values() if o["broker_account_id"] == p["broker_account_id"]]
        agent.send(
            t=MSG_RPC_RESP, id=rid, p={"orders": rows, "count": len(rows), "total_seen": len(rows), "aseq_at": 0}
        )

    return handler


def _hold(store: list[int]) -> Callable[[ScriptedAgent, int, dict[str, Any]], None]:
    def handler(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        store.append(rid)

    return handler


def _agent(h: NbHarness) -> ScriptedAgent:
    assert h.agent is not None
    return h.agent


def _cancel_keys(agent: ScriptedAgent) -> list[str]:
    return [str(p["cancel_key"]) for _rid, m, p in agent.rpc_reqs if m == "cancel_order"]


def _place_count(agent: ScriptedAgent) -> int:
    return sum(1 for _rid, m, _p in agent.rpc_reqs if m == "place_order")


def _cancel_rows(h: NbHarness) -> list[sqlite3.Row]:
    return list(h.svc._app.db.conn.execute("SELECT * FROM cancel_requests ORDER BY cancel_uid").fetchall())


def _rows_for(h: NbHarness, uid: int) -> list[sqlite3.Row]:
    return [r for r in _cancel_rows(h) if int(r["order_uid"]) == uid]


def _cancel_state(h: NbHarness, cancel_uid: int) -> str:
    row = h.svc._app.repo.get_cancel_request(cancel_uid)
    assert row is not None
    return row.state


def _alerts(h: NbHarness, code: str) -> list[dict[str, Any]]:
    return [dict(a.data or {}) for a in h.svc._app.alerts.recent(1000) if a.code == code]


def _alert_levels(h: NbHarness, code: str) -> list[str]:
    return [a.level for a in h.svc._app.alerts.recent(1000) if a.code == code]


def _audits(h: NbHarness) -> list[dict[str, Any]]:
    rows = h.svc._app.repo.list_audit_logs(1000)
    return [json.loads(r["detail_json"]) for r in reversed(rows) if r["action"] == "DISCONNECT_CANCEL"]


def _counts(data: dict[str, Any]) -> dict[str, Any]:
    return {k: data[k] for k in ("existing", "sent", "deferred", "skipped")}


def _last(h: NbHarness) -> DisconnectDecision:
    assert h.hub.policy.history
    return h.hub.policy.history[-1]


def _outcomes(d: DisconnectDecision) -> dict[int, str]:
    assert d.report is not None
    return {i.order_uid: i.outcome for i in d.report.items}


async def _offline(h: NbHarness, cli: NbTestClient, sid: str = SID) -> float:
    """Close the client (peer EOF → terminal_kind normal) and return the grace deadline the hub armed."""
    cli.close()
    await h.wait_until(lambda: sid not in h.hub.active and h.hub.policy.deadline(sid) is not None)
    deadline = h.hub.policy.deadline(sid)
    assert deadline is not None
    return deadline


def _expire(h: NbHarness, deadline: float) -> None:
    """Position the FakeClock exactly at ``deadline`` and run one hub tick."""
    h.clock.set_mono(deadline)
    h.tick()


async def _bye(cli: NbTestClient) -> dict[str, Any]:
    await cli.wait_closed()
    byes = cli.received("bye")
    assert len(byes) == 1 and cli.frames[-1].t == "bye", [f.t for f in cli.frames]
    p: dict[str, Any] = byes[0].p
    return p


async def _cancel_acks(cli: NbTestClient, cancel_uids: set[int]) -> dict[int, dict[str, Any]]:
    """Wait until the client received the cancel ``ack`` event of every ``cancel_uid`` (live or replayed)."""
    seen: dict[int, dict[str, Any]] = {}

    def done() -> bool:
        for f in cli.received("ack"):
            p = f.p or {}
            if p.get("kind") == "CANCEL" and p.get("cancel_uid") in cancel_uids:
                seen[int(p["cancel_uid"])] = p
        return set(seen) == cancel_uids

    await asyncio.wait_for(_poll(done), 3.0)
    return seen


async def _poll(pred: Callable[[], bool]) -> None:
    while not pred():
        await asyncio.sleep(0.01)


# ============================================================================================ §18.1


async def test_nb_dsc_01_reconnect_within_grace_cancels_nothing(tmp_path: Path) -> None:
    """T-NB-DSC-01: the session dies by ``hb_timeout`` (terminal kind ``normal``), the strategy authenticates again
    2 s later (grace 3000 ms) → timer cancelled at the activation entry, no decision, no cancel request, no alert,
    even long after the original deadline."""
    async with NbHarness(tmp_path, strategies={SID: {"cancel_on_disconnect": True, "disconnect_grace_ms": 3000}}) as h:
        await h.connect(SID)
        uids = [await _accepted(h, SID, f"o{i}") for i in range(2)]
        s = h.hub.active[SID]
        h.clock.set_mono(s.last_rx_mono + h.hub.hb_timeout_s)
        h.tick()
        assert s.close_reason == "hb_timeout" and SID not in h.hub.active
        await h.wait_until(lambda: h.hub.policy.deadline(SID) is not None)
        t_close = h.clock.mono()
        assert s.terminal_kind == "normal" and h.hub.policy.state(SID) == "grace"
        assert h.hub.policy.deadline(SID) == pytest.approx(t_close + 3.0)

        h.advance_steps(2000)
        assert list(h.hub.policy.decisions) == []
        cli2 = await h.connect(SID, client_instance_id="inst-00000002")
        assert cli2.hello_ack is not None and h.hub.policy.deadline(SID) is None
        assert h.hub.policy.state(SID) == "active"

        h.advance_steps(5000)  # well past the original deadline; 5 s < hb_timeout, the new session stays ACTIVE
        assert list(h.hub.policy.decisions) == [] and list(h.hub.policy.history) == []
        assert _cancel_rows(h) == [] and _cancel_keys(_agent(h)) == []
        assert all(_order(h, u).cancel_state is CancelState.NONE for u in uids)
        assert _alerts(h, "STRATEGY_DISCONNECT_CANCEL") == [] and _alerts(h, "STRATEGY_OFFLINE") == []
        assert _audits(h) == []
        assert [t.kind for t in h.hub.policy.armed] == ["disconnect"]


def _risk(cancels_per_sec: float) -> dict[str, Any]:
    """Harness risk section with a slow STOCK cancel bucket (burst = 2 x rate)."""
    big = {"orders_per_sec": 5000, "burst": 5000, "max_open_orders": 5000}
    return {
        "risk": {
            "global": {"orders_per_sec": 5000, "burst": 5000},
            "accounts": {STOCK: {**big, "cancels_per_sec": cancels_per_sec}, CREDIT: dict(big)},
        }
    }


async def test_nb_dsc_02_expiry_cancels_with_disconnect_source_despite_rate_limit(tmp_path: Path) -> None:
    """T-NB-DSC-02: no session within the grace → every in-scope open order gets a ``DISCONNECT`` cancel that is
    enqueued on the Agent link although the account's cancel bucket is empty at the decision (DISCONNECT is exempt
    from the cancel rate limit only); the bucket stays empty for other callers."""
    strategies = {SID: DSC, "beta1": {}}
    async with NbHarness(tmp_path, strategies=strategies, extra=_risk(1.0)) as h:
        cli = await h.connect(SID)
        mine = [await _accepted(h, SID, f"a{i}") for i in range(3)]
        theirs = [await _accepted(h, "beta1", f"b{i}") for i in range(3)]
        deadline = await _offline(h, cli)

        h.clock.set_mono(deadline - 0.001)
        beta = _sctx("beta1")
        await h.svc.cancel_order(beta, STOCK, order_uid=theirs[0])
        await h.svc.cancel_order(beta, STOCK, order_uid=theirs[1])
        with pytest.raises(GatewayError) as ei:
            await h.svc.cancel_order(beta, STOCK, order_uid=theirs[2])
        assert ei.value.code == E_RISK_CANCEL_RATE

        _expire(h, deadline)
        d = _last(h)
        assert (d.strategy_id, d.kind, d.trigger, d.now) == (SID, "disconnect", "tick", deadline)
        assert _outcomes(d) == dict.fromkeys(mine, "sent")
        rows = {int(r["order_uid"]): r for r in _cancel_rows(h) if r["source"] == "DISCONNECT"}
        assert set(rows) == set(mine) and {r["state"] for r in rows.values()} == {"SENT"}
        keys = {str(r["cancel_uid"]) for r in rows.values()}
        await h.wait_until(lambda: keys <= set(_cancel_keys(_agent(h))))
        await h.wait_until(lambda: all(_order(h, u).cancel_state is CancelState.ACCEPTED for u in mine))
        with pytest.raises(GatewayError) as ei2:
            await h.svc.cancel_order(beta, STOCK, order_uid=theirs[2])
        assert ei2.value.code == E_RISK_CANCEL_RATE
        assert _counts(_alerts(h, "STRATEGY_DISCONNECT_CANCEL")[0]) == {
            "existing": 0,
            "sent": 3,
            "deferred": 0,
            "skipped": {},
        }
        assert h.hub.policy.state(SID) == "decided" and h.hub.policy.deadline(SID) is None


async def test_nb_dsc_03_removed_account_orders_skipped_out_of_scope(tmp_path: Path) -> None:
    """T-NB-DSC-03: the strategy's configuration no longer lists CREDIT but it still owns an open order there →
    that order is not cancelled (no request, no RPC) and counts as ``skipped.out_of_scope``; the in-scope order is
    cancelled. The account authorization is never widened."""
    async with NbHarness(tmp_path, strategies={SID: {**DSC, "allowed_accounts": [STOCK]}}) as h:
        legacy = await _accepted(h, SID, "legacy-credit", CREDIT)
        cli = await h.connect(SID)
        assert cli.hello_ack is not None and cli.hello_ack["accounts"] == [STOCK]
        own = await _accepted(h, SID, "stock-1")
        deadline = await _offline(h, cli)
        _expire(h, deadline)

        d = _last(h)
        assert d.report is not None
        items = {i.order_uid: (i.outcome, i.code) for i in d.report.items}
        assert items == {own: ("sent", None), legacy: ("skipped", "out_of_scope")}
        assert _rows_for(h, legacy) == [] and _order(h, legacy).cancel_state is CancelState.NONE
        assert [r["source"] for r in _rows_for(h, own)] == ["DISCONNECT"]
        await h.wait_until(lambda: len(_cancel_keys(_agent(h))) == 1)
        assert _cancel_keys(_agent(h)) == [str(_rows_for(h, own)[0]["cancel_uid"])]
        expected = {"existing": 0, "sent": 1, "deferred": 0, "skipped": {"out_of_scope": 1}}
        assert _counts(_alerts(h, "STRATEGY_DISCONNECT_CANCEL")[0]) == expected
        assert _counts(_audits(h)[0]) == expected


async def test_nb_dsc_04_account_not_ready_is_deferred(tmp_path: Path) -> None:
    """T-NB-DSC-04: at the expiry STOCK is ``RECONCILING`` → its order gets a ``DEFERRED`` DISCONNECT request
    (counted in ``deferred``, nothing sent) while the READY CREDIT order is sent; once STOCK is READY again the
    deferred request is sent exactly once with the same ``cancel_uid``."""
    async with NbHarness(tmp_path, strategies={SID: DSC}) as h:
        cli = await h.connect(SID)
        stock = await _accepted(h, SID, "stock-1")
        credit = await _accepted(h, SID, "credit-1", CREDIT)
        deadline = await _offline(h, cli)
        agents = h.svc._app.agents
        agents.set_account_state(STOCK, AccountReadiness.RECONCILING, "test")
        _expire(h, deadline)

        d = _last(h)
        assert _outcomes(d) == {stock: "deferred", credit: "sent"}
        assert d.report is not None and (d.report.sent, d.report.deferred) == (1, 1)
        (srow,) = _rows_for(h, stock)
        assert (srow["source"], srow["state"]) == ("DISCONNECT", "DEFERRED")
        assert _order(h, stock).cancel_state is CancelState.DEFERRED
        await h.wait_until(lambda: len(_cancel_keys(_agent(h))) == 1)
        assert str(srow["cancel_uid"]) not in _cancel_keys(_agent(h))

        agents.set_account_state(STOCK, AccountReadiness.READY, "test")
        await h.wait_until(lambda: _cancel_state(h, int(srow["cancel_uid"])) == "ACCEPTED")
        await h.settle()
        assert _cancel_keys(_agent(h)).count(str(srow["cancel_uid"])) == 1
        assert [r["cancel_uid"] for r in _rows_for(h, stock)] == [srow["cancel_uid"]]


async def test_nb_dsc_05_replaced_superseded_server_stop_start_no_timer(tmp_path: Path) -> None:
    """T-NB-DSC-05: sessions closed because they were replaced (``duplicate_session: replace``), superseded (same
    ``client_instance_id``) or by the server stop never start the grace timer; a normal close of the surviving
    session does (positive control) and the server stop then disarms it without a decision."""
    strategies = {"rep": {**DSC, "duplicate_session": "replace"}, "sup": DSC, "stp": DSC}
    async with NbHarness(tmp_path, strategies=strategies) as h:
        pol = h.hub.policy
        r1 = await h.connect("rep", client_instance_id="inst-rep00001")
        old_r = h.hub.active["rep"]
        r2 = await h.connect("rep", client_instance_id="inst-rep00002")
        assert (await _bye(r1))["reason"] == "replaced"
        s1 = await h.connect("sup", client_instance_id="inst-sup00001")
        old_s = h.hub.active["sup"]
        s2 = await h.connect("sup", client_instance_id="inst-sup00001")
        assert (await _bye(s1))["reason"] == "superseded"
        await h.wait_until(lambda: h.hub.session_for(old_r.peer) is None and h.hub.session_for(old_s.peer) is None)
        assert (old_r.terminal_kind, old_s.terminal_kind) == ("replaced", "superseded")
        assert list(pol.armed) == [] and pol.deadline("rep") is None and pol.deadline("sup") is None
        assert (pol.state("rep"), pol.state("sup")) == ("active", "active")
        for kind in ("replaced", "superseded", "server_stop", "timeout", "auth_fail"):
            stub = NbSession.__new__(NbSession)
            stub.strategy_id, stub.terminal_kind = "stp", kind
            pol.on_session_closed(stub, h.clock.mono())
        assert list(pol.armed) == [] and _alerts(h, "STRATEGY_OFFLINE") == []

        await _offline(h, r2, "rep")
        assert [(t.strategy_id, t.kind) for t in pol.armed] == [("rep", "disconnect")]
        stp = await h.connect("stp")
        await _accepted(h, "stp", "stp-1")
        await h.handle.stop(0.5)
        assert (await _bye(stp)) == {"code": E_SESSION_CLOSED, "reason": "server_stop"}
        await h.wait_until(lambda: h.hub.sessions() == [])
        assert pol.stopping and pol.deadline("rep") is None and pol.state("rep") == "idle"
        assert [(t.strategy_id, t.kind) for t in pol.armed] == [("rep", "disconnect")]
        h.clock.advance(60.0)
        h.tick()
        assert list(pol.decisions) == [] and _cancel_rows(h) == [] and _audits(h) == []
        assert _alerts(h, "STRATEGY_OFFLINE") == [] and _alerts(h, "STRATEGY_DISCONNECT_CANCEL") == []
        assert (await _bye(s2))["reason"] == "server_stop"


async def test_nb_dsc_06_default_off_only_strategy_offline(tmp_path: Path) -> None:
    """T-NB-DSC-06: ``cancel_on_disconnect`` off (default) → the last close (``normal`` or ``revoked``) raises one
    ``STRATEGY_OFFLINE`` per offline period and nothing else (no timer, decision, cancel request, audit); with
    ``cancel_on_disconnect`` on the close starts the grace instead of ``STRATEGY_OFFLINE``."""
    async with NbHarness(tmp_path, strategies={SID: {}, "beta1": DSC}) as h:
        pol = h.hub.policy
        cli = await h.connect(SID)
        uids = [await _accepted(h, SID, f"o{i}") for i in range(2)]
        cli.close()
        await h.wait_until(lambda: len(_alerts(h, "STRATEGY_OFFLINE")) == 1)
        assert _alerts(h, "STRATEGY_OFFLINE") == [{"strategy_id": SID, "terminal_kind": "normal"}]
        assert _alert_levels(h, "STRATEGY_OFFLINE") == ["WARNING"]
        assert pol.state(SID) == "offline" and pol.deadline(SID) is None and list(pol.armed) == []
        h.advance_steps(10_000, 500)
        assert list(pol.decisions) == [] and _cancel_rows(h) == [] and _audits(h) == []
        assert _alerts(h, "STRATEGY_DISCONNECT_CANCEL") == []
        assert all(_order(h, u).cancel_state is CancelState.NONE for u in uids)

        cli2 = await h.connect(SID, client_instance_id="inst-00000002")
        assert pol.state(SID) == "active"
        assert h.handle.close_sessions(strategy_id=SID) == 1
        assert (await _bye(cli2))["reason"] == "revoked"
        await h.wait_until(lambda: len(_alerts(h, "STRATEGY_OFFLINE")) == 2)
        assert _alerts(h, "STRATEGY_OFFLINE")[-1] == {"strategy_id": SID, "terminal_kind": "revoked"}

        b = await h.connect("beta1")
        await _offline(h, b, "beta1")
        assert len(_alerts(h, "STRATEGY_OFFLINE")) == 2 and pol.state("beta1") == "grace"
        assert list(pol.decisions) == [] and _cancel_rows(h) == []


async def test_nb_dsc_07_report_counts_match_requests_and_enqueue_results(tmp_path: Path) -> None:
    """T-NB-DSC-07: one decision over existing / sent / deferred (no contract number, and SENT whose enqueue failed
    on the in-flight cap) / out-of-scope orders → the per-order items, the alert ``data``, the audit detail and the
    actual persisted DISCONNECT requests plus the cancel RPCs that reached the Agent all agree; (b) a failing facade
    call still ends the grace (decided) and raises ``STRATEGY_DISCONNECT_CANCEL`` at ERROR with the error code."""
    async with NbHarness(tmp_path, strategies={SID: {**DSC, "allowed_accounts": [STOCK]}, "beta1": DSC}) as h:
        agent = _agent(h)
        held: list[int] = []
        agent.handlers["cancel_order"] = _hold(held)
        cli = await h.connect(SID)
        e1 = await _accepted(h, SID, "e1")
        first = await h.svc.cancel_order(_sctx(SID), STOCK, order_uid=e1)
        assert first.cancel_state is CancelState.SENT
        a1 = await _accepted(h, SID, "a1")
        a2 = await _accepted(h, SID, "a2")
        n1 = await _submitted(h, SID, "n1")
        a3 = await _accepted(h, SID, "a3")
        x1 = await _accepted(h, SID, "x1", CREDIT)
        deadline = await _offline(h, cli)
        link = h.svc._app.agents.current_link("htsc-01")
        assert link is not None
        link.rpc.max_inflight = link.rpc.inflight_count + 2
        _expire(h, deadline)

        d = _last(h)
        assert d.report is not None
        assert _outcomes(d) == {e1: "existing", a1: "sent", a2: "sent", n1: "deferred", a3: "deferred", x1: "skipped"}
        expected = {"existing": 1, "sent": 2, "deferred": 2, "skipped": {"out_of_scope": 1}}
        assert d.report.data() == expected
        (alert,) = _alerts(h, "STRATEGY_DISCONNECT_CANCEL")
        assert alert == {"strategy_id": SID, "grace": "disconnect", **expected}
        assert _alert_levels(h, "STRATEGY_DISCONNECT_CANCEL") == ["WARNING"]
        assert _audits(h) == [{"strategy_id": SID, **expected}]

        disc = [r for r in _cancel_rows(h) if r["source"] == "DISCONNECT"]
        by_uid = {int(r["order_uid"]): r for r in disc}
        assert set(by_uid) == {a1, a2, n1, a3}
        assert {u: by_uid[u]["state"] for u in by_uid} == {a1: "SENT", a2: "SENT", n1: "DEFERRED", a3: "DEFERRED"}
        assert [r["cancel_uid"] for r in _rows_for(h, e1)] == [first.cancel_uid] and _rows_for(h, x1) == []
        for item in d.report.items:
            if item.outcome in ("sent", "deferred"):
                assert item.cancel_uid == by_uid[item.order_uid]["cancel_uid"]
        sent_keys = {str(by_uid[u]["cancel_uid"]) for u in (a1, a2)}
        await h.wait_until(lambda: len(held) == 3)
        assert set(_cancel_keys(agent)) == {str(first.cancel_uid), *sent_keys}
        assert len(sent_keys) == d.report.sent
        assert sum(1 for r in disc if r["state"] == "DEFERRED") == d.report.deferred
        assert sum(1 for r in disc if str(r["cancel_uid"]) in _cancel_keys(agent)) == d.report.sent
        assert not [p for p in link.rpc._pending.values() if p.method == "cancel_order" and p.req_id not in held]

        # (b) the facade call itself fails: the decision stays final and is reported at ERROR without counts
        def broken(sid: str, accounts: Any) -> Any:
            raise GatewayError(E_SAFE_MODE, "database in safe mode")

        h.svc.cancel_orders_on_disconnect = broken  # type: ignore[method-assign,assignment]
        b = await h.connect("beta1")
        _expire(h, await _offline(h, b, "beta1"))
        d2 = _last(h)
        assert (d2.strategy_id, d2.report, d2.error) == ("beta1", None, E_SAFE_MODE)
        assert h.hub.policy.state("beta1") == "decided" and list(h.hub.policy.decisions) == [SID, "beta1"]
        assert _alerts(h, "STRATEGY_DISCONNECT_CANCEL")[-1] == {
            "strategy_id": "beta1",
            "grace": "disconnect",
            "error": E_SAFE_MODE,
        }
        assert _alert_levels(h, "STRATEGY_DISCONNECT_CANCEL") == ["WARNING", "ERROR"] and len(_audits(h)) == 1


# ============================================================================================ §18.2


async def _seed_previous_run(
    tmp_path: Path, strategies: dict[str, Any], extra_owners: tuple[str, ...] = ()
) -> tuple[list[int], int]:
    """First process lifetime: SID owns two accepted STOCK orders, beta1 and each of ``extra_owners`` one; the
    gateway then stops (server stop: no timer). Returns (SID's order uids, beta1's order uid)."""
    async with NbHarness(tmp_path, strategies=strategies) as h1:
        cli = await h1.connect(SID)
        mine = [await _accepted(h1, SID, f"o{i}") for i in range(2)]
        theirs = await _accepted(h1, "beta1", "b0")
        for owner in extra_owners:
            await _accepted(h1, owner, f"{owner}-0")
        await h1.handle.stop(0.5)
        assert list(h1.hub.policy.armed) == [] and cli.received("bye")[-1].p["reason"] == "server_stop"
    return mine, theirs


async def test_nb_dsc_08_startup_grace_expiry_after_restart_cancels(tmp_path: Path) -> None:
    """T-NB-DSC-08: after a restart the strategy (``cancel_on_disconnect``, open in-scope orders) does not come back
    within ``startup_disconnect_grace_s`` → its open orders are cancelled with source ``DISCONNECT`` at the first
    tick at/after ``admission_open + 30 s``; strategies without the flag or without open orders get no timer. A later
    reconnect does not withdraw the committed cancels."""
    strategies = {SID: DSC, "beta1": {}, "gamma1": DSC}
    mine, theirs = await _seed_previous_run(tmp_path, strategies)
    async with NbHarness(tmp_path, strategies=strategies) as h:
        pol = h.hub.policy
        opened = h.hub.admission_open_mono
        assert opened is not None
        assert [(t.strategy_id, t.kind, t.armed_mono) for t in pol.armed] == [(SID, "startup", opened)]
        deadline = pol.deadline(SID)
        assert deadline == opened + 30.0 and pol.state(SID) == "startup_grace"
        assert pol.state("beta1") == "idle" and pol.state("gamma1") == "idle"

        h.advance_steps(29_900)
        assert list(pol.decisions) == [] and _cancel_rows(h) == []
        h.clock.set_mono(deadline + 0.05)
        h.tick()
        d = _last(h)
        assert (d.kind, d.trigger, d.deadline) == ("startup", "tick", deadline)
        assert _outcomes(d) == dict.fromkeys(mine, "sent")
        assert {int(r["order_uid"]): r["source"] for r in _cancel_rows(h)} == dict.fromkeys(mine, "DISCONNECT")
        await h.wait_until(lambda: len(_cancel_keys(_agent(h))) == 2)
        assert _order(h, theirs).cancel_state is CancelState.NONE
        (alert,) = _alerts(h, "STRATEGY_DISCONNECT_CANCEL")
        assert alert == {"strategy_id": SID, "grace": "startup", "existing": 0, "sent": 2, "deferred": 0, "skipped": {}}

        cli = await h.connect(SID)
        assert cli.hello_ack is not None and pol.state(SID) == "active" and list(pol.decisions) == [SID]
        await h.wait_until(lambda: all(_order(h, u).cancel_state is CancelState.ACCEPTED for u in mine))
        assert len(_cancel_rows(h)) == 2


async def test_nb_dsc_09_first_auth_cancels_startup_timer_from_admission_open(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-DSC-09: the startup grace starts at the admission-open instant (7 s after the service started here),
    not at process start; the first authentication before the deadline cancels it (no decision ever, and a later
    normal close arms the ordinary disconnect grace), while a first authentication completing after the deadline
    but before the next tick decides first at the activation entry."""
    strategies = {SID: DSC, "beta1": {}, "zeta1": DSC}
    mine, _theirs = await _seed_previous_run(tmp_path, strategies, ("zeta1",))
    real_start = NorthboundHandle._start
    started: list[float] = []

    async def delayed_start(self: NorthboundHandle) -> None:
        clock = self.clock
        assert isinstance(clock, FakeClock)
        started.append(clock.mono())
        clock.advance(7.0)  # e.g. slow listener start-up between service start and admission open
        await real_start(self)

    monkeypatch.setattr(NorthboundHandle, "_start", delayed_start)
    async with NbHarness(tmp_path, strategies=strategies) as h:
        pol = h.hub.policy
        opened = h.hub.admission_open_mono
        assert opened == started[0] + 7.0
        deadline = pol.deadline(SID)
        assert deadline == opened + 30.0 and pol.deadline("zeta1") == deadline
        assert [(t.strategy_id, t.kind, t.armed_mono) for t in pol.armed] == [
            (SID, "startup", opened),
            ("zeta1", "startup", opened),
        ]

        h.clock.set_mono(deadline - 0.05)
        h.tick()
        cli = await h.connect(SID)
        assert cli.hello_ack is not None and pol.deadline(SID) is None and pol.state(SID) == "active"
        h.clock.set_mono(deadline + 0.02)
        z = await h.connect("zeta1")
        assert z.hello_ack is not None and list(pol.decisions) == ["zeta1"] and pol.state("zeta1") == "active"
        d = _last(h)
        assert (d.kind, d.trigger, d.now, d.deadline) == ("startup", "activation", deadline + 0.02, deadline)
        assert d.report is not None and d.report.sent == 1
        h.clock.set_mono(deadline + 0.08)
        h.tick()
        h.advance_steps(1000)
        assert list(pol.decisions) == ["zeta1"] and all(not _rows_for(h, u) for u in mine)

        d2 = await _offline(h, cli)
        assert d2 == pytest.approx(h.clock.mono() + GRACE_MS / 1000.0)
        assert [t.kind for t in pol.armed] == ["startup", "startup", "disconnect"]
        _expire(h, d2)
        assert _last(h).kind == "disconnect" and _outcomes(_last(h)) == dict.fromkeys(mine, "sent")
        assert {c.maxlen for c in (pol.armed, pol.decisions, pol.history)} == {INTROSPECTION_MAX}


# ============================================================================================ §18.3


def _head(h: NbHarness, acc: str = STOCK) -> int:
    return h.svc.event_cursor(acc).head


def _disc_uids(d: DisconnectDecision) -> set[int]:
    assert d.report is not None
    return {i.cancel_uid for i in d.report.items if i.outcome in ("sent", "deferred")}


async def test_nb_dsc_10_auth_completing_after_expiry_sees_cancel_ack(tmp_path: Path) -> None:
    """T-NB-DSC-10: the new session's ``hello`` is already on the wire but is only processed after the expiry tick
    → the cancel decision runs (no session ACTIVE), the late session is then activated (decided → active) and sees
    the cancel ``ack`` events through replay from its ``last_seq_map``; the committed cancels are not withdrawn."""
    async with NbHarness(tmp_path, strategies={SID: DSC}) as h:
        cli = await h.connect(SID)
        uids = [await _accepted(h, SID, f"o{i}") for i in range(2)]
        head = _head(h)
        deadline = await _offline(h, cli)
        late = h.client()
        h.clock.set_mono(deadline - 0.5)
        await late.connect()
        h.clock.set_mono(deadline)
        late.send_hello(
            SID,
            h.secret(SID),
            client_instance_id="inst-late0001",
            last_seq_map={STOCK: head},
            seq_epoch=h.svc.seq_epoch,
        )
        h.tick()  # same synchronous segment: the hello has not been processed yet
        d = _last(h)
        assert (d.trigger, d.now) == ("tick", deadline) and _outcomes(d) == dict.fromkeys(uids, "sent")
        assert h.session_for(late) is not None and SID not in h.hub.active

        reply = await late.recv_handshake_reply()
        assert reply.t == "hello_ack"
        late.verify_hello_ack(reply)
        s = h.hub.active[SID]
        assert s.activated_mono == deadline and h.hub.policy.state(SID) == "active"
        acks = await _cancel_acks(late, _disc_uids(d))
        assert all(p["accepted"] is True for p in acks.values())
        assert all(f.seq is not None and f.seq > head for f in late.received("ack"))
        assert list(h.hub.policy.decisions) == [SID] and len(_cancel_rows(h)) == 2


async def test_nb_dsc_11_auth_before_expiry_cancels_nothing(tmp_path: Path) -> None:
    """T-NB-DSC-11: authentication completes 1 ms before the deadline → the activation entry cancels the timer; the
    tick at the deadline and every later tick find an authenticated session and decide nothing. A closed-session
    callback arriving while the strategy is ACTIVE starts no timer either (re-check)."""
    async with NbHarness(tmp_path, strategies={SID: DSC}) as h:
        pol = h.hub.policy
        cli = await h.connect(SID)
        uid = await _accepted(h, SID, "o0")
        old = h.hub.active[SID]
        deadline = await _offline(h, cli)
        h.clock.set_mono(deadline - 0.001)
        cli2 = await h.connect(SID, client_instance_id="inst-00000002")
        assert cli2.hello_ack is not None and h.hub.active[SID].activated_mono == deadline - 0.001
        assert pol.deadline(SID) is None and pol.state(SID) == "active"
        _expire(h, deadline)
        h.advance_steps(3000)
        pol.on_session_closed(old, h.clock.mono())  # late duplicate callback for the old session: still ACTIVE
        h.advance_steps(3000)
        assert list(pol.decisions) == [] and pol.deadline(SID) is None and len(pol.armed) == 1
        assert _cancel_rows(h) == [] and _order(h, uid).cancel_state is CancelState.NONE
        assert _alerts(h, "STRATEGY_DISCONNECT_CANCEL") == [] and _audits(h) == []


async def test_nb_dsc_12_unstarted_place_order_of_closed_session_never_runs(tmp_path: Path) -> None:
    """T-NB-DSC-12: a ``place_order`` accepted by the dispatcher (task created, not started) on a session that is
    closed in the same synchronous segment (``hb_timeout``) is cancelled with the session: it never runs, neither
    before nor after the grace decision, and the decision's frozen set does not contain it."""
    async with NbHarness(tmp_path, strategies={SID: DSC}) as h:
        agent = _agent(h)
        cli = await h.connect(SID)
        uid = await _accepted(h, SID, "o0")
        s = h.hub.active[SID]
        places = _place_count(agent)
        params = {
            "account_id": STOCK,
            "client_order_id": "late-place",
            "biz": "BUY",
            "symbol": "600000.SH",
            "qty": 100,
            "price_e4": 100_000,
        }
        h.hub.on_frame(s.peer, cli.encode("rpc_req", id=77, m="place_order", p=params))
        task = s.rpc_tasks.get(77)
        assert task is not None and not task.done()
        h.clock.set_mono(s.last_rx_mono + h.hub.hb_timeout_s)
        h.tick()
        assert s.state is NbState.CLOSED and s.close_reason == "hb_timeout"
        await asyncio.sleep(0)
        assert task.cancelled()
        await h.wait_until(lambda: h.hub.policy.deadline(SID) is not None)
        deadline = h.hub.policy.deadline(SID)
        assert deadline is not None
        _expire(h, deadline)
        assert _outcomes(_last(h)) == {uid: "sent"}
        await h.settle(0.05)
        h.advance_steps(1000)
        app = h.svc._app
        assert app.repo.find_uid_by_cid(SID, "late-place") is None and (SID, "late-place") not in app.oms.cid_index
        assert _place_count(agent) == places and [f for f in cli.received("rpc_resp") if f.id == 77] == []
        assert h.svc.open_order_counts_by_strategy() == {SID: 1}  # only o0 (cancel accepted, not yet final)


async def test_nb_dsc_13_preauth_and_pending_connections_are_not_reconnects(tmp_path: Path) -> None:
    """T-NB-DSC-13: (a) a connection still in ``PREAUTH`` at the deadline and (b) a ``PREAUTH_PENDING`` candidate
    whose duplicate-session probe is held past the deadline do not count as reconnected: the tick decides; each
    then activates normally (decided → active) without withdrawing or repeating the decision."""
    async with NbHarness(tmp_path, strategies={SID: DSC, "beta1": DSC}) as h:
        pol = h.hub.policy
        cli = await h.connect(SID)
        uid = await _accepted(h, SID, "a0")
        deadline = await _offline(h, cli)
        pre = h.client()
        await pre.connect()
        ps = await h.wait_state(pre, NbState.PREAUTH)
        _expire(h, deadline)
        assert list(pol.decisions) == [SID] and _outcomes(_last(h)) == {uid: "sent"} and ps.state is NbState.PREAUTH
        await pre.handshake(SID, h.secret(SID))
        assert h.hub.active[SID] is ps and pol.state(SID) == "active"

        gate: asyncio.Future[bool] = asyncio.get_running_loop().create_future()

        async def held_probe(old: NbSession) -> bool:
            return await gate

        h.hub.probe_liveness = held_probe  # type: ignore[method-assign]
        b1 = await h.connect("beta1", client_instance_id="inst-beta0001")
        buid = await _accepted(h, "beta1", "b0")
        b2 = h.client()
        await b2.connect()
        b2.send_hello("beta1", h.secret("beta1"), client_instance_id="inst-beta0002")
        cand = await h.wait_state(b2, NbState.PREAUTH_PENDING)
        bdeadline = await _offline(h, b1, "beta1")
        _expire(h, bdeadline)
        assert cand.state is NbState.PREAUTH_PENDING
        assert list(pol.decisions) == [SID, "beta1"] and _outcomes(_last(h)) == {buid: "sent"}
        gate.set_result(False)
        assert (await b2.recv_handshake_reply()).t == "hello_ack"
        assert h.hub.active["beta1"] is cand and pol.state("beta1") == "active"
        assert list(pol.decisions) == [SID, "beta1"] and len(_cancel_rows(h)) == 2


async def test_nb_dsc_14_disconnect_during_shutdown_starts_nothing(tmp_path: Path) -> None:
    """T-NB-DSC-14: after ``begin_shutdown()`` clients disconnecting first (``cancel_on_disconnect`` on and off)
    start no timer, cancel nothing and raise no ``STRATEGY_OFFLINE``; an already running disconnect grace and a
    startup grace (restart with open orders, strategy not back yet) are disarmed and their deadlines pass without a
    decision."""
    strategies = {SID: DSC, "beta1": {}, "gamma1": DSC, "eps1": DSC}
    await _seed_previous_run(tmp_path, strategies)
    async with NbHarness(tmp_path, strategies=strategies) as h:
        pol = h.hub.policy
        sdeadline = pol.deadline(SID)
        assert sdeadline is not None and pol.state(SID) == "startup_grace"
        g = await h.connect("gamma1")
        await _accepted(h, "gamma1", "g0")
        gdeadline = await _offline(h, g, "gamma1")
        e = await h.connect("eps1")
        await _accepted(h, "eps1", "e0")
        b = await h.connect("beta1")
        h.handle.begin_shutdown()
        assert pol.stopping and pol.deadline(SID) is None and pol.deadline("gamma1") is None
        assert (pol.state(SID), pol.state("gamma1")) == ("idle", "idle")
        e.close()
        b.close()
        await h.wait_until(lambda: h.hub.sessions() == [])
        h.clock.set_mono(max(sdeadline, gdeadline) + 10.0)
        h.tick()
        assert [(t.strategy_id, t.kind) for t in pol.armed] == [(SID, "startup"), ("gamma1", "disconnect")]
        assert list(pol.decisions) == [] and (pol.state("eps1"), pol.state("beta1")) == ("active", "active")
        assert _cancel_rows(h) == [] and _audits(h) == []
        assert _alerts(h, "STRATEGY_OFFLINE") == [] and _alerts(h, "STRATEGY_DISCONNECT_CANCEL") == []


async def test_nb_dsc_15_activation_between_deadline_and_next_tick_decides_first(tmp_path: Path) -> None:
    """T-NB-DSC-15: deadline t, last tick at t-20 ms, next tick at t+80 ms, authentication completes at t+20 ms →
    the activation entry (commit point ``now`` = t+20 ms) runs the cancel decision before the new session is
    activated; the session then sees the cancel acks by replay and the t+80 ms tick has nothing left to decide."""
    async with NbHarness(tmp_path, strategies={SID: DSC}) as h:
        pol = h.hub.policy
        cli = await h.connect(SID)
        uids = [await _accepted(h, SID, f"o{i}") for i in range(2)]
        head = _head(h)
        deadline = await _offline(h, cli)
        nxt = h.client()
        await nxt.connect()
        seen: list[tuple[bool, NbState | None, float]] = []
        real = h.svc.cancel_orders_on_disconnect

        def spy(sid: str, accounts: Any) -> Any:
            cand = h.session_for(nxt)
            seen.append((sid in h.hub.active, None if cand is None else cand.state, h.clock.mono()))
            return real(sid, accounts)

        h.svc.cancel_orders_on_disconnect = spy  # type: ignore[method-assign,assignment]
        h.clock.set_mono(deadline - 0.02)
        h.tick()
        assert list(pol.decisions) == [] and pol.deadline(SID) == deadline
        h.clock.set_mono(deadline + 0.02)
        await nxt.handshake(
            SID,
            h.secret(SID),
            client_instance_id="inst-00000002",
            last_seq_map={STOCK: head},
            seq_epoch=h.svc.seq_epoch,
        )
        assert seen == [(False, NbState.PREAUTH_CONSUMED, deadline + 0.02)]
        d = _last(h)
        assert (d.trigger, d.now, d.deadline) == ("activation", deadline + 0.02, deadline)
        assert _outcomes(d) == dict.fromkeys(uids, "sent")
        assert h.hub.active[SID].activated_mono == deadline + 0.02 and pol.state(SID) == "active"
        h.clock.set_mono(deadline + 0.08)
        h.tick()
        assert list(pol.decisions) == [SID] and len(seen) == 1
        await _cancel_acks(nxt, _disc_uids(d))


async def test_nb_dsc_16_auth_exactly_at_deadline_decides_first(tmp_path: Path) -> None:
    """T-NB-DSC-16: ``now == deadline`` counts as expired at both decision points: (a) authentication completing
    exactly at the deadline decides first (activation entry), then activates; (b) a tick exactly at the deadline
    decides."""
    async with NbHarness(tmp_path, strategies={SID: DSC, "beta1": DSC}) as h:
        pol = h.hub.policy
        cli = await h.connect(SID)
        uid = await _accepted(h, SID, "o0")
        deadline = await _offline(h, cli)
        nxt = h.client()
        await nxt.connect()
        order: list[str] = []
        real = h.svc.cancel_orders_on_disconnect

        def spy(sid: str, accounts: Any) -> Any:
            order.append(f"decide:{sid}:{sid in h.hub.active}")
            return real(sid, accounts)

        h.svc.cancel_orders_on_disconnect = spy  # type: ignore[method-assign,assignment]
        h.clock.set_mono(deadline)
        await nxt.handshake(SID, h.secret(SID), client_instance_id="inst-00000002")
        order.append(f"active:{SID in h.hub.active}")
        d = _last(h)
        assert order == [f"decide:{SID}:False", "active:True"]
        assert (d.trigger, d.now) == ("activation", deadline) and _outcomes(d) == {uid: "sent"}
        assert h.hub.active[SID].activated_mono == deadline

        b = await h.connect("beta1")
        buid = await _accepted(h, "beta1", "b0")
        bdeadline = await _offline(h, b, "beta1")
        h.clock.set_mono(bdeadline - 1e-6)
        h.tick()
        assert list(pol.decisions) == [SID]
        _expire(h, bdeadline)
        d2 = _last(h)
        assert (d2.strategy_id, d2.trigger, d2.now) == ("beta1", "tick", bdeadline)
        assert _outcomes(d2) == {buid: "sent"}


async def test_nb_dsc_17_inflight_cancel_within_resend_window_counts_existing(tmp_path: Path) -> None:
    """T-NB-DSC-17: the strategy's own ``cancel_order`` (NB RPC) is still in flight (Agent has not answered) and
    within ``cancel_resend_ms`` when the grace expires → that order counts as ``existing`` and gets no new request
    or RPC; the other open order is sent."""
    extra = {"orders": {"cancel_resend_ms": 5000}}
    async with NbHarness(tmp_path, strategies={SID: DSC}, extra=extra) as h:
        agent = _agent(h)
        held: list[int] = []
        agent.handlers["cancel_order"] = _hold(held)
        cli = await h.connect(SID)
        o1 = await _accepted(h, SID, "o1")
        o2 = await _accepted(h, SID, "o2")
        t_cancel = h.clock.mono()
        resp = await cli.rpc("cancel_order", {"account_id": STOCK, "order_uid": o1})
        assert resp.e is None and resp.p["cancel_state"] == "SENT"
        first = int(resp.p["cancel_uid"])
        await h.wait_until(lambda: len(held) == 1)
        deadline = await _offline(h, cli)
        assert deadline - t_cancel < 5.0
        _expire(h, deadline)

        d = _last(h)
        assert _outcomes(d) == {o1: "existing", o2: "sent"}
        assert d.report is not None and d.report.data()["existing"] == 1 and d.report.sent == 1
        assert [(int(r["cancel_uid"]), r["source"]) for r in _rows_for(h, o1)] == [(first, "STRATEGY")]
        assert [r["source"] for r in _rows_for(h, o2)] == ["DISCONNECT"]
        await h.wait_until(lambda: len(held) == 2)
        keys = _cancel_keys(agent)
        assert keys.count(str(first)) == 1 and len(keys) == 2


async def test_nb_dsc_18_agent_inflight_full_defers_then_periodic_retry_sends(tmp_path: Path) -> None:
    """T-NB-DSC-18: at the expiry the Agent link is at ``max_inflight`` → each new SENT request's enqueue fails in
    ``after_commit_io`` and is reverted: ``deferred`` (never ``sent``), request/order ``DEFERRED``, no pending
    entry; once in-flight drops the 1 s periodic retry sends every request exactly once."""
    async with NbHarness(tmp_path, strategies={SID: DSC}) as h:
        agent = _agent(h)
        app = h.svc._app
        cli = await h.connect(SID)
        uids = [await _accepted(h, SID, f"o{i}") for i in range(2)]
        deadline = await _offline(h, cli)
        link = app.agents.current_link("htsc-01")
        assert link is not None
        held: list[int] = []
        agent.handlers["sys.info"] = _hold(held)
        link.rpc.max_inflight = link.rpc.inflight_count + 1
        link.rpc.send_request("sys.info", {}, timeout_s=600.0)
        assert not link.rpc.has_capacity()
        _expire(h, deadline)

        d = _last(h)
        assert d.report is not None and _outcomes(d) == dict.fromkeys(uids, "deferred")
        assert (d.report.sent, d.report.deferred) == (0, 2)
        assert _counts(_alerts(h, "STRATEGY_DISCONNECT_CANCEL")[0])["sent"] == 0
        cuids = sorted(_disc_uids(d))
        assert [_cancel_state(h, c) for c in cuids] == ["DEFERRED", "DEFERRED"]
        assert all(_order(h, u).cancel_state is CancelState.DEFERRED for u in uids)
        assert all(app.repo.get_cancel_target(c) is None for c in cuids)
        assert not [p for p in link.rpc._pending.values() if p.method == "cancel_order"]
        h.clock.advance(1.0)
        app.reconciler.tick()  # still saturated: stays DEFERRED
        assert [_cancel_state(h, c) for c in cuids] == ["DEFERRED", "DEFERRED"] and _cancel_keys(agent) == []

        await h.wait_until(lambda: len(held) == 1)
        agent.send(t=MSG_RPC_RESP, id=held[0], p={"ok": True})
        await h.wait_until(link.rpc.has_capacity)
        for _ in range(6):
            h.clock.advance(1.0)
            app.reconciler.tick()
            await h.settle()
        assert [_cancel_state(h, c) for c in cuids] == ["ACCEPTED", "ACCEPTED"]
        assert sorted(_cancel_keys(agent)) == sorted(str(c) for c in cuids)


async def test_nb_dsc_19_link_lost_in_after_commit_io_defers_until_recovery(tmp_path: Path) -> None:
    """T-NB-DSC-19: at the expiry the Agent link's HI backlog sits just under ``hi_queue_max_bytes``: the first
    cancel frame overflows it, the link closes (``slow_consumer``) and ``send_request`` raises in
    ``after_commit_io`` → that request is reverted to ``DEFERRED``; the next order already sees no link. The report
    has no ``sent``; after the link recovers and the account is READY each cancel reaches the broker exactly once."""
    book: Book = {}
    async with NbHarness(tmp_path, strategies={SID: DSC}) as h:
        old_agent = _agent(h)
        app = h.svc._app
        cli = await h.connect(SID)
        uids = [await _accepted(h, SID, f"o{i}", book=book) for i in range(2)]
        deadline = await _offline(h, cli)
        link = app.agents.current_link("htsc-01")
        assert link is not None and link.rpc.has_capacity()
        sess: Any = link.session
        filler = encode_envelope(t=MSG_HB, ts_us=h.clock.now_us(), codec=CODEC_JSON, p={"pad": "x" * 4096})
        sched = sess._sched
        sched.hi_max = sched.hi_bytes + len(filler) + 64
        assert sess.send(filler, prio=Prio.HI) is True
        _expire(h, deadline)

        assert sess.closed and sess._close_reason == "slow_consumer"
        d = _last(h)
        assert d.report is not None and _outcomes(d) == dict.fromkeys(uids, "deferred")
        assert d.report.data() == {"existing": 0, "sent": 0, "deferred": 2, "skipped": {}}
        cuids = sorted(_disc_uids(d))
        assert [_cancel_state(h, c) for c in cuids] == ["DEFERRED", "DEFERRED"]
        assert not [p for p in link.rpc._pending.values() if p.method == "cancel_order"]
        assert all(app.repo.get_cancel_target(c) is None for c in cuids)

        await h.wait_until(old_agent.disconnected.is_set)
        await h.wait_until(lambda: app.agents.current_link("htsc-01") is None)
        new_agent = await connect_ready_agent(h.svc, handlers={"query_orders": _book_handler(book)})
        try:
            await h.wait_until(lambda: [_cancel_state(h, c) for c in cuids] == ["ACCEPTED", "ACCEPTED"])
            await h.settle()
            assert _cancel_keys(old_agent) == []
            assert sorted(_cancel_keys(new_agent)) == sorted(str(c) for c in cuids)
        finally:
            new_agent.close()


async def test_nb_dsc_20_revoked_last_session_starts_grace_once(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-DSC-20: ``cancel_on_disconnect``, the strategy's only ACTIVE session is an mTLS session with
    fingerprint ``fp``; ``close_sessions(client_cert_sha256=fp)`` → the client receives ``bye{E_SESSION_CLOSED,
    revoked}`` as its last frame before the close, exactly one grace timer starts (the ``PREAUTH`` connection with
    the same fingerprint aborted by the same revocation starts none), and the expiry decision reports correct
    counts."""
    tls = {
        "cert_file": str(pki.server_a_cert),
        "key_file": str(pki.server_a_key),
        "client_auth": "required",
        "client_ca_file": str(pki.ca_cert),
    }
    listeners: list[Mapping[str, Any]] = [
        {"url": "tcp://127.0.0.1:0"},
        {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls},
    ]
    async with NbHarness(tmp_path, strategies={SID: DSC}, listeners=listeners) as h:
        pol = h.hub.policy
        fp = pki.fingerprint(pki.client_ok_cert)
        mtls = TlsClientSettings(
            ca_file=str(pki.ca_cert), cert_file=str(pki.client_ok_cert), key_file=str(pki.client_ok_key)
        )
        cli = await h.connect(SID, listener=1, tls=mtls)
        s = h.hub.active[SID]
        assert s.security.client_cert_sha256 == fp
        sent = [await _accepted(h, SID, f"o{i}") for i in range(2)]
        deferred = await _submitted(h, SID, "n0")
        pre = h.client(1, tls=mtls)
        await pre.connect()
        ps = await h.wait_state(pre, NbState.PREAUTH)
        assert ps.security.client_cert_sha256 == fp

        assert h.handle.close_sessions(client_cert_sha256=fp) == 2
        assert await _bye(cli) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
        await pre.wait_closed()
        await h.wait_until(lambda: h.hub.sessions() == [])
        assert (s.terminal_kind, ps.terminal_kind) == ("revoked", "revoked")
        assert [(t.strategy_id, t.kind) for t in pol.armed] == [(SID, "disconnect")]
        deadline = pol.deadline(SID)
        assert deadline == pol.armed[0].armed_mono + GRACE_MS / 1000.0
        h.advance_steps(900)
        assert list(pol.decisions) == []
        _expire(h, deadline)

        d = _last(h)
        assert _outcomes(d) == {**dict.fromkeys(sent, "sent"), deferred: "deferred"}
        expected = {"existing": 0, "sent": 2, "deferred": 1, "skipped": {}}
        assert _alerts(h, "STRATEGY_DISCONNECT_CANCEL") == [{"strategy_id": SID, "grace": "disconnect", **expected}]
        assert _audits(h) == [{"strategy_id": SID, **expected}]
        assert len(pol.armed) == 1 and list(pol.decisions) == [SID]
