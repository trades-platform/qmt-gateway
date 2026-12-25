"""Northbound disconnect and startup-grace cancel policy (design D15, tasks §18).

T-NB-DSC-01 .. T-NB-DSC-20. Real ``GatewayService`` + ``ScriptedAgent`` + started hub (``NbHarness``); FakeClock with
``run_ticker=False``: grace deadlines, ticks and activation entries are positioned explicitly, so every race is
deterministic. Orders are set up through the facade (strategy context) and broker reports ingested like the
reconciler does; the grace decision itself always runs through the hub (``tick()`` or the activation entry).
"""

from __future__ import annotations

from collections.abc import Mapping
import json
from pathlib import Path
import sqlite3
from typing import Any

import msgspec
import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_RISK_CANCEL_RATE, E_SESSION_CLOSED
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import AccountReadiness, CancelState, OrderBiz, OrderState
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.domain.models import ObsKey
from qmt_gateway.errors import GatewayError
from qmt_gateway.northbound.policy import INTROSPECTION_MAX, DisconnectDecision
from qmt_gateway.northbound.runtime import NorthboundHandle
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.protocol.dto import BrokerOrderDTO
from qmt_gateway.storage.db import UnitOfWork
from qmt_gateway.transport.tls import TlsClientSettings
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.helpers.pki import PkiMaterial
from tests.helpers.scripted_agent import ScriptedAgent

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


def _agent(h: NbHarness) -> ScriptedAgent:
    assert h.agent is not None
    return h.agent


def _cancel_keys(agent: ScriptedAgent) -> list[str]:
    return [str(p["cancel_key"]) for _rid, m, p in agent.rpc_reqs if m == "cancel_order"]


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
