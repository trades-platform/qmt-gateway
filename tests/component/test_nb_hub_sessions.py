"""Northbound hub: duplicate sessions, generation fence, flap quarantine, heartbeats and session-level frames
(tasks §14.1/§14.2).

T-NB-AUTH-30 .. T-NB-AUTH-40, T-NB-AUTH-44, T-NB-PRO-09 .. T-NB-PRO-13. Real ``GatewayService`` + ``ScriptedAgent`` +
FakeClock; ``run_ticker=False`` and explicit ``tick()``.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

import msgspec
import pytest

from qmt_gateway.constants import E_DUPLICATE_SESSION, E_SESSION_CLOSED, E_SESSION_QUARANTINED, E_SESSION_REPLACED
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.transport.tls import TlsClientSettings
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness
from tests.helpers.pki import PkiMaterial

SID = "alpha1"
REPLACE = {SID: {"duplicate_session": "replace"}}


def _fails(h: NbHarness) -> float:
    return sum(v for k, v in h.metrics().items() if k.startswith("nb_auth_fail_total{"))


def _alerts(h: NbHarness, code: str) -> list[Any]:
    return [a for a in h.svc.health().recent_alerts if a.code == code]


async def _pending(h: NbHarness, cli: NbTestClient) -> NbSession:
    return await h.wait_state(cli, NbState.PREAUTH_PENDING)


async def _start_dup(h: NbHarness, instance: str) -> NbTestClient:
    cli = h.client()
    await cli.connect()
    cli.send_hello(SID, h.secret(SID), client_instance_id=instance)
    return cli


async def _bye(cli: NbTestClient) -> dict[str, Any]:
    """The client's last frame before the server closed it must be the ``bye``."""
    await cli.wait_closed()
    byes = cli.received("bye")
    assert len(byes) == 1 and cli.frames[-1].t == "bye", [f.t for f in cli.frames]
    p: dict[str, Any] = byes[0].p
    return p


async def _keepalive(h: NbHarness, cli: NbTestClient) -> None:
    s = h.hub.active[SID]
    cli.send_hb()
    await h.wait_until(lambda: s.last_rx_mono == h.clock.mono())


# ============================================================================================ §14.1


async def test_nb_auth_30_reject_mode_alive_old_session_rejects_new(tmp_path: Path) -> None:
    """T-NB-AUTH-30: ``duplicate_session: reject`` — the old session answers the server ``sys.ping`` probe, the new
    one gets ``E_DUPLICATE_SESSION`` (not counted) and ``STRATEGY_DUPLICATE`` (CRITICAL) is raised; old untouched."""
    async with NbHarness(tmp_path) as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        old = h.hub.active[SID]
        b = await _start_dup(h, "inst-bbbb0002")
        await _pending(h, b)
        assert h.hub.pending[SID] is not None
        ping = await a.recv_until("rpc_req")
        assert ping.env is not None and ping.env.m == "sys.ping" and ping.p == {}
        a.reply_server_rpc(ping)
        f = await b.recv_until("auth_fail")
        assert f.e == {"code": E_DUPLICATE_SESSION, "msg": "duplicate session"}
        await b.wait_closed()
        assert h.hub.active[SID] is old and old.state is NbState.ACTIVE and SID not in h.hub.pending
        alerts = _alerts(h, "STRATEGY_DUPLICATE")
        assert len(alerts) == 1 and alerts[0].level == "CRITICAL" and alerts[0].data == {"strategy_id": SID}
        assert _fails(h) == 0 and h.hub.flap.count(SID, h.clock.mono()) == 0
        assert (await a.rpc("sys.ping")).e is None
        assert a.received("bye") == []
        assert h.metric("nb_unmatched_rpc_resp_total") == 0


async def test_nb_auth_31_paused_old_instance_sending_hb_is_alive(tmp_path: Path) -> None:
    """T-NB-AUTH-31: an old instance that stopped reading (backlog) but keeps sending ``hb`` is judged alive."""
    async with NbHarness(tmp_path) as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        old = h.hub.active[SID]
        a.pause_reading()
        b = await _start_dup(h, "inst-bbbb0002")
        await _pending(h, b)
        a.send_hb()
        f = await b.recv_until("auth_fail")
        assert f.code == E_DUPLICATE_SESSION
        assert h.hub.active[SID] is old
        a.resume_reading()
        ping = await a.recv_until("rpc_req")
        assert ping.env is not None and ping.env.m == "sys.ping"
        assert a.received("bye") == [] and not a.closed


async def test_nb_auth_32_half_open_old_session_is_replaced(tmp_path: Path) -> None:
    """T-NB-AUTH-32: no frame from the old session within ``duplicate_probe_timeout_ms`` (tick-driven) → the old
    session is closed with ``bye{E_SESSION_REPLACED, replaced}`` and the new one is accepted (one flap)."""
    async with NbHarness(tmp_path) as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        old = h.hub.active[SID]
        a.pause_reading()
        b = await _start_dup(h, "inst-bbbb0002")
        await _pending(h, b)
        h.advance_steps(1400)
        assert b.received("hello_ack") == [] and h.hub.active[SID] is old
        h.advance_steps(100)
        ack = await b.recv_handshake_reply()
        assert ack.t == "hello_ack"
        assert old.terminal_kind == "replaced" and h.hub.active[SID] is not old
        a.resume_reading()
        assert await _bye(a) == {"code": E_SESSION_REPLACED, "reason": "replaced"}
        assert h.hub.flap.count(SID, h.clock.mono()) == 1
        assert _fails(h) == 0


async def test_nb_auth_33_same_instance_supersedes_with_bye(tmp_path: Path) -> None:
    """T-NB-AUTH-33: the same ``client_instance_id`` supersedes the old session at once (no probe):
    ``bye{E_SESSION_CLOSED, superseded}`` is its last frame and the new session is ACTIVE."""
    async with NbHarness(tmp_path) as h:
        a = await h.connect(SID, client_instance_id="inst-same0001")
        old = h.hub.active[SID]
        b = await h.connect(SID, client_instance_id="inst-same0001")
        assert b.hello_ack is not None and a.received("rpc_req") == []
        assert await _bye(a) == {"code": E_SESSION_CLOSED, "reason": "superseded"}
        assert old.terminal_kind == "superseded" and h.hub.active[SID].session_id == b.hello_ack["session_id"]
        assert h.hub.flap.count(SID, h.clock.mono()) == 1
        assert h.hub.policy.deadline(SID) is None


async def test_nb_auth_34_replace_mode_sends_session_replaced(tmp_path: Path) -> None:
    """T-NB-AUTH-34: ``duplicate_session: replace`` — a different instance replaces the old session without a probe
    and the old one receives ``bye{E_SESSION_REPLACED, replaced}``."""
    async with NbHarness(tmp_path, strategies=REPLACE) as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        b = await h.connect(SID, client_instance_id="inst-bbbb0002")
        assert b.hello_ack is not None
        assert await _bye(a) == {"code": E_SESSION_REPLACED, "reason": "replaced"}
        assert a.received("rpc_req") == [] and h.hub.pending == {}
        assert (await b.rpc("sys.ping")).e is None


async def test_nb_auth_35_flapping_quarantines_new_logins(tmp_path: Path) -> None:
    """T-NB-AUTH-35: three replacements within 30 s quarantine the strategy for 60 s: new logins get
    ``E_SESSION_QUARANTINED{retry_after_ms}`` (not counted), the current session stays, ``STRATEGY_FLAPPING``."""
    async with NbHarness(tmp_path, strategies=REPLACE) as h:
        clients = []
        for i in range(4):
            clients.append(await h.connect(SID, client_instance_id=f"inst-flap000{i}"))
            h.advance(1000)
        current = h.hub.active[SID]
        assert current.client_instance_id == "inst-flap0003"
        assert len(_alerts(h, "STRATEGY_FLAPPING")) == 1
        for retry_lo, retry_hi in ((58_000, 60_000), (28_000, 30_000)):
            late = h.client()
            await late.connect()
            late.send_hello(SID, h.secret(SID), client_instance_id="inst-flap0099")
            f = await late.recv_until("auth_fail")
            assert f.code == E_SESSION_QUARANTINED and f.e is not None
            assert retry_lo <= f.e["data"]["retry_after_ms"] <= retry_hi
            await late.wait_closed()
            assert h.hub.active[SID] is current and clients[3].received("bye") == []
            for _ in range(6):
                await _keepalive(h, clients[3])
                h.advance(5000)
        assert _fails(h) == 0
        h.advance(1000)
        after = await h.connect(SID, client_instance_id="inst-flap0100")
        assert after.hello_ack is not None


async def test_nb_auth_36_handshake_during_probe_gets_duplicate_session(tmp_path: Path) -> None:
    """T-NB-AUTH-36: while a duplicate probe is in progress any further handshake of the strategy is answered
    ``E_DUPLICATE_SESSION`` immediately (not counted)."""
    async with NbHarness(tmp_path) as h:
        await h.connect(SID, client_instance_id="inst-aaaa0001")
        b = await _start_dup(h, "inst-bbbb0002")
        await _pending(h, b)
        for inst in ("inst-cccc0003", "inst-aaaa0001"):
            c = await _start_dup(h, inst)
            f = await c.recv_until("auth_fail")
            assert f.code == E_DUPLICATE_SESSION
            await c.wait_closed()
        assert _fails(h) == 0
        assert h.hub.pending[SID].state is NbState.PREAUTH_PENDING


async def test_nb_auth_37_candidate_leaving_during_probe_clears_pending(tmp_path: Path) -> None:
    """T-NB-AUTH-37: the new connection disconnects during the probe: it is never accepted, the pending marker is
    cleared, the old session is untouched and a later reconnect is not answered ``E_DUPLICATE_SESSION``."""
    async with NbHarness(tmp_path) as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        old = h.hub.active[SID]
        a.pause_reading()
        b = await _start_dup(h, "inst-bbbb0002")
        bs = await _pending(h, b)
        probe = next(iter(bs.tasks))
        b.close()
        await h.wait_until(lambda: SID not in h.hub.pending)
        await asyncio.gather(probe, return_exceptions=True)
        assert probe.done() and bs.state is NbState.CLOSED and bs.activated is False
        assert old._liveness == []  # the aborted probe left no liveness waiter on the quiet old session
        assert h.hub.active[SID] is old and old.state is NbState.ACTIVE
        c = await _start_dup(h, "inst-cccc0003")
        await _pending(h, c)
        h.advance_steps(1500)
        reply = await c.recv_handshake_reply()
        assert reply.t == "hello_ack"
        assert _fails(h) == 0

        # The candidate is closed in the same loop turn its probe task was created (the task body never runs):
        # a second frame right behind the hello, or a tick past its deadline. The marker must still be cleared.
        for n, variant in enumerate(("second_frame", "tick_deadline"), start=4):
            d = h.client()
            await d.connect()
            ds = h.session_for(d)
            assert ds is not None
            hello = d.hello_frame(d.build_hello(SID, h.secret(SID), client_instance_id=f"inst-dddd000{n}"))
            if variant == "tick_deadline":
                h.clock.advance(ds.deadline - 0.001 - h.clock.mono())
            h.hub.on_frame(ds.peer, hello)
            assert ds.state is NbState.PREAUTH_PENDING and h.hub.pending.get(SID) is ds
            if variant == "second_frame":
                h.hub.on_frame(ds.peer, d.encode("hb", p={}))
            else:
                h.clock.advance(ds.deadline - h.clock.mono())
                h.tick()
            assert ds.state is NbState.CLOSED and SID not in h.hub.pending, variant
            await d.wait_closed()
            e = await _start_dup(h, f"inst-eeee000{n}")
            await _pending(h, e)
            h.advance_steps(1500)
            assert (await e.recv_handshake_reply()).t == "hello_ack", variant
        assert _fails(h) == 0


async def test_nb_auth_38_old_session_eof_during_probe_accepts_without_flap(tmp_path: Path) -> None:
    """T-NB-AUTH-38: the old session ends with a natural EOF during the probe → the new session is accepted and the
    flap counter does not move."""
    async with NbHarness(tmp_path) as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        old = h.hub.active[SID]
        b = await _start_dup(h, "inst-bbbb0002")
        await _pending(h, b)
        a.close()
        reply = await b.recv_handshake_reply()
        assert reply.t == "hello_ack"
        assert old.terminal_kind == "normal" and h.hub.active[SID] is not old
        assert h.hub.flap.count(SID, h.clock.mono()) == 0
        assert _fails(h) == 0 and SID not in h.hub.pending


async def test_nb_auth_39_late_eof_of_superseded_session_is_fenced(tmp_path: Path) -> None:
    """T-NB-AUTH-39: an old session that already saw EOF is superseded before its disconnect callback ran; the late
    ``eof`` callback neither removes the new session nor starts the disconnect grace timer."""
    strategies = {SID: {"cancel_on_disconnect": True, "disconnect_grace_ms": 500}}
    async with NbHarness(tmp_path, strategies=strategies) as h:
        a = await h.connect(SID, client_instance_id="inst-same0001")
        old = h.hub.active[SID]
        held: list[tuple[Any, str]] = []
        real = h.hub.on_disconnect

        def intercept(peer: Any, reason: str) -> None:
            if peer is old.peer:
                held.append((peer, reason))
                return
            real(peer, reason)

        h.hub.on_disconnect = intercept  # type: ignore[method-assign]
        a.close()
        await h.wait_until(lambda: held != [])
        assert old.peer.closed and h.hub.active[SID] is old
        b = await h.connect(SID, client_instance_id="inst-same0001")
        new = h.hub.active[SID]
        assert b.hello_ack is not None and new is not old and old.terminal_kind == "superseded"
        h.hub.on_disconnect = real  # type: ignore[method-assign]
        for peer, reason in held:
            real(peer, reason)
        assert h.hub.active[SID] is new and new.state is NbState.ACTIVE
        assert h.hub.policy.deadline(SID) is None and list(h.hub.policy.decisions) == []
        h.advance_steps(1000)
        assert list(h.hub.policy.decisions) == [] and _alerts(h, "STRATEGY_OFFLINE") == []
        assert (await b.rpc("sys.ping")).e is None


async def test_nb_auth_40_pending_deadline_expiry_not_counted(tmp_path: Path) -> None:
    """T-NB-AUTH-40: a candidate whose unified deadline expires in ``PREAUTH_PENDING`` is closed as a timeout and is
    not counted as an authentication failure; the old session stays without ``bye``."""
    async with NbHarness(tmp_path, northbound={"duplicate_probe_timeout_ms": 20000}) as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        old = h.hub.active[SID]
        a.pause_reading()
        b = await _start_dup(h, "inst-bbbb0002")
        bs = await _pending(h, b)
        h.clock.advance(bs.deadline - h.clock.mono())
        h.tick()
        assert bs.state is NbState.CLOSED and bs.close_reason == "auth_timeout"
        await b.wait_closed()
        assert b.received("auth_fail") == [] and b.received("hello_ack") == []
        assert _fails(h) == 0 and len(h.hub.pools["local"]._failures) == 0
        assert SID not in h.hub.pending and h.hub.active[SID] is old
        assert h.hub.flap.count(SID, h.clock.mono()) == 0
        a.resume_reading()
        await h.settle()
        assert a.received("bye") == []


async def test_nb_auth_44_commit_point_and_infallible_handoff(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-AUTH-44: (a) reject: probe answers ``alive=False`` after the candidate's deadline, before the next tick →
    candidate closed as timeout (not counted), old untouched (no bye, no flap, no grace); (b) replace: proof passing
    exactly at the deadline, or with a revoked client certificate, only rejects the candidate; (c) once the commit
    point admitted the candidate, clean-up callbacks that push the FakeClock past its deadline cannot undo the
    hand-off (replaced and superseded); (d) old session EOF during the probe with the commit-point ``now`` exactly at
    its grace deadline → the cancel decision runs first, then the activation."""
    cert2, key2 = pki.issue_client(tmp_path, "nb-client-two")
    tls = {
        "cert_file": str(pki.server_a_cert),
        "key_file": str(pki.server_a_key),
        "client_auth": "optional",
        "client_ca_file": str(pki.ca_cert),
    }
    listeners = [{"url": "tcp://127.0.0.1:0"}, {"url": "tls://127.0.0.1:0", "exposure": "lan", "tls": tls}]
    strategies = {
        SID: {},
        "rep": {"duplicate_session": "replace"},
        "dsc": {"cancel_on_disconnect": True, "disconnect_grace_ms": 500},
    }
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners) as h:
        # (a) probe returns after the candidate deadline, before the next tick
        gate: asyncio.Future[bool] = asyncio.get_running_loop().create_future()

        async def held_probe(old: NbSession) -> bool:
            return await gate

        h.hub.probe_liveness = held_probe  # type: ignore[method-assign]
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        old = h.hub.active[SID]
        b = await _start_dup(h, "inst-bbbb0002")
        bs = await _pending(h, b)
        h.clock.advance(bs.deadline + 0.001 - h.clock.mono())
        gate.set_result(False)
        await b.wait_closed()
        assert bs.close_reason == "auth_timeout" and b.received("hello_ack") == []
        assert h.hub.active[SID] is old and old.state is NbState.ACTIVE and a.received("bye") == []
        assert h.hub.flap.count(SID, h.clock.mono()) == 0 and h.hub.policy.deadline(SID) is None
        assert _fails(h) == 0

        # (b1) replace: proof passes exactly at the deadline -> only the candidate is rejected
        r1 = await h.connect("rep", client_instance_id="inst-rep00001")
        rep_old = h.hub.active["rep"]
        late = h.client()
        await late.connect()
        ls = h.session_for(late)
        assert ls is not None
        h.clock.advance(ls.deadline - h.clock.mono())
        late.send_hello("rep", h.secret("rep"), client_instance_id="inst-rep00002")
        await late.wait_closed()
        assert late.received("hello_ack") == [] and h.hub.active["rep"] is rep_old
        assert r1.received("bye") == [] and h.hub.flap.count("rep", h.clock.mono()) == 0
        assert _fails(h) == 0

        # (b2) replace over mTLS: the candidate's client certificate is revoked after its TLS hand-off
        tls_a = TlsClientSettings(
            ca_file=str(pki.ca_cert), cert_file=str(pki.client_ok_cert), key_file=str(pki.client_ok_key)
        )
        tls_b = TlsClientSettings(ca_file=str(pki.ca_cert), cert_file=str(cert2), key_file=str(key2))
        r1.close()
        await h.wait_until(lambda: "rep" not in h.hub.active)
        m1 = await h.connect("rep", listener=1, tls=tls_a, client_instance_id="inst-rep00003")
        rep_old = h.hub.active["rep"]
        m2 = h.client(1, tls=tls_b)
        await m2.connect()
        h.hub.revoked_fps.add(pki.fingerprint(cert2))
        m2.send_hello("rep", h.secret("rep"), client_instance_id="inst-rep00004")
        assert await _bye(m2) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
        assert m2.received("hello_ack") == [] and h.hub.active["rep"] is rep_old and m1.received("bye") == []
        assert h.hub.flap.count("rep", h.clock.mono()) == 0 and _fails(h) == 0

        # (c) clean-up callbacks push the clock past the candidate's deadline after the commit point
        real_release = h.svc.release_quote_caller

        def slow_release(ctx: Any) -> list[str]:
            h.clock.advance(30.0)
            return real_release(ctx)

        h.svc.release_quote_caller = slow_release  # type: ignore[method-assign]
        for kind, instance in (("replaced", "inst-rep00005"), ("superseded", "inst-rep00005")):
            prev_cli = m1
            prev = h.hub.active["rep"]
            nxt = h.client(1, tls=tls_a)
            await nxt.connect()
            ns = h.session_for(nxt)
            assert ns is not None
            h.clock.advance(ns.deadline - 0.01 - h.clock.mono())
            commit_now = h.clock.mono()
            nxt.send_hello("rep", h.secret("rep"), client_instance_id=instance)
            reply = await nxt.recv_handshake_reply()
            assert reply.t == "hello_ack", kind
            assert h.clock.mono() >= ns.deadline + 29
            assert prev.terminal_kind == kind and h.hub.active["rep"] is ns and ns.state is NbState.ACTIVE
            expected = E_SESSION_REPLACED if kind == "replaced" else E_SESSION_CLOSED
            assert (await _bye(prev_cli))["code"] == expected
            assert h.hub.flap._events["rep"][-1] == commit_now
            assert h.hub.policy.deadline("rep") is None
            m1 = nxt
        h.svc.release_quote_caller = real_release  # type: ignore[method-assign]

        # (d) old EOF during the probe; commit-point now == its grace deadline -> decide, then activate
        gate2: asyncio.Future[bool] = asyncio.get_running_loop().create_future()

        async def held_probe2(old: NbSession) -> bool:
            return await gate2

        h.hub.probe_liveness = held_probe2  # type: ignore[method-assign]
        order: list[tuple[str, bool]] = []
        real_cancel = h.svc.cancel_orders_on_disconnect

        def spy_cancel(sid: str, accounts: Any) -> Any:
            order.append((sid, sid in h.hub.active))
            return real_cancel(sid, accounts)

        h.svc.cancel_orders_on_disconnect = spy_cancel  # type: ignore[method-assign]
        d1 = await h.connect("dsc", client_instance_id="inst-dsc00001")
        d2 = h.client()
        await d2.connect()
        d2.send_hello("dsc", h.secret("dsc"), client_instance_id="inst-dsc00002")
        await _pending(h, d2)
        d1.close()
        await h.wait_until(lambda: "dsc" not in h.hub.active)
        deadline = h.hub.policy.deadline("dsc")
        assert deadline is not None
        h.clock.advance(deadline - h.clock.mono())
        gate2.set_result(False)
        assert (await d2.recv_handshake_reply()).t == "hello_ack"
        assert order == [("dsc", False)] and list(h.hub.policy.decisions) == ["dsc"]
        assert h.hub.active["dsc"].state is NbState.ACTIVE and h.hub.policy.deadline("dsc") is None
        assert h.hub.flap.count("dsc", h.clock.mono()) == 0
        assert len(_alerts(h, "STRATEGY_DISCONNECT_CANCEL")) == 1


# ============================================================================================ §14.2


async def test_nb_pro_09_server_heartbeat_period(tmp_path: Path) -> None:
    """T-NB-PRO-09: the server sends ``hb{owner_heads[, account_heads]}`` every ``hb_interval_ms`` (FakeClock), in
    the session codec; ``account_heads`` only for ``observe_all`` sessions; heads cover LIVE accounts."""
    strategies = {SID: {}, "watch": {"observe_all": True, "can_trade": False}}
    async with NbHarness(tmp_path, strategies=strategies) as h:
        cli = await h.connect(SID, codecs=("msgpack", "json"))
        watch = await h.connect("watch", accounts=[STOCK])
        s = h.hub.active[SID]
        base = s.next_hb_mono
        assert base == pytest.approx(s.activated_mono + 1.0)
        h.clock.advance(base - 0.001 - h.clock.mono())
        h.tick()
        await h.settle()
        assert cli.received("hb") == []
        for n in range(1, 4):
            h.clock.advance(s.next_hb_mono - h.clock.mono())
            h.tick()
            hb = await cli.recv_until("hb")
            assert hb.codec == "msgpack" and hb.p == {"owner_heads": {CREDIT: 0, STOCK: 0}}
            assert len(cli.received("hb")) == n
            cli.send_hb()
            whb = await watch.recv_until("hb")
            assert set(whb.p) == {"owner_heads", "account_heads"}
            assert set(whb.p["owner_heads"]) == {STOCK} and set(whb.p["account_heads"]) == {STOCK}
            watch.send_hb()
        assert s.next_hb_mono == pytest.approx(base + 3.0)


async def test_nb_pro_10_silent_client_closed_after_hb_timeout(tmp_path: Path) -> None:
    """T-NB-PRO-10: any inbound frame refreshes liveness; 10 s without any frame closes with ``hb_timeout`` (no
    ``bye``; disconnect policy sees a normal close)."""
    async with NbHarness(tmp_path) as h:
        cli = await h.connect(SID)
        s = h.hub.active[SID]
        h.clock.advance(9.0)
        h.tick()
        cli.send_hb()
        await h.wait_until(lambda: s.last_rx_mono == h.clock.mono())
        h.clock.advance(s.last_rx_mono + 10.0 - 0.001 - h.clock.mono())
        h.tick()
        assert s.state is NbState.ACTIVE
        h.clock.advance(s.last_rx_mono + 10.0 - h.clock.mono())
        h.tick()
        assert s.state is NbState.CLOSED and s.close_reason == "hb_timeout" and s.terminal_kind == "normal"
        await cli.wait_closed()
        assert cli.received("bye") == []
        assert SID not in h.hub.active
        await h.wait_until(lambda: _alerts(h, "STRATEGY_OFFLINE") != [])


async def test_nb_pro_11_unknown_message_types_counted_and_flood_closed(tmp_path: Path) -> None:
    """T-NB-PRO-11: unknown ``t`` is counted and the session stays; the non-RPC token bucket (burst 5 here) closes a
    flooding session with ``flood`` and ``nb_flood_close_total{kind=misc_frames}``."""
    northbound = {"session": {"inbound_misc_burst": 5, "inbound_misc_rate_per_s": 1}}
    async with NbHarness(tmp_path, northbound=northbound) as h:
        cli = await h.connect(SID)
        s = h.hub.active[SID]
        for t in ("foo", "hello", "challenge"):
            cli.send_env(t, p={"x": 1})
        assert (await cli.rpc("sys.ping")).e is None
        assert h.metric("nb_unknown_msg_total") == 3 and s.state is NbState.ACTIVE
        for _ in range(3):
            cli.send_env("bar")
        await cli.wait_closed()
        assert s.close_reason == "flood"
        assert h.metric("nb_unknown_msg_total") == 6
        assert h.metric("nb_flood_close_total{kind=misc_frames}") == 1


async def test_nb_pro_12_late_rpc_resp_counted_as_unmatched(tmp_path: Path) -> None:
    """T-NB-PRO-12: an ``rpc_resp`` without an in-flight server request (unknown id, or the answer to a finished
    liveness probe) is ignored and counted in ``nb_unmatched_rpc_resp_total`` (not as unknown, session kept)."""
    async with NbHarness(tmp_path, strategies=REPLACE) as h:
        cli = await h.connect(SID)
        cli.send_env("rpc_resp", id=999, p={"server_us": 1})
        assert (await cli.rpc("sys.ping")).e is None
        assert h.metric("nb_unmatched_rpc_resp_total") == 1 and h.metric("nb_unknown_msg_total") == 0

    async with NbHarness(tmp_path / "probe") as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        a.pause_reading()
        b = await _start_dup(h, "inst-bbbb0002")
        await _pending(h, b)
        await h.settle()
        assert h.hub.active[SID].client_instance_id == "inst-aaaa0001"
        b.close()
        await h.wait_until(lambda: SID not in h.hub.pending)
        a.resume_reading()
        ping = await a.recv_until("rpc_req")
        a.reply_server_rpc(ping)
        assert (await a.rpc("sys.ping")).e is None
        assert h.metric("nb_unmatched_rpc_resp_total") == 1 and h.hub.active[SID].state is NbState.ACTIVE


async def test_nb_pro_13_rpc_id_out_of_range_closes_bad_frame(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    """T-NB-PRO-13: ``rpc_req.id`` missing, 0, negative, above 2^53-1, float, bool or huge → the session is closed
    with ``bad_frame``, no ``rpc_resp`` is sent and no exception escapes."""
    caplog.set_level(logging.ERROR, logger="qmt_gateway")
    bad_ids: list[Any] = [None, 0, -1, 2**53, 1.5, True, 2**70]
    async with NbHarness(tmp_path) as h:
        for rid in bad_ids:
            cli = await h.connect(SID)
            s = h.hub.active[SID]
            env: dict[str, Any] = {"v": 1, "t": "rpc_req", "ts_us": 1, "m": "sys.ping", "p": {}}
            if rid is not None:
                env["id"] = rid
            cli.send_raw(msgspec.json.encode(env))
            await cli.wait_closed()
            assert s.close_reason == "bad_frame", rid
            assert cli.received("rpc_resp") == []
            await h.wait_until(lambda: SID not in h.hub.active)
        ok = await h.connect(SID)
        assert (await ok.rpc("sys.ping", id=2**53 - 1)).e is None
    assert [r for r in caplog.records if r.levelno >= logging.ERROR] == []
