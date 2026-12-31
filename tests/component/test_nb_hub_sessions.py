"""Northbound hub: duplicate sessions, generation fence, flap quarantine, heartbeats and session-level frames
(tasks §14.1/§14.2).

T-NB-AUTH-30 .. T-NB-AUTH-40, T-NB-AUTH-44, T-NB-PRO-09 .. T-NB-PRO-13. Real ``GatewayService`` + ``ScriptedAgent`` +
FakeClock; ``run_ticker=False`` and explicit ``tick()``.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.constants import (
    E_AUTH_FAILED,
    E_DUPLICATE_SESSION,
    E_SESSION_CLOSED,
    E_SESSION_QUARANTINED,
    E_SESSION_REPLACED,
)
from qmt_gateway.core.worker_identity import IdentityRefused
from qmt_gateway.northbound.session import NbSession, NbState
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, NbHarness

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


async def test_reject_mode_alive_old_session_rejects_new(tmp_path: Path) -> None:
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


async def test_half_open_old_session_is_replaced(tmp_path: Path) -> None:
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


async def test_same_instance_supersedes_with_bye(tmp_path: Path) -> None:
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


async def test_replace_mode_sends_session_replaced(tmp_path: Path) -> None:
    """T-NB-AUTH-34: ``duplicate_session: replace`` — a different instance replaces the old session without a probe
    and the old one receives ``bye{E_SESSION_REPLACED, replaced}``."""
    async with NbHarness(tmp_path, strategies=REPLACE) as h:
        a = await h.connect(SID, client_instance_id="inst-aaaa0001")
        b = await h.connect(SID, client_instance_id="inst-bbbb0002")
        assert b.hello_ack is not None
        assert await _bye(a) == {"code": E_SESSION_REPLACED, "reason": "replaced"}
        assert a.received("rpc_req") == [] and h.hub.pending == {}
        assert (await b.rpc("sys.ping")).e is None


async def test_flapping_quarantines_new_logins(tmp_path: Path) -> None:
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


async def test_late_eof_of_superseded_session_is_fenced(tmp_path: Path) -> None:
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


# ============================================================================================ §14.2


async def test_server_heartbeat_period(tmp_path: Path) -> None:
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


async def test_silent_client_closed_after_hb_timeout(tmp_path: Path) -> None:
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


# ============================================================================================ background workers


async def test_background_worker_and_strategy_sessions_do_not_affect_each_other(tmp_path: Path) -> None:
    async with NbHarness(tmp_path, fail_delay_range=(0.0, 0.0)) as h:
        reg = h.svc.strategy_registry
        strategy = await h.connect(SID)
        generation = reg.generation.gen_id
        old = h.admit_worker()
        sid = old.strategy_id
        for i in range(20):  # each time the process ended without closing its session
            cli = await h.connect(sid, secret=old.secret, client_instance_id=f"inst-proc{i:04d}")
            session = h.hub.active[sid]
            h.svc.worker_identities.revoke(sid)
            assert sid not in h.hub.active and session.terminal_kind == "revoked"
            assert await _bye(cli) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
            new = h.admit_worker()
            assert new.secret != old.secret
            old, spent = new, old
        worker = await h.connect(sid, secret=old.secret)
        assert reg.generation.gen_id == generation and h.hub.active[SID].state is NbState.ACTIVE
        assert (await strategy.rpc("sys.ping")).e is None
        assert sid not in h.svc.takeover._states and h.hub.policy.state(sid) == "idle"
        for code in ("STRATEGY_DUPLICATE", "STRATEGY_FLAPPING", "STRATEGY_OFFLINE"):
            assert _alerts(h, code) == []

        late = h.client()
        await late.connect()
        late.send_hello(sid, spent.secret)
        await h.wait_state(late, NbState.PREAUTH_FAIL_DELAY)
        h.tick()
        assert (await late.recv_until("auth_fail")).code == E_AUTH_FAILED

        h.add_old_strategy("beta")
        reg.issue_credential(SID, expected_credential_version=1, actor="op")
        assert reg.generation.gen_id > generation
        assert await _bye(strategy) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
        assert (await worker.rpc("sys.ping")).e is None

        worker.close()
        await h.wait_until(lambda: sid not in h.hub.active)
        h.advance(1000)
        assert sid not in h.svc.takeover._states and h.hub.policy.deadline(sid) is None
        assert [a.data["strategy_id"] for a in _alerts(h, "STRATEGY_OFFLINE")] == [SID]


async def test_strategy_that_already_had_the_worker_prefix_stays_a_strategy(tmp_path: Path) -> None:
    async with NbHarness(tmp_path) as h:
        h.add_old_strategy("wk_old")
        h.add_old_strategy("WK_Sync")
        reg = h.svc.strategy_registry
        reg.archive_strategy("WK_Sync", expected_rev=0, expected_run_id=None, actor="op")
        for worker_id, taken in (("old", "wk_old"), ("sync", "WK_Sync")):
            with pytest.raises(IdentityRefused, match=taken) as refused:
                h.admit_worker(worker_id)
            assert refused.value.reason == "identity_conflict"

        cli = await h.connect("wk_old")
        assert not h.hub.active["wk_old"].is_worker
        h.svc.worker_identities.revoke("wk_old")
        h.hub._on_worker_revoked("wk_old")
        assert (await cli.rpc("sys.ping")).e is None

        cfg = reg.generation.strategies["wk_old"].current_config
        assert cfg is not None
        edited = dataclasses.replace(cfg, max_quote_symbols=7)
        assert reg.save_config_revision("wk_old", edited, expected_config_rev=1, request_id="r1", actor="op") == 2
        reg.issue_credential("wk_old", expected_credential_version=1, actor="op")
        assert await _bye(cli) == {"code": E_SESSION_CLOSED, "reason": "revoked"}
