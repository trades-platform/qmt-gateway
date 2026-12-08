"""Northbound runtime assembly (design D20, tasks §19.1, doc §20.10): atomic start with reverse rollback, the stop
fence, the ordered stop, the ticker and the metric catalog (T-NB-PRO-28 .. 32, T-NB-PRO-41 .. 43).

Real ``GatewayService`` + loopback listeners; FakeClock with ``run_ticker=False`` wherever time matters, so deadlines,
heartbeats and grace timers only move through explicit ``tick()`` calls.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import logging
import random
import re
import socket
import string
import sys
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import GatewayConfig
from qmt_gateway.constants import (
    E_BUSY,
    E_SESSION_CLOSED,
    ERROR_CODE_NUMBERS,
    MSG_RPC_RESP,
    NB_ERROR_CODE_NUMBERS,
    NB_WS_SUBPROTOCOL,
)
from qmt_gateway.northbound import runtime
from qmt_gateway.northbound.hub import NbListener, NorthboundHub
from qmt_gateway.northbound.metrics import METRIC_CATALOG
from qmt_gateway.northbound.rpc import NB_METHODS
from qmt_gateway.northbound.runtime import start_northbound
from qmt_gateway.northbound.session import NbListenerInfo, NbState
from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope
from qmt_gateway.protocol.envelope import ErrorBody
from qmt_gateway.service import GatewayService
from qmt_gateway.transport import registry
from qmt_gateway.transport.spi import PeerSession
from qmt_gateway.transport.tls import TlsClientSettings
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import STOCK, NbHarness, build_config, config_yaml, run_python, secret_for
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, order_params, place
from tests.helpers.pki import PkiMaterial
from tests.helpers.scripted_agent import ScriptedAgent, connect_ready_agent, wait_until

SID = "alpha1"
DSC: dict[str, Any] = {"cancel_on_disconnect": True, "disconnect_grace_ms": 1000}
NO_BAN = {"auth_fail_ban": {"max_failures": 1000}}


# ============================================================================================== helpers


class SpyHub(NorthboundHub):
    """Records every hub ``start_northbound`` builds plus each session callback that reached it."""

    made: list[SpyHub] = []
    on_listeners: Callable[[SpyHub, list[NbListener]], None] | None = None

    def __init__(self, *a: Any, **kw: Any) -> None:
        super().__init__(*a, **kw)
        self.connects = 0
        self.frames = 0
        SpyHub.made.append(self)

    def build_listeners(self) -> list[NbListener]:
        fresh = not self.listeners
        out = super().build_listeners()
        if fresh and SpyHub.on_listeners is not None:
            SpyHub.on_listeners(self, out)
        return out

    def on_connect(self, peer: PeerSession, listener: NbListenerInfo | None = None) -> None:
        self.connects += 1
        super().on_connect(peer, listener)

    def on_frame(self, peer: PeerSession, frame: bytes) -> None:
        self.frames += 1
        super().on_frame(peer, frame)


@pytest.fixture
def spy_hub(monkeypatch: pytest.MonkeyPatch) -> type[SpyHub]:
    monkeypatch.setattr(SpyHub, "made", [])
    monkeypatch.setattr(SpyHub, "on_listeners", None)
    monkeypatch.setattr(runtime, "NorthboundHub", SpyHub)
    return SpyHub


@contextlib.asynccontextmanager
async def _service(
    tmp_path: Path, *, agent: bool = False, **cfg_kw: Any
) -> AsyncIterator[tuple[GatewayService, GatewayConfig, ScriptedAgent | None]]:
    """A started ``GatewayService`` on a FakeClock (no ticker) and its config, for ``start_northbound`` itself."""
    cfg = build_config(tmp_path / "rt.db", **cfg_kw)
    svc = await GatewayService.start(cfg, clock=FakeClock(), auth_fail_delay_range=(0.0, 0.01), run_ticker=False)
    ag: ScriptedAgent | None = None
    try:
        if agent:
            ag = await connect_ready_agent(svc)
        yield svc, cfg, ag
    finally:
        if ag is not None:
            ag.close()
        await svc.stop(grace_s=0.2)


def _hostport(url: str) -> tuple[str, int]:
    host, _, port = url.split("://", 1)[1].rpartition(":")
    return host.strip("[]"), int(port.split("/", 1)[0])


def _refused(url: str) -> bool:
    try:
        socket.create_connection(_hostport(url), timeout=1.0).close()
    except OSError:
        return True
    return False


def _nb_tasks() -> list[asyncio.Task[Any]]:
    """Unfinished tasks of the northbound layer (every hub/runtime task name starts with ``nb-``)."""
    return [t for t in asyncio.all_tasks() if t.get_name().startswith("nb-") and t is not asyncio.current_task()]


def _alerts(svc: GatewayService, *codes: str) -> list[Any]:
    return [a for a in svc.health().recent_alerts if a.code in codes]


# ============================================================================================== start (atomic)


async def test_nb_pro_28_second_bind_failure_closes_first_listener(tmp_path: Path, spy_hub: type[SpyHub]) -> None:
    """T-NB-PRO-28: the second listener's port is taken → start fails with the bind error; the first listener (which
    did start, and whose kernel backlog already held a connection) is closed again and never accepted a session;
    admission never opened; ``python -m qmt_gateway`` with that configuration exits non-zero with one sanitized
    stderr line (no traceback); once the port is free the same configuration starts and stops cleanly."""
    blocker = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    blocker.bind(("127.0.0.1", 0))
    blocker.listen(1)
    taken = blocker.getsockname()[1]
    early: list[socket.socket] = []

    def probe_first(hub: SpyHub, listeners: list[NbListener]) -> None:
        srv = listeners[0].srv
        real_start = srv.start

        async def start_then_connect() -> None:
            await real_start()
            # Kernel-level accept right after the bind: the listener is up but admission is still closed.
            early.append(socket.create_connection(_hostport(srv.bound_address), timeout=2.0))

        srv.start = start_then_connect  # type: ignore[method-assign]

    spy_hub.on_listeners = probe_first
    listeners = [{"url": "tcp://127.0.0.1:0"}, {"url": f"tcp://127.0.0.1:{taken}"}]
    try:
        async with _service(tmp_path, listeners=listeners) as (svc, cfg, _):
            with pytest.raises(OSError):
                await start_northbound(svc, cfg, run_ticker=False)
            (hub,) = spy_hub.made
            first = hub.listeners[0].srv.bound_address
            assert len(hub.listeners) == 1 and len(early) == 1  # the never-started listener was dropped
            assert _refused(first)
            early[0].settimeout(2.0)
            with contextlib.suppress(ConnectionError):
                assert early[0].recv(1) == b""  # closed without a single byte (no challenge)
            assert hub.connects == 0 and hub.frames == 0 and hub.sessions() == [] and hub.active == {}
            assert hub.admission_open_mono is None and hub.stopping
            assert not any(lim.admission_open for lim in hub.pools.values())
            assert _nb_tasks() == []

            cfg_file = tmp_path / "entry.yaml"
            cfg_file.write_text(config_yaml(tmp_path / "entry.db", listeners=listeners), encoding="utf-8")
            proc = await run_python("-m", "qmt_gateway", "-c", str(cfg_file))
            assert proc.returncode == 1 and proc.stdout == "", (proc.returncode, proc.stdout, proc.stderr)
            assert "Traceback" not in proc.stderr and str(taken) not in proc.stderr, proc.stderr
            assert re.fullmatch(r"qmt-gateway: startup failed \(OSError: errno [A-Z]+\)\n", proc.stderr), proc.stderr
            if sys.platform != "win32":
                assert proc.stderr == "qmt-gateway: startup failed (OSError: errno EADDRINUSE)\n"

            blocker.close()
            spy_hub.on_listeners = None
            nb = await start_northbound(svc, cfg, run_ticker=False)
            assert nb is not None and nb.bound_addresses[1] == f"tcp://127.0.0.1:{taken}"
            await nb.stop(0.2)
            assert all(_refused(u) for u in nb.bound_addresses)
    finally:
        blocker.close()
        for s in early:
            s.close()


async def test_nb_pro_41_later_start_failure_rejects_clients_admission_closed(
    tmp_path: Path, spy_hub: type[SpyHub]
) -> None:
    """T-NB-PRO-41: the first listener's ``start()`` succeeded, the second one's raises later; a client connecting to
    the first listener in between is refused ``admission_closed`` (no challenge, no session object, its blind
    ``hello``/``place_order`` never reach the hub); the start fails, the first listener is stopped, nothing was
    admitted and no order exists."""
    entered, release = asyncio.Event(), asyncio.Event()

    def fail_second(hub: SpyHub, listeners: list[NbListener]) -> None:
        async def held_then_fail() -> None:
            entered.set()
            await release.wait()
            raise RuntimeError("injected listener start failure")

        listeners[1].srv.start = held_then_fail  # type: ignore[method-assign]

    spy_hub.on_listeners = fail_second
    listeners = [{"url": "tcp://127.0.0.1:0"}, {"url": "tcp://127.0.0.1:0"}]
    async with _service(tmp_path, agent=True, listeners=listeners) as (svc, cfg, agent):
        assert agent is not None
        starting = asyncio.create_task(start_northbound(svc, cfg, run_ticker=False))
        await asyncio.wait_for(entered.wait(), 3.0)
        (hub,) = spy_hub.made
        first = hub.listeners[0].srv.bound_address
        cli = NbTestClient(first)
        await cli.connect(wait_challenge=False)
        hello = cli.hello_frame({"strategy_id": SID, "proof": "x"})
        with contextlib.suppress(Exception):
            cli.send_raw(hello)
            cli.send_rpc("place_order", order_params("c-blind"))
        await cli.wait_closed()
        reader, writer = await asyncio.open_connection(*_hostport(first))
        try:
            with contextlib.suppress(ConnectionError):
                writer.write(b"\x00\x00\x00\x02{}")
                assert await asyncio.wait_for(reader.read(1), 2.0) == b""
        finally:
            writer.close()
        assert cli.frames == []
        assert hub.pools["local"].rejected_counts == {"admission_closed": 2}
        assert hub.metrics_snapshot()["nb_conn_rejected_total{pool=local,reason=admission_closed}"] == 2.0
        assert hub.connects == 0 and hub.frames == 0 and hub.sessions() == []

        release.set()
        with pytest.raises(RuntimeError, match="injected listener start failure"):
            await starting
        assert _refused(first)
        assert hub.admission_open_mono is None and hub.active == {} and _nb_tasks() == []
        assert not [m for _rid, m, _p in agent.rpc_reqs if m == "place_order"]
        assert svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0] == 0


# ============================================================================================== stop

# An entry removes its SIGHUP hook before ``nb.stop()``; a SIGHUP arriving during the remaining stop steps must be
# ignored (removing a loop signal handler alone restores the default action: terminate).
_SIGHUP_AFTER_REMOVAL = r"""
import asyncio, os, signal, sys
from qmt_gateway.northbound.runtime import install_sighup_reload

class Handle:
    reloads = 0

    async def reload_tls(self, *, revoke_inflight=False):
        Handle.reloads += 1
        return {}

    def _own(self, task):
        pass

async def main():
    remove = install_sighup_reload(asyncio.get_running_loop(), Handle())
    os.kill(os.getpid(), signal.SIGHUP)
    for _ in range(200):
        if Handle.reloads:
            break
        await asyncio.sleep(0.01)
    assert Handle.reloads == 1
    remove()
    remove()
    os.kill(os.getpid(), signal.SIGHUP)
    await asyncio.sleep(0.05)
    assert signal.getsignal(signal.SIGHUP) == signal.SIG_IGN and Handle.reloads == 1

if sys.argv[1] == "uvloop":
    import uvloop
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
asyncio.run(main())
os.kill(os.getpid(), signal.SIGHUP)
print("alive")
"""


async def test_nb_pro_29_stop_order_bye_tasks_awaited_no_disconnect_cancel(tmp_path: Path) -> None:
    """T-NB-PRO-29: ``stop()`` with ACTIVE sessions (one holding a southbound RPC at the Agent and a quote owner,
    one being probed by a duplicate candidate), a PREAUTH and a PREAUTH_FAIL_DELAY connection and a
    ``cancel_on_disconnect`` client that disconnected after the fence: every hub task (RPC, southbound permit holder,
    probe, account-status consumer) is cancelled and finished before the quote sink is detached and before any
    listener stops; each ACTIVE session's last frame is ``bye{E_SESSION_CLOSED, server_stop}``; no timer, no cancel,
    no ``STRATEGY_OFFLINE``; ``stop()`` is idempotent (concurrent callers share one stop) and leaves no ``nb-`` task.
    POSIX (asyncio and uvloop, in a subprocess): after the SIGHUP hook is removed — which entries do before
    ``nb.stop()`` — a SIGHUP is ignored instead of terminating the stopping process."""
    strategies = {SID: DSC, "beta1": {}, "eps1": DSC}
    async with NbHarness(tmp_path, strategies=strategies) as h:
        assert h.agent is not None
        script = AgentScript(h.agent)
        script.hold("get_market_data")
        hub, pol = h.hub, h.hub.policy
        a = await h.connect(SID)
        assert (await place(a, "a-open")).e is None
        sub = await a.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})
        assert sub.e is None and sub.p["subscribed"] == ["600000.SH"]
        held_id = a.send_rpc("get_market_data", {"symbols": ["600000.SH"], "period": "1d", "count": 1})
        await h.wait_until(lambda: script.outstanding() == 1)
        b = await h.connect("beta1")
        b2 = await h.connect("beta1", handshake=False)
        b2.send_hello("beta1", h.secret("beta1"), client_instance_id="inst-dup-0002")
        await h.wait_state(b2, NbState.PREAUTH_PENDING)
        await b.recv_until("rpc_req")  # the liveness probe (left unanswered)
        c = await h.connect(SID, handshake=False)
        d = await h.connect(SID, handshake=False)
        d.send_hello(SID, "wrong-" + h.secret(SID)[6:])
        await h.wait_state(d, NbState.PREAUTH_FAIL_DELAY)
        e = await h.connect("eps1")
        assert (await place(e, "e-open")).e is None

        names = {t.get_name().split("-")[1] for t in _nb_tasks()}
        assert {"rpc", "southbound", "probe", "account"} <= names, names
        timeline: list[tuple[str, bool, bool]] = []

        def snap(step: str) -> None:
            evicted = all(s.state is NbState.CLOSED for s in hub.sessions())
            timeline.append((step, _nb_tasks() == [], evicted))

        real_detach = hub.fanout.detach

        def detach() -> None:
            snap("fanout.detach")
            real_detach()

        hub.fanout.detach = detach  # type: ignore[method-assign]
        for lst in hub.listeners:
            real_stop = lst.srv.stop

            async def stop(grace_s: float = 1.0, _real: Any = real_stop) -> None:
                snap("listener.stop")
                await _real(grace_s)

            lst.srv.stop = stop  # type: ignore[method-assign]

        h.handle.begin_shutdown()
        e.close()
        await h.wait_until(lambda: "eps1" not in hub.active)
        stops = [asyncio.create_task(h.handle.stop(0.5)) for _ in range(2)]
        await asyncio.gather(*stops)
        await h.handle.stop(0.5)

        assert timeline == [("fanout.detach", True, False), ("listener.stop", True, True)]
        assert _nb_tasks() == []
        for cli in (a, b):
            await cli.wait_closed()
            last = cli.frames[-1]
            assert (last.t, last.p) == ("bye", {"code": E_SESSION_CLOSED, "reason": "server_stop"})
        assert a.received("rpc_resp") and held_id not in {f.id for f in a.received("rpc_resp")}
        for cli in (b2, c, d):
            await cli.wait_closed()
            assert not cli.received("hello_ack") and not cli.received("auth_fail")
        assert all(_refused(u) for u in h.handle.bound_addresses)
        quotes = h.svc._app.quotes
        assert hub.fanout not in quotes._sinks
        assert not any(o.startswith("strategy:") for o in quotes._sub_owners.get("600000.SH", set()))
        assert not pol.armed and not pol.decisions and not pol.history
        assert not [m for _rid, m, _p in h.agent.rpc_reqs if m == "cancel_order"]
        assert _alerts(h.svc, "STRATEGY_OFFLINE", "STRATEGY_DISCONNECT_CANCEL") == []

    if sys.platform != "win32":
        loops = ["asyncio"] + (["uvloop"] if importlib.util.find_spec("uvloop") is not None else [])
        for kind in loops:
            proc = await run_python("-c", _SIGHUP_AFTER_REMOVAL, kind)
            assert (proc.returncode, proc.stdout) == (0, "alive\n"), (kind, proc.returncode, proc.stderr)


# ============================================================================================== ticker

TICK_STEPS = ("transports", "sessions", "heartbeats", "policy", "status", "limiters", "housekeeping", "tls")


def _spy_tick_steps(hub: NorthboundHub, monkeypatch: pytest.MonkeyPatch) -> tuple[list[tuple[str, float]], set[str]]:
    """Wrap every ``tick()`` sub-step (D20 order); steps named in the returned set raise after being recorded."""
    calls: list[tuple[str, float]] = []
    failing: set[str] = set()
    targets: dict[str, tuple[Any, str]] = {
        "transports": (hub, "_tick_transports"),
        "sessions": (hub, "_tick_sessions"),
        "heartbeats": (hub, "_tick_heartbeats"),
        "policy": (hub.policy, "tick"),
        "status": (hub.status, "tick"),
        "limiters": (hub, "_tick_limiters"),
        "housekeeping": (hub, "_tick_housekeeping"),
        "tls": (hub, "_tick_tls"),
    }
    for name, (obj, attr) in targets.items():
        real = getattr(obj, attr)

        def spy(now: float, _name: str = name, _real: Callable[[float], None] = real) -> None:
            calls.append((_name, now))
            if _name in failing:
                raise RuntimeError(f"injected {_name} failure")
            _real(now)

        monkeypatch.setattr(obj, attr, spy)
    return calls, failing


async def test_nb_pro_30_tick_substep_failures_are_isolated(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """T-NB-PRO-30: whichever ``tick()`` sub-step raises (each alone, then all at once) every other one still runs,
    in D20 order, with the same ``now``, and the failure is logged at ERROR. With transports/policy/status/
    housekeeping/TLS all failing, a hello whose fail delay is capped at the unified deadline still gets its delayed
    ``auth_fail`` in the deadline tick (fail delay before deadline: counted ``proof`` once, no ``timeout``), a silent
    pre-auth connection is closed as ``timeout`` and an ACTIVE session gets its heartbeat. The real ticker survives
    an exception escaping ``tick()`` itself."""
    caplog.set_level(logging.ERROR, logger="qmt_gateway.northbound.hub")
    async with NbHarness(tmp_path, fail_delay_range=(0.3, 0.3)) as h:
        calls, failing = _spy_tick_steps(h.hub, monkeypatch)
        for bad in (*[(n,) for n in TICK_STEPS], TICK_STEPS):
            calls.clear()
            caplog.clear()
            failing.clear()
            failing.update(bad)
            h.advance(10)
            assert [n for n, _ in calls] == list(TICK_STEPS), bad
            assert {t for _, t in calls} == {h.clock.mono()}
            logged = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
            assert logged == [f"northbound tick step {n} failed" for n in bad]

        failing.clear()
        failing.update({"transports", "policy", "status", "housekeeping", "tls"})
        z = await h.connect(SID)
        x = await h.connect(SID, handshake=False)
        y = await h.connect(SID, handshake=False)
        sx = await h.wait_state(x, NbState.PREAUTH)
        sy = await h.wait_state(y, NbState.PREAUTH)
        assert sx.deadline == sy.deadline
        h.clock.set_mono(sx.deadline - 0.05)
        x.send_hello(SID, "wrong-" + h.secret(SID)[6:])
        await h.wait_state(x, NbState.PREAUTH_FAIL_DELAY)
        assert sx.fail_at == sx.deadline
        z.drain()
        h.clock.set_mono(sx.deadline)
        calls.clear()
        h.tick()
        assert [n for n, _ in calls] == list(TICK_STEPS)
        await x.wait_closed()
        await y.wait_closed()
        assert [f.t for f in x.frames] == ["challenge", "auth_fail"] and x.frames[-1].code == "E_AUTH_FAILED"
        assert [f.t for f in y.frames] == ["challenge"]
        assert sy.close_reason == "auth_timeout"
        assert h.metric("nb_auth_fail_total{reason=proof}") == 1 and h.metric("nb_auth_fail_total{reason=timeout}") == 1
        assert (await z.recv_until("hb")).t == "hb" and h.hub.active[SID] is h.session_of(SID)

    ticks: list[float] = []

    async with _service(tmp_path / "ticker") as (svc, cfg, _):
        monkeypatch.setattr(runtime, "TICK_INTERVAL_S", 0.01)
        nb = await start_northbound(svc, cfg)
        assert nb is not None and [t.get_name() for t in _nb_tasks() if t.get_name() == "nb-ticker"] == ["nb-ticker"]

        def flaky_tick(now: float | None = None) -> None:
            ticks.append(svc.clock.mono())
            if len(ticks) <= 3:
                raise RuntimeError("injected tick failure")

        monkeypatch.setattr(nb.hub, "tick", flaky_tick)
        try:
            await wait_until(lambda: len(ticks) >= 6, timeout=2.0)
        finally:
            await nb.stop(0.2)
        assert _nb_tasks() == []
        assert sum(r.getMessage() == "northbound tick failed" for r in caplog.records) >= 3


async def test_nb_pro_31_without_ticker_only_manual_tick_moves_time(tmp_path: Path) -> None:
    """T-NB-PRO-31: ``start_northbound(run_ticker=False)`` reuses ``service.clock`` and starts no ticker task; with
    the FakeClock far past every deadline nothing time-driven happens (no heartbeat, no ``hb_timeout``, no
    pre-auth deadline, no delayed ``auth_fail``, no grace decision) until one manual ``tick()`` performs them all."""
    strategies = {SID: DSC, "beta1": {}}
    async with _service(tmp_path, agent=True, strategies=strategies) as (svc, cfg, agent):
        assert agent is not None
        clock = svc.clock
        assert isinstance(clock, FakeClock)
        nb = await start_northbound(svc, cfg, run_ticker=False)
        assert nb is not None and nb.hub.clock is clock and nb.clock is clock
        assert "nb-ticker" not in {t.get_name() for t in asyncio.all_tasks()}
        hub = nb.hub
        url = nb.bound_addresses[0]
        clients: list[NbTestClient] = []

        async def client(sid: str | None) -> NbTestClient:
            cli = NbTestClient(url)
            clients.append(cli)
            await cli.connect()
            if sid is not None:
                await cli.handshake(sid, secret_for(sid))
            return cli

        try:
            b = await client("beta1")
            clock.advance(1.5)
            await asyncio.sleep(0.15)  # longer than one 100 ms ticker period: nothing may happen by itself
            assert b.received("hb") == []
            nb.tick()
            await b.recv_until("hb")

            a = await client(SID)
            assert (await place(a, "a-open")).e is None
            await wait_until(lambda: [m for _rid, m, _p in agent.rpc_reqs if m == "place_order"] != [])
            a.close()
            await wait_until(lambda: hub.policy.deadline(SID) is not None)
            p = await client(None)
            f = await client(None)
            f.send_hello(SID, "wrong-" + secret_for(SID)[6:])
            await wait_until(lambda: any(s.state is NbState.PREAUTH_FAIL_DELAY for s in hub.sessions()))

            clock.advance(30.0)
            await asyncio.sleep(0.15)
            assert not (b.closed or p.closed or f.closed)
            assert len(b.received("hb")) == 1 and f.received("auth_fail") == []
            assert list(hub.policy.decisions) == [] and "beta1" in hub.active
            assert _alerts(svc, "STRATEGY_DISCONNECT_CANCEL", "STRATEGY_OFFLINE") == []

            nb.tick()
            for cli in (b, p, f):
                await cli.wait_closed()
            assert hub.sessions() == [] and hub.active == {}
            assert f.frames[-1].t == "auth_fail" and p.frames[-1].t == "challenge"
            assert [(d.strategy_id, d.trigger) for d in hub.policy.history] == [(SID, "tick")]
            assert len(_alerts(svc, "STRATEGY_DISCONNECT_CANCEL")) == 1 and len(_alerts(svc, "STRATEGY_OFFLINE")) == 1
        finally:
            for cli in clients:
                cli.close()
            await nb.stop(0.2)


# ============================================================================================== metrics (D22)

POOLS = frozenset({"local", "remote"})
KNOWN_CODES = frozenset(ERROR_CODE_NUMBERS) | frozenset(NB_ERROR_CODE_NUMBERS)
METHOD_LABELS = frozenset(NB_METHODS) | {"_unknown"}
CODE_LABELS = KNOWN_CODES | {"OK", "_other"}
# The D22 catalog: name -> ordered labels -> allowed values (``None`` = configured strategy ids).
D22: dict[str, dict[str, frozenset[str] | None]] = {
    "nb_sessions_active": {"pool": POOLS},
    "nb_preauth_active": {"pool": POOLS},
    "nb_conn_rejected_total": {
        "pool": POOLS,
        "reason": frozenset(
            {"banned", "max_total", "max_preauth", "max_preauth_listener", "max_per_source", "admission_closed"}
        ),
    },
    "nb_auth_fail_total": {
        "reason": frozenset({"bad_frame", "unknown", "proof", "ip", "pin", "timeout", "version", "unauthenticated"})
    },
    "nb_tls_handshake_fail_total": {"kind": frozenset({"ssl_error", "timeout", "early_data", "alpn"})},
    "nb_ws_upgrade_fail_total": {"status": frozenset({"400", "403", "404", "405", "426", "431", "503", "timeout"})},
    "nb_proxy_reject_total": {
        "reason": frozenset(
            {
                "untrusted_peer",
                "secret",
                "xff_missing",
                "xff_invalid",
                "xff_all_trusted",
                "xff_too_many",
                "banned",
                "max_per_source",
            }
        )
    },
    "nb_rpc_total": {"method": METHOD_LABELS, "code": CODE_LABELS},
    "nb_rpc_latency_us_p50": {"method": frozenset(NB_METHODS)},
    "nb_rpc_latency_us_p99": {"method": frozenset(NB_METHODS)},
    "nb_events_sent_total": {},
    "nb_replay_events_total": {},
    "nb_quotes_sent_total": {},
    "nb_quotes_coalesced_total": {},
    "nb_slow_consumer_total": {},
    "nb_event_too_large_total": {},
    "nb_flood_close_total": {"kind": frozenset({"misc_frames", "busy_replies"})},
    "nb_gap_resync_total": {"kind": frozenset({"epoch", "ahead", "retention", "stale_epoch"})},
    "nb_unknown_msg_total": {},
    "nb_unmatched_rpc_resp_total": {},
    "nb_client_lag_events": {"strategy": None},
    "nb_lan_wildcard_listener": {},
    "nb_lan_public_listener": {},
}
# Label-free transport counters documented next to D22 in doc/design.md §20.7.
TRANSPORT_COUNTERS = frozenset(
    {
        "nb_tls_handshake_eof_total",
        "nb_tls_revoked_inflight_total",
        "nb_tls_revoked_cert_total",
        "nb_unix_uid_rejected_total",
    }
)
_KEY_RE = re.compile(r"^(?P<name>[a-z0-9_]+)(?:\{(?P<labels>[^{}]+)\})?$")


def _check_metric_keys(snapshot: dict[str, float], strategies: frozenset[str]) -> set[str]:
    """Every key is ``name`` or ``name{k=v,...}`` with the D22 labels in catalog order and values from the allowed
    finite sets; returns the metric names seen."""
    names: set[str] = set()
    for key, value in snapshot.items():
        assert isinstance(value, float), key
        m = _KEY_RE.match(key)
        assert m is not None, key
        name = m.group("name")
        names.add(name)
        pairs = [p.split("=") for p in m.group("labels").split(",")] if m.group("labels") else []
        assert all(len(p) == 2 and p[0] and p[1] for p in pairs), key
        if name in TRANSPORT_COUNTERS:
            assert pairs == [], key
            continue
        assert name in D22, key
        spec = D22[name]
        assert [k for k, _ in pairs] == list(spec), key
        for k, v in pairs:
            allowed = spec[k]
            assert v in (strategies if allowed is None else allowed), key
    return names


async def _raw_exchange(url: str, payload: bytes) -> bytes:
    reader, writer = await asyncio.open_connection(*_hostport(url))
    try:
        writer.write(payload)
        with contextlib.suppress(ConnectionError):
            return await asyncio.wait_for(reader.read(256), 3.0)
        return b""
    finally:
        writer.close()


def _upgrade_request(path: str, *headers: str) -> bytes:
    lines = [
        f"GET {path} HTTP/1.1",
        "Host: 127.0.0.1",
        "Upgrade: websocket",
        "Connection: Upgrade",
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
        "Sec-WebSocket-Version: 13",
        f"Sec-WebSocket-Protocol: {NB_WS_SUBPROTOCOL}",
        *headers,
    ]
    return ("\r\n".join(lines) + "\r\n\r\n").encode("ascii")


async def test_nb_pro_32_metrics_snapshot_keys_follow_d22_catalog(
    tmp_path: Path, pki: PkiMaterial, caplog: pytest.LogCaptureFixture
) -> None:
    """T-NB-PRO-32: after exercising every listener family (tcp, TLS, ws, proxied ws) — RPC successes and errors,
    each counted auth-failure reason, unknown/unmatched frames, a flood close, an epoch resync, client lag, TLS / WS
    upgrade / proxy rejections and ``admission_closed`` on both pools — every ``metrics_snapshot()`` key is a D22
    name (or a documented label-free transport counter) with exactly the D22 labels, in catalog order, and label
    values from the finite enumerations / configured strategies; the code catalog matches D22."""
    assert {n: tuple(spec) for n, spec in D22.items()} == dict(METRIC_CATALOG) | {
        n: tuple(D22[n]) for n in ("nb_tls_handshake_fail_total", "nb_ws_upgrade_fail_total", "nb_proxy_reject_total")
    }
    proxy_secret = secret_for("edge-proxy")
    listeners = [
        {"url": "tcp://127.0.0.1:0"},
        {
            "url": "tls://127.0.0.1:0",
            "exposure": "lan",
            "tls": {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key)},
        },
        {"url": "ws://127.0.0.1:0/qgw"},
        {
            "url": "ws://127.0.0.1:0/edge",
            "exposure": "wan",
            "proxy": {"trusted": ["127.0.0.1/32"], "secret": proxy_secret},
        },
    ]
    strategies = {SID: {}, "beta1": {}, "gamma1": {}, "eps1": {}}
    async with NbHarness(tmp_path, strategies=strategies, listeners=listeners, northbound=NO_BAN) as h:
        tcp, tls_url, ws_url, edge_url = (h.url(i) for i in range(4))
        ca = TlsClientSettings(ca_file=str(pki.ca_cert))
        a = await h.connect(SID, last_seq_map={STOCK: 3}, seq_epoch="")
        assert (await a.rpc("sys.ping")).e is None
        assert_error(await a.rpc("no.such.method"), "E_METHOD_NOT_FOUND")
        assert_error(await a.rpc("get_order", {"order_uid": "x"}), "E_INVALID_PARAM")
        assert (await place(a, "m-1")).e is None
        a.send_env("zzz", p={})
        a.send_env("rpc_resp", id=4242, p={})
        a.send_hb({STOCK: 0})
        assert (await a.rpc("sys.ping")).e is None
        await h.connect("beta1", listener=1, tls=ca)
        await h.connect("gamma1", listener=2)
        flood = await h.connect("eps1")
        for _ in range(250):
            flood.send_env("zzz", p={})
        await flood.wait_closed()

        bad = [await h.connect(SID, handshake=False) for _ in range(5)]
        bad[0].send_hello(SID, "wrong-" + h.secret(SID)[6:])
        bad[1].send_hello("nobody", secret_for("nobody"))
        bad[2].send_raw(b"{not json")
        bad[3].send_raw(bad[3].hello_frame(bad[3].build_hello(SID, h.secret(SID)), v=2))
        await h.wait_until(lambda: sum(v for k, v in h.metrics().items() if k.startswith("nb_auth_fail")) == 4)
        h.advance_steps(6000, 500)
        for cli in bad:
            await cli.wait_closed()

        assert (await _raw_exchange(tls_url, b"GET / HTTP/1.0\r\n\r\n")) == b""
        assert (await _raw_exchange(ws_url, _upgrade_request("/nope"))).startswith(b"HTTP/1.1 404")
        assert (await _raw_exchange(edge_url, _upgrade_request("/edge"))).startswith(b"HTTP/1.1 403")
        xff_missing = _upgrade_request("/edge", f"X-QGW-Proxy-Secret: {proxy_secret}")
        assert (await _raw_exchange(edge_url, xff_missing)).startswith(b"HTTP/1.1 400")
        pre_remote = h.client(1, tls=ca)
        await pre_remote.connect()
        pre_local = await h.connect(SID, listener=2, handshake=False)
        await h.wait_until(lambda: h.metric("nb_tls_handshake_fail_total{kind=ssl_error}") == 1)

        h.handle.begin_shutdown()
        for url in (tcp, tls_url):
            assert await _raw_exchange(url, b"\x00\x00\x00\x02{}") == b""
        await h.wait_until(lambda: h.metric("nb_conn_rejected_total{pool=remote,reason=admission_closed}") == 1)

        snap = h.metrics()
        names = _check_metric_keys(snap, frozenset(strategies))
        expected = {
            "nb_sessions_active{pool=local}": 2.0,
            "nb_sessions_active{pool=remote}": 1.0,
            "nb_preauth_active{pool=local}": 1.0,
            "nb_preauth_active{pool=remote}": 1.0,
            "nb_conn_rejected_total{pool=local,reason=admission_closed}": 1.0,
            "nb_conn_rejected_total{pool=remote,reason=admission_closed}": 1.0,
            "nb_rpc_total{method=sys.ping,code=OK}": 2.0,
            "nb_rpc_total{method=_unknown,code=E_METHOD_NOT_FOUND}": 1.0,
            "nb_rpc_total{method=get_order,code=E_INVALID_PARAM}": 1.0,
            "nb_rpc_total{method=place_order,code=OK}": 1.0,
            "nb_unknown_msg_total": 202.0,  # 1 + 201 (the flood session is closed at the 201st frame)
            "nb_unmatched_rpc_resp_total": 1.0,
            "nb_flood_close_total{kind=misc_frames}": 1.0,
            "nb_gap_resync_total{kind=epoch}": 1.0,
            "nb_tls_handshake_fail_total{kind=ssl_error}": 1.0,
            "nb_ws_upgrade_fail_total{status=404}": 1.0,
            "nb_ws_upgrade_fail_total{status=403}": 1.0,
            "nb_ws_upgrade_fail_total{status=400}": 1.0,
            "nb_proxy_reject_total{reason=secret}": 1.0,
            "nb_proxy_reject_total{reason=xff_missing}": 1.0,
            "nb_lan_wildcard_listener": 0.0,
            "nb_lan_public_listener": 0.0,
        }
        assert {k: snap.get(k) for k in expected} == expected
        for reason in ("proof", "unknown", "bad_frame", "version", "timeout"):
            assert snap[f"nb_auth_fail_total{{reason={reason}}}"] == 1.0, reason
        assert snap["nb_client_lag_events{strategy=alpha1}"] >= 0.0 and snap["nb_events_sent_total"] >= 1.0
        assert {"nb_rpc_latency_us_p50{method=sys.ping}", "nb_rpc_latency_us_p99{method=place_order}"} <= set(snap)
        assert "nb_quotes_coalesced_total" in snap and "nb_rpc_latency_us_p50" in names
        assert not any("_unknown" in k for k in snap if k.startswith("nb_rpc_latency"))
        for cli in (pre_remote, pre_local):
            cli.close()

    # exposure: lan gauges and startup WARNINGs follow the explicit D6 private/local allow-list (never
    # ipaddress.is_global): a wildcard and documentation/global addresses warn, private/local ones do not. The
    # listeners really start (the factory binds loopback instead of the configured host, so any host can be tested).
    tls_lan = {"cert_file": str(pki.server_a_cert), "key_file": str(pki.server_a_key)}
    hosts = {
        "0.0.0.0": "wildcard",
        "[::]": "wildcard",
        "203.0.113.10": "public",
        "[2001:db8::1]": "public",
        "10.8.0.5": None,
        "100.64.0.1": None,
        "169.254.1.1": None,
        "172.16.5.4": None,
        "192.168.1.10": None,
        "127.0.0.1": None,
        "[fc00::1]": None,
        "[fe80::1]": None,
    }
    lan_listeners = [{"url": f"tls://{host}:0", "exposure": "lan", "tls": tls_lan} for host in hosts]

    def loopback_factory(url: str, *a: Any, **kw: Any) -> Any:
        return registry.create_server(re.sub(r"^tls://(\[[^\]]+\]|[^:/]+):", "tls://127.0.0.1:", url), *a, **kw)

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="qmt_gateway.northbound.hub"):
        lan_dir = tmp_path / "lan"
        lan_dir.mkdir()
        async with NbHarness(lan_dir, listeners=lan_listeners, server_factory=loopback_factory) as h:
            snap = h.metrics()
            assert snap["nb_lan_wildcard_listener"] == 2.0 and snap["nb_lan_public_listener"] == 2.0
    warned = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    for host, cls in hosts.items():
        hits = [m for m in warned if f"tls://{host}:0 " in m]
        assert len(hits) == (0 if cls is None else 1), (host, warned)
        if cls == "wildcard":
            assert "wildcard" in hits[0]
        elif cls == "public":
            assert "outside the private/local networks" in hits[0]


# ============================================================================================== stop fence


def _orders(svc: GatewayService) -> int:
    return int(svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0])


def _cancel_rows(svc: GatewayService) -> int:
    return int(svc._app.db.conn.execute("SELECT COUNT(*) FROM cancel_requests").fetchone()[0])


async def test_nb_pro_42_begin_shutdown_busy_rpcs_disarmed_timers_no_offline(tmp_path: Path) -> None:
    """T-NB-PRO-42: after ``begin_shutdown()`` (idempotent) every new ``rpc_req`` — trading, priority, query and
    unknown methods alike — gets ``E_BUSY{stopping}`` and is not executed (no order, no cancel, no Agent request);
    an RPC already executing completes normally; new connections are refused ``admission_closed``; the grace timer
    armed before the fence is disarmed and its deadline passes without a decision; later closes (with and without
    ``cancel_on_disconnect``) arm nothing and raise no ``STRATEGY_OFFLINE``."""
    strategies = {SID: DSC, "beta1": DSC, "gamma1": {}}
    async with NbHarness(tmp_path, strategies=strategies) as h:
        assert h.agent is not None
        script = AgentScript(h.agent)
        script.hold("get_market_data")
        pol = h.hub.policy
        a = await h.connect(SID)
        b = await h.connect("beta1")
        g = await h.connect("gamma1")
        for cli, cid in ((a, "a-open"), (b, "b-open")):
            assert (await place(cli, cid)).e is None
        await h.wait_until(lambda: script.calls("place_order") == 2)
        b.close()
        await h.wait_until(lambda: pol.deadline("beta1") is not None)
        b_deadline = pol.deadline("beta1")
        assert b_deadline is not None
        inflight = a.send_rpc("get_market_data", {"symbols": ["600000.SH"], "period": "1d", "count": 1})
        await h.wait_until(lambda: script.outstanding() == 1)
        uid = h.svc._app.db.conn.execute("SELECT order_uid FROM orders LIMIT 1").fetchone()[0]
        orders, cancels, agent_reqs = _orders(h.svc), _cancel_rows(h.svc), len(h.agent.rpc_reqs)

        h.handle.begin_shutdown()
        h.handle.begin_shutdown()
        assert h.hub.stopping and pol.stopping and pol.deadline("beta1") is None and pol.state("beta1") == "idle"
        requests: list[tuple[str, dict[str, Any]]] = [
            ("place_order", order_params("a-late")),
            ("cancel_all", {"account_id": STOCK}),
            ("cancel_order", {"account_id": STOCK, "order_uid": uid, "client_cancel_id": "cc-late"}),
            ("sys.ping", {}),
            ("query_orders", {"account_id": STOCK}),
            ("no.such.method", {}),
        ]
        for method, params in requests:
            assert_error(await a.rpc(method, params), E_BUSY, {"reason": "stopping"})
        assert h.metric("nb_rpc_total{method=place_order,code=E_BUSY}") == 1
        assert h.metric("nb_rpc_total{method=_unknown,code=E_BUSY}") == 1
        assert script.release("get_market_data") == 1
        done = await a.recv_until("rpc_resp", pred=lambda f: f.id == inflight)
        assert done.e is None and "600000.SH" in done.p["data"]

        late = h.client()
        await late.connect(wait_challenge=False)
        await late.wait_closed()
        assert late.frames == []
        assert h.metric("nb_conn_rejected_total{pool=local,reason=admission_closed}") == 1

        a.close()
        g.close()
        await h.wait_until(lambda: h.hub.active == {})
        h.clock.set_mono(b_deadline + 5.0)
        h.tick()
        h.advance_steps(2000)
        assert [t.strategy_id for t in pol.armed] == ["beta1"]
        assert not pol.decisions and not pol.history
        assert (_orders(h.svc), _cancel_rows(h.svc), len(h.agent.rpc_reqs)) == (orders, cancels, agent_reqs)
        assert _alerts(h.svc, "STRATEGY_OFFLINE", "STRATEGY_DISCONNECT_CANCEL") == []


_NOISE = string.ascii_letters + string.digits + string.punctuation + ' {}=,"\\\t\u00e9\u4e2d\U0001f642\u0000'
_HS_WORKERS = 8


def _noise(rng: random.Random, lo: int = 1, hi: int = 80, alphabet: str = _NOISE) -> str:
    return "".join(rng.choice(alphabet) for _ in range(rng.randint(lo, hi)))


def _agent_error(codes: list[str]) -> Callable[[ScriptedAgent, int, dict[str, Any]], None]:
    """``get_market_data`` handler answering each request with the next scripted Agent error code."""

    def handler(agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        code = codes.pop(0)
        agent.send_raw(
            encode_envelope(t=MSG_RPC_RESP, ts_us=1, codec=CODEC_JSON, id=rid, e=ErrorBody(code=code, msg=code))
        )

    return handler


async def test_nb_pro_43_metric_keys_do_not_grow_under_random_input(tmp_path: Path) -> None:
    """T-NB-PRO-43: once every finite request shape was seen, 1000 random unknown ``m`` strings, 1000 requests on
    random error paths (random non-object params for any method, trade methods without ``can_trade``, random
    in-pattern account ids, random Agent error codes — known and unknown) and 1000 handshakes with random
    ``hello.sdk`` strings (valid and invalid) leave the ``metrics_snapshot()`` key set unchanged; ``method`` labels
    are only method-table names and ``_unknown``; client strings never appear in a key."""
    rng = random.Random(0x5EED43)
    hs = [f"hs{i}" for i in range(_HS_WORKERS)]
    strategies: dict[str, dict[str, Any]] = {SID: {}, "ro1": {"can_trade": False}} | {sid: {} for sid in hs}
    local = {"max_total_connections": 64, "max_preauth_connections": 32, "max_connections_per_source": 32}
    northbound = {**NO_BAN, "limits": {"local": local}}
    kinds: list[Any] = [7, "text", [1, 2], True, None]
    trade = sorted(m for m, spec in NB_METHODS.items() if spec.category == "trade")
    scoped = sorted(m for m, spec in NB_METHODS.items() if "account_id" in spec.params.__struct_fields__)
    known = sorted(ERROR_CODE_NUMBERS)
    agent_codes: list[str] = []
    seen_strings: list[str] = []
    outcomes: dict[str, int] = {"ack": 0, "rejected": 0}
    async with NbHarness(tmp_path, strategies=strategies, northbound=northbound) as h:
        assert h.agent is not None
        AgentScript(h.agent)
        h.agent.handlers["get_market_data"] = _agent_error(agent_codes)
        a = await h.connect(SID)
        ro = await h.connect("ro1")
        md = {"symbols": ["600000.SH"], "period": "1d", "count": 1}

        def shape(t: str, choice: Any, random_content: bool) -> tuple[NbTestClient, str, Any]:
            if t == "params":
                method, kind = choice
                value = kind
                if random_content and isinstance(kind, str):
                    value = _noise(rng)
                elif random_content and isinstance(kind, list):
                    value = [_noise(rng, 1, 8) for _ in range(rng.randint(0, 4))]
                elif random_content and isinstance(kind, int) and not isinstance(kind, bool):
                    value = rng.randint(-(2**53), 2**53)
                return a, method, value
            if t == "forbidden":
                cid = _noise(rng, 1, 32) if random_content else "c-warm"
                return ro, choice, order_params(cid)
            if t == "scope":
                acc = _noise(rng, 1, 32, string.ascii_lowercase + string.digits + "_") if random_content else "zz"
                return a, choice, {"account_id": acc}
            code = choice if choice != "unknown" else "E_" + _noise(rng, 1, 24, string.ascii_uppercase + "_")
            agent_codes.append(code)
            return a, "get_market_data", md

        combos: list[tuple[str, Any]] = (
            [("params", (m, k)) for m in sorted(NB_METHODS) for k in kinds]
            + [("forbidden", m) for m in trade]
            + [("scope", m) for m in scoped]
            + [("agent", c) for c in [*known, "unknown"]]
        )

        async def run(batch: list[tuple[NbTestClient, str, Any]]) -> None:
            for cli in (a, ro):
                cli.send_hb()  # keeps both sessions alive while the FakeClock moves
            h.advance(500)  # refill the per-session token buckets between batches
            replies = await asyncio.gather(*(cli.rpc(m, p, timeout=5.0) for cli, m, p in batch))
            limited = [f.e for f in replies if f.e is not None and f.e["code"] == E_BUSY]
            assert all((e.get("data") or {}).get("reason") == "agent_busy" for e in limited), limited

        async def batches(items: list[tuple[NbTestClient, str, Any]], size: int = 50) -> None:
            for i in range(0, len(items), size):
                await run(items[i : i + size])

        async def handshakes(n: int, sdks: Callable[[], str]) -> None:
            async def worker(sid: str, count: int) -> None:
                for _ in range(count):
                    sdk = sdks()
                    seen_strings.append(sdk)
                    cli = h.client()
                    await cli.connect()
                    inst = f"i-{rng.getrandbits(48):x}"
                    if re.fullmatch(r"[ -~]{0,64}", sdk):
                        await cli.handshake(sid, h.secret(sid), sdk=sdk, client_instance_id=inst)
                        outcomes["ack"] += 1
                    else:  # rejected as a counted structural failure; the delayed auth_fail is not awaited
                        cli.send_hello(sid, h.secret(sid), sdk=sdk, client_instance_id=inst)
                        await h.wait_state(cli, NbState.PREAUTH_FAIL_DELAY)
                        outcomes["rejected"] += 1
                    cli.close()
                    while sid in h.hub.active or any(s.strategy_id == sid for s in h.hub.sessions()):
                        await asyncio.sleep(0.001)

            await asyncio.gather(*(worker(sid, n // len(hs)) for sid in hs))

        # warm-up: every finite shape once (and one valid + one invalid sdk) — the key set is now complete
        await batches([shape(t, c, False) for t, c in combos])
        await batches([(a, "warm.unknown", {})])
        warm_sdks = iter(["qgw-sdk/1.0", "\u00e9" * 3] * _HS_WORKERS)
        await handshakes(2 * _HS_WORKERS, lambda: next(warm_sdks))
        keys0 = set(h.metrics())

        unknown = []
        for _ in range(1000):
            m = _noise(rng)
            while m in NB_METHODS:
                m = _noise(rng)
            seen_strings.append(m)
            unknown.append((a, m, {"x": _noise(rng, 0, 16)}))
        await batches(unknown)
        await batches([shape(*rng.choice(combos), True) for _ in range(1000)])
        await handshakes(
            1000,
            lambda: _noise(rng, 0, 64, string.printable[:95]) if rng.random() < 0.9 else _noise(rng, 65, 80),
        )

        snap = h.metrics()
        assert sum(outcomes.values()) == 1000 + 2 * _HS_WORKERS and outcomes["rejected"] >= 50 + _HS_WORKERS
        assert set(snap) == keys0, sorted(set(snap) ^ keys0)
        _check_metric_keys(snap, frozenset(strategies))
        labels = {k.split("method=", 1)[1].split(",")[0].rstrip("}") for k in snap if "method=" in k}
        assert labels <= METHOD_LABELS and "_unknown" in labels
        assert snap["nb_rpc_total{method=_unknown,code=E_METHOD_NOT_FOUND}"] == 1001.0
        assert not agent_codes
        long_strings = {x for x in seen_strings if len(x) >= 6}
        assert not [k for k in snap for x in long_strings if x in k]
        assert not a.closed and not ro.closed
