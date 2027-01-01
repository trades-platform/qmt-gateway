"""Northbound runtime assembly (design D20, tasks §19.1, doc §20.10): atomic start with reverse rollback, the stop
fence, the ordered stop, the ticker and the metric catalog (T-NB-PRO-28 .. 32, T-NB-PRO-41 .. 43).

Real ``GatewayService`` + loopback listeners; FakeClock with ``run_ticker=False`` wherever time matters, so deadlines,
heartbeats and grace timers only move through explicit ``tick()`` calls.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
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
    NB_ERROR_CODE_NUMBERS,
)
from qmt_gateway.northbound import runtime
from qmt_gateway.northbound.hub import NbListener, NorthboundHub
from qmt_gateway.northbound.rpc import NB_METHODS
from qmt_gateway.northbound.runtime import start_northbound
from qmt_gateway.northbound.session import NbListenerInfo, NbState
from qmt_gateway.service import GatewayService
from qmt_gateway.transport.spi import PeerSession
from tests.helpers.nb_harness import STOCK, NbHarness, build_config, config_yaml, run_python
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, order_params, place
from tests.helpers.scripted_agent import ScriptedAgent, connect_ready_agent
from tests.helpers.transport_kit import assert_closed_by_server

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


async def test_second_bind_failure_closes_first_listener(tmp_path: Path, spy_hub: type[SpyHub]) -> None:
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
            await assert_closed_by_server(early[0])  # closed without a single byte (no challenge)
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


async def test_stop_order_bye_tasks_awaited_no_disconnect_cancel(tmp_path: Path) -> None:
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


# ============================================================================================== metrics (D22)

POOLS = frozenset({"local", "remote"})
KNOWN_CODES = frozenset(ERROR_CODE_NUMBERS) | frozenset(NB_ERROR_CODE_NUMBERS)
METHOD_LABELS = frozenset(NB_METHODS) | {"_unknown"}
CODE_LABELS = KNOWN_CODES | {
    "OK",
    "_other",
    "_closed",
    "_duplicate",
    "_flood",
    "_partial",
    "_rejected",
    "_unsent",
}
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


async def test_metrics_snapshot_keeps_the_catalog_keys_and_sums_over_origins(tmp_path: Path) -> None:
    async with NbHarness(tmp_path) as h:
        cli = await h.connect(SID)
        for _ in range(3):
            assert (await cli.rpc("sys.ping")).e is None
        await cli.rpc("no.such.method", {})
        h.hub.metrics.observe_rpc("sys.ping", "OK", 40_000, origin="strategy", strategy=SID)
        # Mistakes at a call site cost the label, not the session.
        h.hub.metrics.inc("nb_auth_fail_total", reason="brand new")
        h.hub.metrics.inc("nb_not_in_the_catalog")

        snap = h.handle.metrics_snapshot()
        assert snap["nb_rpc_total{method=sys.ping,code=OK}"] == 4
        assert snap["nb_rpc_total{method=_unknown,code=E_METHOD_NOT_FOUND}"] == 1
        assert snap["nb_rpc_latency_us_p50{method=sys.ping}"] == 100
        assert snap["nb_rpc_latency_us_p99{method=sys.ping}"] == 50_000
        assert snap.pop("nb_auth_fail_total{reason=_other}") == 1
        for key in snap:
            m = _KEY_RE.match(key)
            assert m is not None, key
            if m["name"] in TRANSPORT_COUNTERS:
                continue
            labels = dict(part.split("=") for part in m["labels"].split(",")) if m["labels"] else {}
            allowed = D22[m["name"]]
            assert list(labels) == list(allowed), key
            for label, value in labels.items():
                values = allowed[label]
                assert value in (values if values is not None else {SID}), key

        # The collected gauges hold the rest of the catalog, and stop with the hub.
        names = {name for name, _labels in h.svc.telemetry.registry.collect()}
        assert "nb_sessions_active" in names and not {n for n in names if n.startswith("nb_rpc_")}
        await h.handle.stop(0.1)
        assert not [n for n, _labels in h.svc.telemetry.registry.collect() if n.startswith("nb_")]


# ============================================================================================== stop fence


def _orders(svc: GatewayService) -> int:
    return int(svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0])


def _cancel_rows(svc: GatewayService) -> int:
    return int(svc._app.db.conn.execute("SELECT COUNT(*) FROM cancel_requests").fetchone()[0])


async def test_begin_shutdown_busy_rpcs_disarmed_timers_no_offline(tmp_path: Path) -> None:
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


