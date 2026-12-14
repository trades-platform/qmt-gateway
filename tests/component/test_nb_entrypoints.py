"""Process entries with the northbound layer (design D20/D22, tasks §19.2, doc §20.10): ``qmt-gateway-web`` token
uniqueness before any listener, reverse cleanup after a failed Web start, and the stop fence during a slow Web drain
(T-NB-PRO-33, T-NB-PRO-34, T-NB-PRO-44).
"""

from __future__ import annotations

import asyncio
import os
import signal
import socket
import sys
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
import yaml

import qmt_gateway.__main__ as gw_main
from qmt_gateway.clock import FakeClock
from qmt_gateway.config import GatewayConfig
from qmt_gateway.constants import E_BUSY, E_SESSION_CLOSED
from qmt_gateway.northbound import runtime
from qmt_gateway.northbound.runtime import NorthboundHandle
from qmt_gateway.service import GatewayService
from qmt_gateway.web import __main__ as web_main
from tests.helpers.nb_client import NbTestClient
from tests.helpers.nb_harness import CREDIT, STOCK, build_config, config_yaml, run_python, secret_for
from tests.helpers.nb_rpc_kit import AgentScript, assert_error, order_params, place
from tests.helpers.scripted_agent import TOK_A, ScriptedAgent, connect_ready_agent, wait_until

if sys.platform != "win32":
    import fcntl

WEB_TOKEN = secret_for("workbench-token")
PROXY_SECRET = secret_for("edge-proxy")
DSC: dict[str, Any] = {"cancel_on_disconnect": True, "disconnect_grace_ms": 1000}


def _config_file(tmp_path: Path) -> Path:
    """Gateway YAML with one strategy and a same-host proxy listener (its secret is a configured credential)."""
    tree: dict[str, Any] = {
        "node_id": "1",
        "database": {"path": (tmp_path / "gw.db").as_posix()},
        "agent_listen": {"endpoints": ["tcp://127.0.0.1:0"]},
        "agents": {"htsc-01": {"provider": "htsc", "auth_token": TOK_A}},
        "accounts": {
            STOCK: {"agent_id": "htsc-01", "broker_account_id": "8880001", "account_type": "STOCK"},
            CREDIT: {"agent_id": "htsc-01", "broker_account_id": "8880002", "account_type": "CREDIT"},
        },
        "northbound": {
            "listeners": [
                {"url": "tcp://127.0.0.1:0"},
                {
                    "url": "ws://127.0.0.1:0/qgw",
                    "exposure": "wan",
                    "proxy": {"trusted": ["127.0.0.1/32"], "secret": PROXY_SECRET},
                },
            ]
        },
        "strategies": {"alpha1": {"secret": secret_for("alpha1"), "allowed_accounts": [STOCK], "can_trade": True}},
    }
    path = tmp_path / "gateway.yaml"
    path.write_text(yaml.safe_dump(tree, sort_keys=False), encoding="utf-8")
    return path


def _refused(url: str) -> bool:
    host, _, port = url.split("://", 1)[1].rpartition(":")
    try:
        socket.create_connection((host.strip("[]"), int(port.split("/", 1)[0])), timeout=1.0).close()
    except OSError:
        return True
    return False


def _fake_web_module(serve_web: Callable[..., Any]) -> types.ModuleType:
    mod = types.ModuleType("qmt_gateway.web.server")
    mod.serve_web = serve_web  # type: ignore[attr-defined]
    mod.WebHandle = object  # type: ignore[attr-defined]
    return mod


# ============================================================================================== T-NB-PRO-33


def test_nb_pro_33_web_token_equal_to_a_secret_exits_2_without_listener(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """T-NB-PRO-33: ``QGW_WEB_TOKEN`` equal to a strategy secret, the proxy secret or an Agent token → exit code 2
    before the service, the northbound layer or the Web server starts anything; stderr names the rule, never the
    credential. Positive control: a distinct token passes the check, the service start is the first step and its
    failure is reported as one sanitized line with exit code 1."""
    path = _config_file(tmp_path)
    started: list[str] = []

    class Sentinel(Exception):
        pass

    async def fake_service_start(cfg: GatewayConfig, **_kw: Any) -> GatewayService:
        started.append("service")
        raise Sentinel

    async def fake_start_northbound(*_a: Any, **_kw: Any) -> None:
        started.append("northbound")

    async def fake_serve_web(*_a: Any, **_kw: Any) -> None:
        started.append("web")

    monkeypatch.setattr(GatewayService, "start", fake_service_start)
    monkeypatch.setattr(runtime, "start_northbound", fake_start_northbound)
    monkeypatch.setitem(sys.modules, "qmt_gateway.web.server", _fake_web_module(fake_serve_web))
    monkeypatch.setattr(gw_main, "install_process_log_redaction", lambda *_a, **_kw: None)
    monkeypatch.setattr(web_main, "configure_event_loop_policy", lambda *_a, **_kw: None)
    monkeypatch.setattr(web_main, "install_shutdown_signals", lambda *_a: started.append("signals"))
    for token in (secret_for("alpha1"), PROXY_SECRET, TOK_A):
        monkeypatch.setenv("QGW_WEB_TOKEN", token)
        assert web_main.main(["-c", str(path), "--port", "0"]) == 2
        out = capsys.readouterr()
        assert out.err.strip() == "环境变量 QGW_WEB_TOKEN 不得与任何 Agent/策略/代理口令相同"
        assert token not in out.err + out.out
        assert started == []

    monkeypatch.setenv("QGW_WEB_TOKEN", WEB_TOKEN)
    assert web_main.main(["-c", str(path), "--port", "0"]) == 1
    assert capsys.readouterr().err == "qmt-gateway-web: startup failed (Sentinel)\n"
    assert started == ["signals", "service"]


# ============================================================================================== T-NB-PRO-34


async def test_nb_pro_34_web_port_busy_stops_northbound_then_service(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-PRO-34: the Workbench port is taken → after the service and the northbound layer started, ``_run``
    fails; the northbound layer is stopped first (all its listeners still up until then), the service afterwards;
    no northbound or Agent listener remains and (POSIX) the UDS socket file is gone with its lock released; ``_run``
    re-raises the original error. The real ``qmt-gateway-web`` process (subprocess) exits 1 with the sanitized line
    ``qmt-gateway-web: startup failed (RuntimeError)`` last on stderr, no traceback, no credential, and also removes
    its UDS socket file."""
    pytest.importorskip("uvicorn")
    listeners: list[dict[str, Any]] = [{"url": "tcp://127.0.0.1:0"}]
    sock_path: Path | None = None
    if sys.platform != "win32":
        udir = tmp_path / "u"
        udir.mkdir(mode=0o700)
        sock_path = udir / "nb.sock"
        listeners.append({"url": f"unix://{sock_path}"})
    cfg = build_config(tmp_path / "w.db", listeners=listeners)
    busy = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    busy.bind(("127.0.0.1", 0))
    busy.listen(1)
    order: list[tuple[str, bool]] = []
    seen: dict[str, Any] = {}
    real_nb_stop, real_svc_stop = NorthboundHandle.stop, GatewayService.stop

    async def nb_stop(self: NorthboundHandle, grace_s: float = 2.0) -> None:
        seen["nb"] = list(self.bound_addresses)
        seen["svc"] = list(self.hub.service.bound_addresses)
        order.append(("nb.stop", not any(_refused(u) for u in seen["nb"] if not u.startswith("unix:"))))
        await real_nb_stop(self, grace_s)

    async def svc_stop(self: GatewayService, *a: Any, **kw: Any) -> None:
        tcp = [u for u in seen.get("nb", ["tcp://127.0.0.1:1"]) if not u.startswith("unix:")]
        order.append(("svc.stop", all(_refused(u) for u in tcp)))
        await real_svc_stop(self, *a, **kw)

    monkeypatch.setattr(NorthboundHandle, "stop", nb_stop)
    monkeypatch.setattr(GatewayService, "stop", svc_stop)
    monkeypatch.setattr(web_main, "install_shutdown_signals", lambda *_a: None)
    sanitized = "qmt-gateway-web: startup failed (RuntimeError)"
    try:
        with pytest.raises(RuntimeError, match="failed to start"):  # embedded callers get the original error
            await web_main._run(cfg, host="127.0.0.1", port=busy.getsockname()[1], token=WEB_TOKEN, static_dir=None)

        entry_listeners: list[dict[str, Any]] = [{"url": "tcp://127.0.0.1:0"}]
        entry_sock: Path | None = None
        if sock_path is not None:
            edir = tmp_path / "e"
            edir.mkdir(mode=0o700)
            entry_sock = edir / "nb.sock"
            entry_listeners.append({"url": f"unix://{entry_sock}"})
        cfg_file = tmp_path / "entry.yaml"
        cfg_file.write_text(config_yaml(tmp_path / "e.db", listeners=entry_listeners), encoding="utf-8")
        args = ("-m", "qmt_gateway.web", "-c", str(cfg_file), "--port", str(busy.getsockname()[1]))
        proc = await run_python(*args, env={"QGW_WEB_TOKEN": WEB_TOKEN})
    finally:
        busy.close()
    err = proc.stderr
    assert proc.returncode == 1 and err.endswith(sanitized + "\n"), (proc.returncode, err)
    assert "Traceback" not in err and "RuntimeError(" not in err and "SystemExit" not in err, err
    assert not [x for x in (WEB_TOKEN, secret_for("alpha1"), TOK_A) if x in err + proc.stdout]
    if entry_sock is not None:
        assert not entry_sock.exists()
    assert order == [("nb.stop", True), ("svc.stop", True)]
    assert all(_refused(u) for u in seen["nb"] + seen["svc"] if not u.startswith("unix:"))
    assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("nb-")]
    if sock_path is not None:
        assert not sock_path.exists()
        assert sorted(p.name for p in sock_path.parent.iterdir()) == ["nb.sock.lock"]
        fd = os.open(f"{sock_path}.lock", os.O_RDWR)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)  # released by the stopped listener
        finally:
            os.close(fd)


# ============================================================================================== T-NB-PRO-44


async def test_nb_pro_44_sigterm_during_slow_web_drain_cancels_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-PRO-44: ``qmt-gateway-web`` gets SIGTERM (SIGINT on Windows) and ``web.stop()`` drains for 3 s
    (FakeClock, 100 ms ticks): the stop fence ran in the signal callback before the drain; during it a
    ``cancel_on_disconnect`` strategy disconnects, another strategy's pre-existing disconnect grace expires and a
    default strategy disconnects — nothing is cancelled, no ``STRATEGY_OFFLINE``/``STRATEGY_DISCONNECT_CANCEL``; a
    new ``rpc_req`` during the drain gets ``E_BUSY{stopping}`` and is not executed. Afterwards the order is
    ``web.stop`` → ``nb.stop`` (``bye{server_stop}``) → ``svc.stop``."""
    clock = FakeClock()
    strategies = {"alpha1": DSC, "beta1": DSC, "gamma1": {}, "delta1": {}}
    cfg = build_config(tmp_path / "w.db", strategies=strategies)
    real_start, real_nb_start = GatewayService.start, runtime.start_northbound
    real_nb_stop, real_svc_stop = NorthboundHandle.stop, GatewayService.stop
    real_fence = NorthboundHandle.begin_shutdown
    st: dict[str, Any] = {}
    steps: list[str] = []
    web_up = asyncio.Event()

    async def svc_start(cfg_: GatewayConfig, **_kw: Any) -> GatewayService:
        svc = await real_start(cfg_, clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False)
        st["svc"] = svc
        st["agent"] = await connect_ready_agent(svc)
        return svc

    async def nb_start(svc: GatewayService, cfg_: GatewayConfig, **_kw: Any) -> NorthboundHandle | None:
        st["nb"] = await real_nb_start(svc, cfg_, run_ticker=False)
        return st["nb"]

    async def nb_stop(self: NorthboundHandle, grace_s: float = 2.0) -> None:
        steps.append("nb.stop")
        await real_nb_stop(self, grace_s)

    def fence(self: NorthboundHandle) -> None:
        # The signal callback runs outside any task; the entry's own calls run inside the `_run` task.
        steps.append("fence:callback" if asyncio.current_task() is None else "fence:task")
        real_fence(self)

    async def svc_stop(self: GatewayService, *a: Any, **kw: Any) -> None:
        steps.append("svc.stop")
        conn = self._app.db.conn
        st["final"] = (
            conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0],
            conn.execute("SELECT COUNT(*) FROM cancel_requests").fetchone()[0],
            {a.code for a in self._app.alerts.recent(1000)},
        )
        await real_svc_stop(self, *a, **kw)

    class SlowWeb:
        host, port = "127.0.0.1", 0

        async def stop(self) -> None:
            steps.append("web.stop")
            await drain()

    async def serve_web(*_a: Any, **_kw: Any) -> SlowWeb:
        web_up.set()
        return SlowWeb()

    monkeypatch.setattr(GatewayService, "start", svc_start)
    monkeypatch.setattr(GatewayService, "stop", svc_stop)
    monkeypatch.setattr(runtime, "start_northbound", nb_start)
    monkeypatch.setattr(NorthboundHandle, "stop", nb_stop)
    monkeypatch.setattr(NorthboundHandle, "begin_shutdown", fence)
    monkeypatch.setitem(sys.modules, "qmt_gateway.web.server", _fake_web_module(serve_web))
    clients: list[NbTestClient] = []

    async def connect(sid: str) -> NbTestClient:
        cli = NbTestClient(st["nb"].bound_addresses[0])
        clients.append(cli)
        await cli.connect()
        await cli.handshake(sid, secret_for(sid))
        return cli

    async def drain() -> None:
        nb: NorthboundHandle = st["nb"]
        hub = nb.hub
        st["fenced_before_drain"] = hub.stopping and hub.policy.stopping
        st["beta_timer_at_drain"] = hub.policy.deadline("beta1")
        a, g, d = st["a"], st["g"], st["d"]
        a.close()
        g.close()
        await wait_until(lambda: not {"alpha1", "gamma1"} & set(hub.active))
        st["busy"] = await d.rpc("place_order", order_params("d-late"))
        for _ in range(30):  # 3 s of draining
            clock.advance(0.1)
            nb.tick()
            await asyncio.sleep(0)
        st["armed"] = [t.strategy_id for t in hub.policy.armed]
        st["decisions"] = list(hub.policy.decisions)

    run = asyncio.create_task(web_main._run(cfg, host="127.0.0.1", port=0, token=WEB_TOKEN, static_dir=None))
    try:
        await asyncio.wait_for(web_up.wait(), 5.0)
        svc: GatewayService = st["svc"]
        agent: ScriptedAgent = st["agent"]
        script = AgentScript(agent)
        st["a"] = a = await connect("alpha1")
        b = await connect("beta1")
        st["g"] = await connect("gamma1")
        st["d"] = d = await connect("delta1")
        for cli, cid in ((a, "a-open"), (b, "b-open")):
            assert (await place(cli, cid)).e is None
        await wait_until(lambda: script.calls("place_order") == 2)
        b.close()
        await wait_until(lambda: st["nb"].hub.policy.deadline("beta1") is not None)
        orders = svc._app.db.conn.execute("SELECT COUNT(*) FROM orders").fetchone()[0]

        signal.raise_signal(signal.SIGTERM if sys.platform != "win32" else signal.SIGINT)
        await asyncio.wait_for(run, 10.0)
    finally:
        if not run.done():
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)
        for cli in clients:
            cli.close()
        if "agent" in st:
            st["agent"].close()

    assert steps[0] == "fence:callback"
    assert [x for x in steps if not x.startswith("fence")] == ["web.stop", "nb.stop", "svc.stop"]
    assert st["fenced_before_drain"] is True and st["beta_timer_at_drain"] is None
    assert_error(st["busy"], E_BUSY, {"reason": "stopping"})
    assert st["armed"] == ["beta1"] and st["decisions"] == []
    last = d.frames[-1]
    assert (last.t, last.p) == ("bye", {"code": E_SESSION_CLOSED, "reason": "server_stop"})
    assert script.calls("place_order") == 2 and script.calls("cancel_order") == 0
    final_orders, cancel_rows, codes = st["final"]
    assert (final_orders, cancel_rows) == (orders, 0)
    assert not codes & {"STRATEGY_OFFLINE", "STRATEGY_DISCONNECT_CANCEL"}


# ============================================================================================== T-NB-ZMQ-20


def test_nb_zmq_20_windows_event_loop_policy_selection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """T-NB-ZMQ-20: on win32, ZMQ endpoints select Selector policy while non-ZMQ keeps default; Linux uses uvloop."""
    import msgspec

    from qmt_gateway.config import NbQuoteChannelConfig

    policies_set: list[Any] = []
    fake_selector_policy = type("FakeSelectorPolicy", (), {})
    monkeypatch.setattr(asyncio, "set_event_loop_policy", lambda p: policies_set.append(p))
    monkeypatch.setattr(asyncio, "WindowsSelectorEventLoopPolicy", fake_selector_policy, raising=False)

    non_zmq_cfg = build_config(tmp_path / "no_zmq.db", listeners=[{"url": "tcp://127.0.0.1:0"}])
    zmq_listener_cfg = build_config(tmp_path / "zmq1.db", listeners=[{"url": "zmq+tcp://127.0.0.1:0"}])
    base_qch_cfg = build_config(tmp_path / "zmq2.db", listeners=[{"url": "tcp://127.0.0.1:0"}])
    assert base_qch_cfg.northbound is not None
    zmq_qch_cfg = msgspec.structs.replace(
        base_qch_cfg,
        northbound=msgspec.structs.replace(
            base_qch_cfg.northbound,
            quote_channel=NbQuoteChannelConfig(url="zmqpub+tcp://127.0.0.1:0"),
        ),
    )

    monkeypatch.setattr(sys, "platform", "win32")
    gw_main.configure_event_loop_policy(non_zmq_cfg)
    assert policies_set == []
    gw_main.configure_event_loop_policy(zmq_listener_cfg)
    assert len(policies_set) == 1 and isinstance(policies_set[0], fake_selector_policy)
    gw_main.configure_event_loop_policy(zmq_qch_cfg)
    assert len(policies_set) == 2 and isinstance(policies_set[1], fake_selector_policy)

    # Non-win32 tries uvloop when available.
    policies_set.clear()
    monkeypatch.setattr(sys, "platform", "linux")
    fake_uvloop = types.ModuleType("uvloop")
    fake_uvloop.EventLoopPolicy = lambda: "uvloop-policy"  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "uvloop", fake_uvloop)
    gw_main.configure_event_loop_policy(non_zmq_cfg)
    assert policies_set == ["uvloop-policy"]

    # Both gateway and workbench entrypoints pass cfg to configure_event_loop_policy.
    seen_cfgs: list[Any] = []
    cfg_path = _config_file(tmp_path)
    monkeypatch.setattr(gw_main, "configure_event_loop_policy", lambda c=None: seen_cfgs.append(("gw", c)))
    monkeypatch.setattr(web_main, "configure_event_loop_policy", lambda c=None: seen_cfgs.append(("web", c)))
    monkeypatch.setattr(gw_main.asyncio, "run", lambda coro: (coro.close(), None)[1])
    assert gw_main.main(["-c", str(cfg_path)]) == 0
    monkeypatch.setenv("QGW_WEB_TOKEN", WEB_TOKEN)
    monkeypatch.setitem(sys.modules, "qmt_gateway.web.server", _fake_web_module(lambda *_a, **_kw: None))
    monkeypatch.setattr(web_main.asyncio, "run", lambda coro: (coro.close(), None)[1])
    assert web_main.main(["-c", str(cfg_path), "--port", "0"]) == 0
    assert [tag for tag, _ in seen_cfgs] == ["gw", "web"]
    assert all(isinstance(c, GatewayConfig) for _, c in seen_cfgs)
