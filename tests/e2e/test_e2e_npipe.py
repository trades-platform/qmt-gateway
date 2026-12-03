"""E2E over npipe:// (T-NP-14, T-NP-15, gateway_fallback_urls failover): GatewayService <-> named pipe <-> qmt_agent.

Linux injects tests/agent/fake_npfs.py into both the gateway registry and the agent PipeIo seam (same process);
Windows additionally runs every scenario over real kernel pipes, plus the S1/S2 zero-file-I/O sandbox.
"""

from __future__ import annotations

import asyncio
import gc
import itertools
import os
import socket
import sqlite3
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

import qmt_agent
from qmt_agent import AgentRuntime
from qmt_agent.config import AgentConfig
from qmt_agent.mock_backend import MockQmtBackend
from qmt_agent.transport_npipe import set_default_pipe_io
from qmt_gateway.config import load_config_text
from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.enums import AccountReadiness, OrderBiz, OrderState, PriceType
from qmt_gateway.domain.mapping import PlaceOrderCmd
from qmt_gateway.errors import ConfigError
from qmt_gateway import service as service_mod
from qmt_gateway.app import GatewayApp
from qmt_gateway.service import GatewayService
from qmt_gateway.transport import registry
from qmt_gateway.transport.npipe import NpipeClientTransport, NpipeServerTransport
from qmt_gateway.transport.npipe_backend import PipeError
from tests.agent.fake_npfs import FakeAgentPipeIo, FakeNpfs, FakeServerBackend

pytestmark = [pytest.mark.e2e, pytest.mark.npipe]
REPO_ROOT = Path(__file__).resolve().parent.parent.parent
TOK = "e2e_npipe_agent_token_at_least_32_characters_xx"
_SEQ = itertools.count()
BACKENDS = ["fake", "real"] if sys.platform == "win32" else ["fake"]


async def _wait_until(pred: Callable[[], bool], timeout: float = 15.0, interval: float = 0.02) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def _pipe_name(prefix: str) -> str:
    return f"{prefix}-{os.getpid()}-{next(_SEQ)}"


def _free_tcp_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = int(s.getsockname()[1])
    s.close()
    return port


@pytest.fixture(params=BACKENDS)
def npipe_backend(request: pytest.FixtureRequest) -> Iterator[FakeNpfs | None]:
    """Install the fake NPFS into gateway registry + agent PipeIo (fake), or use real pipes (Windows)."""
    if request.param == "real":
        prev_io = set_default_pipe_io(None)
        try:
            yield None
        finally:
            set_default_pipe_io(prev_io)
        return
    npfs = FakeNpfs()
    registry._ensure_builtin_registered()
    prev_srv = registry._SERVERS.get("npipe")
    prev_cli = registry._CLIENTS.get("npipe")
    registry.register_scheme(
        "npipe",
        lambda ep, opts, handler, limiter, clock: NpipeServerTransport(
            ep, opts, handler, limiter=limiter, clock=clock,
            backend_factory=lambda: FakeServerBackend(npfs, error_cls=PipeError),
        ),
        lambda ep, opts, handler, clock: NpipeClientTransport(
            ep, opts, handler, clock=clock, backend_factory=lambda: FakeServerBackend(npfs, error_cls=PipeError)
        ),
    )
    prev_io = set_default_pipe_io(lambda: FakeAgentPipeIo(npfs, pid=31337))
    try:
        yield npfs
    finally:
        set_default_pipe_io(prev_io)
        if prev_srv is not None:
            registry._SERVERS["npipe"] = prev_srv
        if prev_cli is not None:
            registry._CLIENTS["npipe"] = prev_cli
        gc.collect()
        npfs.assert_clean()


def _gw_cfg(db_path: Path, endpoints: list[str], extra: str = "") -> Any:
    eps = ", ".join(f'"{e}"' for e in endpoints)
    return load_config_text(
        f"""
node_id: "1"
{extra}
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: [{eps}]
  codec_preference: [json]
  hb_interval_ms: 500
  hb_timeout_ms: 15000
  duplicate_probe_timeout_ms: 1000
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK}"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
risk:
  accounts:
    htsc_stock_01: {{orders_per_sec: 200, burst: 200, cancels_per_sec: 200, require_position_snapshot: false}}
quotes:
  source_agents: [htsc-01]
"""
    )


def _start_agent(
    url: str, dispatch_mode: str, backend: MockQmtBackend | None = None, **extra: Any
) -> tuple[AgentRuntime, MockQmtBackend]:
    accts = [{"broker_account_id": "8880001", "account_type": "STOCK"}]
    cfg: dict[str, Any] = {
        "agent_id": "htsc-01",
        "provider": "htsc",
        "gateway_url": url,
        "auth_token": TOK,
        "accounts": accts,
        "codecs": ["json"],
        "dispatch_mode": dispatch_mode,
        "subscribe_thread": "any",
        "gil_switch_interval_s": None,
        "io_timeout_s": 0.5,
        "log_console_level": "OFF",
        "reconnect": {"base_s": 0.05, "cap_s": 0.3, "stable_reset_s": 2.0},
    }
    cfg.update(extra)
    be = backend or MockQmtBackend(accounts=accts, bridge_tick_interval_s=0.05)
    if dispatch_mode == "resident":
        cfg["resident_blocking"] = False
        rt = qmt_agent.boot(None, AgentConfig(cfg), backend=be)
        be.attach_runtime(rt)
        driver = threading.Thread(target=rt.run_forever, name="mock-init-npipe", daemon=True)
        driver.start()
        rt._test_driver = driver  # type: ignore[attr-defined]
        return rt, be
    rt = AgentRuntime(AgentConfig(cfg), be)
    be.attach_runtime(rt)
    rt.start()
    return rt, be


def _stop_agent(rt: AgentRuntime, be: MockQmtBackend | None) -> None:
    rt.stop_sync("test_done", timeout_s=3.0)
    driver = getattr(rt, "_test_driver", None)
    if driver is not None:
        driver.join(3.0)
    reg = getattr(sys, "_qgw_agents", None)
    if isinstance(reg, dict) and reg.get(rt.config.agent_id) is rt:
        reg.pop(rt.config.agent_id, None)
    if be is not None:
        be.stop()


async def _place_filled(svc: GatewayService, cid: str) -> None:
    res = await svc.place_order(
        CallerContext.internal("e2e-npipe"),
        PlaceOrderCmd(
            strategy_id="np",
            client_order_id=cid,
            account_id="htsc_stock_01",
            symbol="600000.SH",
            biz=OrderBiz.BUY,
            price_type=PriceType.LIMIT,
            price_e4=100_000,
            qty=100,
        ),
    )
    uid = res.order.order_uid
    await _wait_until(lambda: (o := svc._app.oms.get_or_load(uid)) is not None and o.state is OrderState.FILLED)


def _link_transport(svc: GatewayService) -> str | None:
    link = svc._app.agents.current_link("htsc-01")
    return None if link is None else link.session.transport_name


async def test_np14_resident_closed_loop_and_tcp_to_npipe_switch(
    tmp_path: Path, npipe_backend: FakeNpfs | None
) -> None:
    name = _pipe_name("qgw-e2e14")
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / "np14.db", ["tcp://127.0.0.1:0", f"npipe://./pipe/{name}"]),
        auth_fail_delay_range=(0.0, 0.01),
    )
    tcp_url, np_url = svc.bound_addresses
    assert np_url == f"npipe://./pipe/{name}"
    rt1, be = _start_agent(tcp_url, "resident")
    be.set_price("600000.SH", 10.0)
    rt2 = None
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        assert _link_transport(svc) == "tcp"
        await _place_filled(svc, "np14-tcp")
        # Rerun in the same QMT terminal with a one-line gateway_url change: the new generation supersedes the
        # TCP one in-process and the gateway replaces the agent link.
        rt2, _ = await asyncio.to_thread(_start_agent, np_url, "resident", be)
        await _wait_until(lambda: _link_transport(svc) == "npipe" and svc._app.agents.account_state(
            "htsc_stock_01") is AccountReadiness.READY)
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None and link.session.remote_ip.startswith("npipe:pid=")
        await _place_filled(svc, "np14-npipe")
        info = await svc.diag_rpc(CallerContext.internal("e2e-npipe"), "sys.info", agent_id="htsc-01", params={})
        assert info.payload["gateway_url_active"] == np_url
    finally:
        if rt2 is not None:
            await asyncio.to_thread(_stop_agent, rt2, None)
        await asyncio.to_thread(_stop_agent, rt1, be)
        await svc.stop()


@pytest.mark.parametrize("dispatch_mode", ["resident", "direct"])
async def test_fallback_urls_fail_over_from_dead_tcp_to_npipe_closed_loop(
    tmp_path: Path, npipe_backend: FakeNpfs | None, dispatch_mode: str
) -> None:
    name = _pipe_name("qgw-e2efo")
    np_url = f"npipe://./pipe/{name}"
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / f"fo_{dispatch_mode}.db", [np_url]), auth_fail_delay_range=(0.0, 0.01)
    )
    dead_tcp = f"tcp://127.0.0.1:{_free_tcp_port()}"
    rt, be = _start_agent(dead_tcp, dispatch_mode, gateway_fallback_urls=[np_url])
    be.set_price("600000.SH", 10.0)
    try:
        await _wait_until(
            lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY, timeout=30.0
        )
        assert _link_transport(svc) == "npipe"
        await _place_filled(svc, f"fo-{dispatch_mode}")
        await _wait_until(lambda: any(a.code == "TRANSPORT_FAILOVER" for a in svc.health().recent_alerts))
        alert = next(a for a in svc.health().recent_alerts if a.code == "TRANSPORT_FAILOVER")
        assert alert.level == "INFO" and alert.data is not None
        assert alert.data["from"] == dead_tcp and alert.data["to"] == np_url
        info = await svc.diag_rpc(CallerContext.internal("e2e-npipe"), "sys.info", agent_id="htsc-01", params={})
        assert info.payload["transport_failovers"] == 1
        assert info.payload["gateway_url_active"] == np_url
        # Transport alerts (e.g. a runtime pipe-name takeover) reach the gateway AlertSink.
        srv = svc._app.servers[0]
        assert isinstance(srv, NpipeServerTransport)
        srv.pipe_squatted()
        sq = next(a for a in svc.health().recent_alerts if a.code == "NPIPE_SQUATTED")
        assert sq.level == "CRITICAL" and sq.data is not None and sq.data["pipe_name"] == name
    finally:
        await asyncio.to_thread(_stop_agent, rt, be)
        await svc.stop()


async def test_np10_squatted_npipe_fails_service_start_and_releases_tcp(
    tmp_path: Path, npipe_backend: FakeNpfs | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    created: list[GatewayApp] = []

    class _SpyApp(GatewayApp):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, **kwargs)
            created.append(self)

    monkeypatch.setattr(service_mod, "GatewayApp", _SpyApp)
    name = _pipe_name("qgw-e2esq")
    squatter = None
    if npipe_backend is not None:
        npipe_backend.squat(name)
    else:
        import _winapi

        squatter = _winapi.CreateNamedPipe(
            "\\\\.\\pipe\\" + name, _winapi.PIPE_ACCESS_DUPLEX | _winapi.FILE_FLAG_OVERLAPPED, 0, 2, 4096, 4096, 50, 0
        )
    port = _free_tcp_port()
    try:
        log_dir = tmp_path / "sq_logs"
        with pytest.raises(ConfigError, match="already in use"):
            await GatewayService.start(
                _gw_cfg(
                    tmp_path / "sq.db",
                    [f"tcp://127.0.0.1:{port}", f"npipe://./pipe/{name}"],
                    extra=f'logging: {{dir: "{log_dir.as_posix()}"}}',
                ),
                auth_fail_delay_range=(0.0, 0.01),
            )
        # Fail-closed start releases everything it acquired: SQLite (and its WAL files) and the log listener.
        (app,) = created
        with pytest.raises(sqlite3.ProgrammingError):
            app.db.conn.execute("SELECT 1")
        assert app._log_listener is None and app._log_file_handler is None and app._log_handler is None
        probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            probe.bind(("127.0.0.1", port))
        finally:
            probe.close()
    finally:
        if squatter is not None:
            import _winapi

            _winapi.CloseHandle(squatter)


@pytest.mark.skipif(sys.platform != "win32", reason="T-NP-15: real npipe inside the S1/S2 sandbox subprocess")
@pytest.mark.parametrize("dispatch_mode", ["direct", "resident"])
@pytest.mark.parametrize("sandbox_mode", ["S1", "S2"])
async def test_np15_singlefile_sandbox_over_real_npipe(tmp_path: Path, sandbox_mode: str, dispatch_mode: str) -> None:
    from tools.package_agent import build_singlefile

    name = _pipe_name(f"qgw-e2e15-{sandbox_mode}-{dispatch_mode}")
    np_url = f"npipe://./pipe/{name}"
    svc = await GatewayService.start(
        _gw_cfg(tmp_path / f"np15_{sandbox_mode}_{dispatch_mode}.db", [np_url]), auth_fail_delay_range=(0.0, 0.01)
    )
    agent_cfg: dict[str, Any] = {
        "agent_id": "htsc-01",
        "provider": "htsc",
        "gateway_url": np_url,
        "auth_token": TOK,
        "accounts": [{"broker_account_id": "8880001", "account_type": "STOCK"}],
        "codecs": ["json"],
        "dispatch_mode": dispatch_mode,
        "subscribe_thread": "any",
        "log_dir": str(tmp_path / f"blocked_{sandbox_mode}"),
        "log_console_level": "OFF",
        "gil_switch_interval_s": None,
    }
    if dispatch_mode == "resident":
        agent_cfg["trade_callback_mode"] = "hybrid"
    bundle = tmp_path / f"bundle_{sandbox_mode}_{dispatch_mode}.py"
    build_singlefile(REPO_ROOT, bundle, inline_config=agent_cfg)
    proc = subprocess.Popen(
        [
            sys.executable,
            str(REPO_ROOT / "tools" / "run_sandbox_agent.py"),
            "--bundle",
            str(bundle),
            "--mode",
            sandbox_mode,
            "--price",
            "600000.SH=10.0",
        ],
        cwd=str(tmp_path),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        await _wait_until(lambda: svc._app.agents.account_state("htsc_stock_01") is AccountReadiness.READY)
        assert _link_transport(svc) == "npipe"
        await _place_filled(svc, f"np15-{sandbox_mode}-{dispatch_mode}")
        info = await svc.diag_rpc(CallerContext.internal("e2e-npipe"), "sys.info", agent_id="htsc-01", params={})
        assert info.payload["log_mode"] == "memory"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=3)
        await svc.stop()
