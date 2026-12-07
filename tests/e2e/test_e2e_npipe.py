"""GatewayService over npipe:// (T-NP-10): a squatted pipe name fails service start closed and releases resources.

Linux injects tests/agent/fake_npfs.py into both the gateway registry and the agent PipeIo seam (same process);
Windows additionally runs the scenario over real kernel pipes.
"""

from __future__ import annotations

import gc
import itertools
import os
import socket
import sqlite3
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from qmt_agent.transport_npipe import set_default_pipe_io
from qmt_gateway.config import load_config_text
from qmt_gateway.errors import ConfigError
from qmt_gateway import service as service_mod
from qmt_gateway.app import GatewayApp
from qmt_gateway.service import GatewayService
from qmt_gateway.transport import registry
from qmt_gateway.transport.npipe import NpipeClientTransport, NpipeServerTransport
from qmt_gateway.transport.npipe_backend import PipeError
from tests.agent.fake_npfs import FakeAgentPipeIo, FakeNpfs, FakeServerBackend

pytestmark = [pytest.mark.e2e, pytest.mark.npipe]
TOK = "e2e_npipe_agent_token_at_least_32_characters_xx"
_SEQ = itertools.count()
BACKENDS = ["fake", "real"] if sys.platform == "win32" else ["fake"]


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
