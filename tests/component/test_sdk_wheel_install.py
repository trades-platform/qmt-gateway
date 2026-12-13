"""Isolated venv consumer smoke and cross-process E2E for the standalone SDK wheel (T-PKG-04..05)."""

from __future__ import annotations

import asyncio
import importlib.metadata as importlib_metadata
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import uuid
import zipfile

import pytest

from tests.helpers.nb_fake_server import EPOCH_A, STOCK, FakeConn, FakeNbServer, fake_secret
from tests.helpers.nb_client import Frame
from tests.helpers.pki import PkiMaterial
from tools import package_sdk as pkg

REPO_ROOT = Path(__file__).resolve().parents[2]
SMOKE_SCRIPT = REPO_ROOT / "tools" / "sdk_consumer_smoke.py"

_E2E_SCHEMES: tuple[str, ...] = (
    ("tcp", "ws", "tls", "wss", "npipe") if sys.platform == "win32" else ("tcp", "ws", "tls", "wss", "unix")
)

_CHILD_E2E = r"""
import asyncio
import importlib.util
import json
import sys
import sysconfig
from pathlib import Path

stage = "init"
try:
    cfg = json.loads(sys.argv[1])
    stage = "provenance"
    import qmt_gateway
    from qmt_gateway.domain.nb_wire import SysPingResultDTO
    from qmt_gateway.sdk import ClientState, GatewayClient, TlsClientSettings

    assert qmt_gateway.__file__ is not None, "qmt_gateway.__file__ is None"
    origin = Path(qmt_gateway.__file__).resolve()
    purelib = Path(sysconfig.get_paths()["purelib"]).resolve()
    assert origin.is_relative_to(purelib), f"qmt_gateway loaded outside purelib: {origin} vs {purelib}"
    repo_src = Path(cfg["repo_src"]).resolve()
    assert not origin.is_relative_to(repo_src), f"qmt_gateway unexpectedly loaded from repo src: {origin}"
    assert importlib.util.find_spec("qmt_gateway.service") is None, "qmt_gateway.service should not be discoverable"
    assert importlib.util.find_spec("yaml") is None, "yaml should not be discoverable"

    async def _run() -> None:
        global stage
        tls = TlsClientSettings(ca_file=cfg["ca"]) if cfg["ca"] else None
        cli = GatewayClient(
            cfg["url"],
            cfg["strategy_id"],
            cfg["secret"],
            accounts=[cfg["account"]],
            tls=tls,
            connect_timeout_s=5.0,
            handshake_timeout_s=5.0,
        )
        stage = "start"
        await cli.start()
        failed_stage: str | None = None
        try:
            stage = "wait_ready"
            await cli.wait_ready(timeout=10.0)
            stage = "sys_ping"
            reply = await cli.sys_ping(timeout=5.0)
            assert isinstance(reply, SysPingResultDTO), f"unexpected reply type: {type(reply)}"
            assert reply.server_us == cfg["expected_server_us"], f"unexpected server_us: {reply.server_us}"
        except BaseException:
            failed_stage = stage
            raise
        finally:
            if failed_stage is None:
                stage = "close"
            await asyncio.wait_for(cli.close(), timeout=5.0)
            if failed_stage is not None:
                stage = failed_stage
        assert cli.state is ClientState.CLOSED, f"expected CLOSED, got {cli.state}"

    asyncio.run(_run())
    print(json.dumps({"ok": True, "origin": str(origin)}))
except BaseException as exc:
    print(f"FAIL stage={stage} error={type(exc).__name__}: {exc}", file=sys.stderr)
    raise
"""


def _clean_env() -> dict[str, str]:
    keep = ("PATH", "SYSTEMROOT", "HOME", "TEMP", "TMP", "USERPROFILE", "LOCALAPPDATA", "LANG")
    return {k: os.environ[k] for k in keep if k in os.environ}


def _copy_msgspec_dist(target_purelib: Path) -> None:
    """Copy only the ``msgspec`` distribution inventory into ``target_purelib`` (offline, same ABI)."""
    dist = importlib_metadata.distribution("msgspec")
    files = list(dist.files or ())
    if not files:
        raise RuntimeError("importlib.metadata.distribution('msgspec').files is empty")
    copied = 0
    for f in files:
        rel = f.as_posix()
        if rel.startswith("/") or ".." in f.parts or "__pycache__" in f.parts or rel.endswith((".pyc", ".pyo")):
            continue
        src = Path(f.locate())
        if not src.is_file():
            continue
        dst = target_purelib / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(src, dst)
        copied += 1
    if copied == 0:
        raise RuntimeError("no msgspec files were copied into isolated venv")


@pytest.fixture(scope="module")
def sdk_wheel_python(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Isolated Python executable with ONLY ``qmt-gateway-sdk`` + ``msgspec`` installed (no repo on sys.path).

    If ``QGW_SDK_WHEEL_PYTHON`` is set (CI ``sdk-wheel`` job), validate and use it directly; fail closed if broken
    instead of silently falling back to offline extraction.
    """
    env_py = os.environ.get("QGW_SDK_WHEEL_PYTHON")
    if env_py is not None:
        py = Path(env_py)
        if not py.is_absolute() or not py.is_file():
            raise RuntimeError(f"QGW_SDK_WHEEL_PYTHON must point to an existing absolute executable, got {env_py!r}")
        return py

    work = tmp_path_factory.mktemp("sdk-wheel-venv")
    whl = pkg.build_sdk_wheel(REPO_ROOT, work / "dist")
    venv = work / "venv"
    subprocess.run(
        [sys.executable, "-m", "venv", "--without-pip", str(venv)],
        check=True,
        timeout=60,
        capture_output=True,
        text=True,
    )
    py = venv / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    purelib_out = subprocess.run(
        [str(py), "-I", "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"],
        check=True,
        timeout=30,
        capture_output=True,
        text=True,
        env=_clean_env(),
    ).stdout.strip()
    purelib = Path(purelib_out)
    with zipfile.ZipFile(whl, "r") as zf:
        zf.extractall(purelib)
    _copy_msgspec_dist(purelib)
    return py


def test_pkg_04_isolated_venv_import_boundary_and_offline_lifecycle(
    sdk_wheel_python: Path, tmp_path: Path
) -> None:
    """T-PKG-04: installed SDK wheel passes provenance, boundary, transport, and offline lifecycle smoke."""
    _, _, req_dists = pkg.sdk_metadata(REPO_ROOT)
    proc = subprocess.run(
        [str(sdk_wheel_python), "-I", str(SMOKE_SCRIPT), "--expected-requires-dist", req_dists[0]],
        cwd=str(tmp_path),
        env=_clean_env(),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 0, (
        f"sdk_consumer_smoke.py failed (rc={proc.returncode})\n"
        f"--- stdout ---\n{proc.stdout}\n--- stderr ---\n{proc.stderr}"
    )
    assert proc.stdout.strip().startswith("OK qmt-gateway-sdk "), proc.stdout


@pytest.mark.parametrize("scheme", _E2E_SCHEMES)
async def test_pkg_05_wheel_client_e2e_against_repo_fake_server(
    scheme: str,
    sdk_wheel_python: Path,
    pki: PkiMaterial,
    tmp_path: Path,
) -> None:
    """T-PKG-05: wheel-installed SDK client completes handshake + sys_ping RPC against repo FakeNbServer."""
    expected_server_us = 424242
    seen_methods: list[str] = []

    def _on_rpc(_conn: FakeConn, frame: Frame) -> dict[str, int]:
        method = frame.env.m if frame.env is not None else None
        assert method == "sys.ping", f"unexpected RPC method: {method!r}"
        seen_methods.append(method)
        return {"server_us": expected_server_us}

    unix_tmp: tempfile.TemporaryDirectory[str] | None = None
    unix_dir: Path | None = None
    listen_url: str | None = None
    if scheme == "unix":
        # Keep Unix socket path short (<92 bytes URL / <103 bytes staging) and private 0700 even with long $TMPDIR.
        short_root = "/tmp" if os.path.isdir("/tmp") and os.access("/tmp", os.W_OK | os.X_OK) else None
        unix_tmp = tempfile.TemporaryDirectory(prefix="qgw-", dir=short_root)
        unix_dir = Path(unix_tmp.name)
        os.chmod(unix_dir, 0o700)
    elif scheme == "npipe":
        listen_url = f"npipe://./pipe/qgw-sdkw-{uuid.uuid4().hex[:12]}"

    srv = FakeNbServer(scheme, pki=pki if scheme in ("tls", "wss") else None, unix_dir=unix_dir, listen_url=listen_url)
    srv.auto_ack = {"seq_epoch": EPOCH_A}
    srv.on_established = lambda conn: conn.replay_done_all()
    srv.rpc_handler = _on_rpc

    try:
        await srv.start()
        if scheme == "npipe":
            from qmt_gateway.transport.npipe import NpipeServerTransport
            from qmt_gateway.transport.npipe_win import WinIocpBackend

            assert srv.url == listen_url
            assert isinstance(srv.srv, NpipeServerTransport)
            assert isinstance(srv.srv._backend_factory(), WinIocpBackend)

        child_cfg = {
            "url": srv.url,
            "ca": str(pki.ca_cert) if scheme in ("tls", "wss") else "",
            "strategy_id": "alpha1",
            "secret": fake_secret("alpha1"),
            "account": STOCK,
            "expected_server_us": expected_server_us,
            "repo_src": str(REPO_ROOT / "src"),
        }

        def _run_child() -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [str(sdk_wheel_python), "-I", "-c", _CHILD_E2E, json.dumps(child_cfg)],
                cwd=str(tmp_path),
                env=_clean_env(),
                capture_output=True,
                text=True,
                timeout=30,
            )

        loop = asyncio.get_running_loop()
        proc = await loop.run_in_executor(None, _run_child)
        assert proc.returncode == 0, (
            f"T-PKG-05 child failed for scheme={scheme} url={srv.url} (rc={proc.returncode})\n"
            f"--- stdout ---\n{proc.stdout}\n--- stderr ---\n{proc.stderr}"
        )
        payload = json.loads(proc.stdout.strip().splitlines()[-1])
        assert payload["ok"] is True
        assert seen_methods == ["sys.ping"]
    finally:
        await srv.stop()
        if unix_tmp is not None:
            unix_tmp.cleanup()
