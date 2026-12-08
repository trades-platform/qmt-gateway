"""``config/gateway.example.yaml`` really starts the northbound layer (tasks §11.3: T-NB-CFG-25, T-NB-CFG-27).

The example is used verbatim except for machine-specific values a test cannot use: the database/log paths move
under ``tmp_path``, every port becomes ephemeral (``:0``) and the Agent link binds ``127.0.0.1``. CFG-27 enables the
commented ``tls://`` block exactly as documented (only the address and the certificate paths are rewritten to the
runtime test PKI) and completes one handshake with the official SDK (``qmt_gateway.sdk.GatewayClient``).
"""

from __future__ import annotations

import asyncio
import ipaddress
import re
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import yaml

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import GatewayConfig, load_config_text
from qmt_gateway.northbound.runtime import NorthboundHandle, start_northbound
from qmt_gateway.sdk import ClientState, GatewayClient, TlsClientSettings
from qmt_gateway.service import GatewayService
from qmt_gateway.transport.spi import Endpoint
from tests.helpers.nb_client import NbTestClient
from tests.helpers.pki import PkiMaterial

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
EXAMPLE = REPO_ROOT / "config" / "gateway.example.yaml"
ENV = {
    "QGW_AGENT_HTSC01_TOKEN": "htsc01_example_token_at_least_32_characters_long",
    "QGW_AGENT_GJ01_TOKEN": "gj01_example_token_at_least_32_characters_long_x",
    "QGW_STRAT_ALPHA1_SECRET": "Alpha1-example_SECRET_0123456789abcdefghijKLMN",
}
PLATFORMS = ("linux", "win32")


def _runnable(text: str, tmp_path: Path, rewrite: dict[str, Any] | None = None) -> str:
    """The example with test-host paths, ephemeral ports and a loopback Agent link (``rewrite`` = per-listener
    overrides keyed by scheme)."""
    tree = yaml.safe_load(text)
    tree["database"]["path"] = (tmp_path / "gateway.db").as_posix()
    tree["logging"]["dir"] = (tmp_path / "logs").as_posix()
    tree["agent_listen"]["endpoints"] = ["tcp://127.0.0.1:0"]
    for lc in tree["northbound"]["listeners"]:
        lc["url"] = re.sub(r":\d+$", ":0", lc["url"])
        for key, value in ((rewrite or {}).get(lc["url"].split("://", 1)[0]) or {}).items():
            if isinstance(value, dict):
                lc[key] = {**lc[key], **value}
            else:
                lc[key] = value
    return yaml.safe_dump(tree, sort_keys=False, allow_unicode=True)


def _loopback(url: str) -> bool:
    return ipaddress.ip_address(Endpoint.parse(url).host).is_loopback


@asynccontextmanager
async def _started(cfg: GatewayConfig) -> AsyncIterator[tuple[GatewayService, NorthboundHandle]]:
    svc = await GatewayService.start(cfg, clock=FakeClock(), run_ticker=False)
    nb: NorthboundHandle | None = None
    try:
        nb = await start_northbound(svc, cfg)
        assert nb is not None
        yield svc, nb
    finally:
        if nb is not None:
            await nb.stop(0.5)
        await svc.stop(grace_s=0.2)


async def test_nb_cfg_25_example_config_loads_and_starts_loopback_only(tmp_path: Path) -> None:
    """T-NB-CFG-25: the example loads on Linux and ``win32`` (strategy secret injected via
    ``QGW_STRAT_ALPHA1_SECRET``) with exactly one enabled northbound listener on a loopback literal; started through
    ``start_northbound`` every northbound bound address is loopback and serves a handshake of ``alpha1``."""
    text = EXAMPLE.read_text(encoding="utf-8")
    for platform in PLATFORMS:
        cfg = load_config_text(text, env=ENV, platform=platform)
        assert cfg.northbound is not None
        assert [lc.url for lc in cfg.northbound.listeners] == ["tcp://127.0.0.1:7201"]
        assert all(_loopback(lc.url) for lc in cfg.northbound.listeners)
        assert cfg.strategies["alpha1"].secret == ENV["QGW_STRAT_ALPHA1_SECRET"]
    runnable = _runnable(text, tmp_path)
    for platform in PLATFORMS:
        load_config_text(runnable, env=ENV, platform=platform)
    cfg = load_config_text(runnable, env=ENV)
    async with _started(cfg) as (svc, nb):
        assert len(nb.bound_addresses) == 1 and all(_loopback(u) for u in nb.bound_addresses)
        assert all(_loopback(u) for u in svc.bound_addresses)
        cli = NbTestClient(nb.bound_addresses[0])
        try:
            await cli.connect()
            ack = await cli.handshake("alpha1", ENV["QGW_STRAT_ALPHA1_SECRET"], codecs=("msgpack", "json"))
            assert ack["codec"] == "msgpack" and ack["accounts"] == ["htsc_credit_01", "htsc_stock_01"]
            assert (await cli.rpc("sys.ping")).e is None
        finally:
            cli.close()


def _uncomment_tls_block(text: str) -> str:
    """Enable the commented ``tls://`` listener of the example exactly as documented (drop one ``# `` per line)."""
    lines = text.splitlines()
    start = next(i for i, ln in enumerate(lines) if re.match(r'^\s*# - url: "tls://', ln))
    end = next(i for i in range(start + 1, len(lines)) if re.match(r"^\s*# - url: ", lines[i]))
    for i in range(start, end):
        lines[i] = lines[i].replace("# ", "", 1)
    return "\n".join(lines) + "\n"


async def test_nb_cfg_27_uncommented_tls_block_starts_and_handshakes(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-CFG-27: uncommenting the example's ``tls://`` block yields a valid listener (``exposure: lan``, TLS 1.3,
    ALPN required, optional client certificates against a CA, tuning) on both platforms once its address and
    certificate paths point at the runtime test PKI; started, ``GatewayClient`` completes one TLS handshake with the
    certificate channel binding (``channel_binding="required"``) and a verified ``server_proof``, then reaches
    ``LIVE``."""
    text = _uncomment_tls_block(EXAMPLE.read_text(encoding="utf-8"))
    tree = yaml.safe_load(text)
    tls_lc = tree["northbound"]["listeners"][1]
    assert tls_lc["url"].startswith("tls://") and tls_lc["exposure"] == "lan"
    assert set(tls_lc["tls"]) >= {"cert_file", "key_file", "client_auth", "client_ca_file", "min_version"}
    pki_paths = {
        "url": "tls://127.0.0.1:0",
        "tls": {
            "cert_file": pki.server_a_cert.as_posix(),
            "key_file": pki.server_a_key.as_posix(),
            "client_ca_file": pki.ca_cert.as_posix(),
        },
    }
    runnable = _runnable(text, tmp_path, rewrite={"tls": pki_paths})
    for platform in PLATFORMS:
        cfg = load_config_text(runnable, env=ENV, platform=platform)
        assert cfg.northbound is not None
        (_tcp, tls) = cfg.northbound.listeners
        assert tls.pool() == "remote" and tls.tls is not None and tls.tls.client_auth == "optional"
    cfg = load_config_text(runnable, env=ENV)
    async with _started(cfg) as (_svc, nb):
        url = nb.bound_addresses[1]
        assert url.startswith("tls://127.0.0.1:")
        cli = GatewayClient(
            url,
            "alpha1",
            ENV["QGW_STRAT_ALPHA1_SECRET"],
            accounts=["htsc_stock_01", "htsc_credit_01"],
            tls=TlsClientSettings(ca_file=str(pki.ca_cert)),
            channel_binding="required",  # tls:// without the certificate channel binding would abort before hello
            expected_gateway_id="qgw-1",  # checked against the challenge before hello
        )
        await cli.start()
        try:
            await asyncio.wait_for(cli.wait_ready(), 10)
            assert cli.state is ClientState.LIVE and cli.stats.sessions == 1
            assert (await cli.sys_ping()).server_us > 0
            session = nb.hub.active["alpha1"]
            assert session.security.cb_type == "qgw-cert-sha256" and session.security.transport == "tls"
            (status,) = [s for s in nb.sessions_status() if s.strategy_id == "alpha1"]
            assert status.pool == "remote" and status.client_instance_id == cli.client_instance_id
        finally:
            await cli.close()
