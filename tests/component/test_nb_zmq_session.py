"""Northbound ZMQ session transport tests (T-NB-ZMQ-21..26, 30..38, 40..46)."""

from __future__ import annotations

import asyncio
import math
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_BAD_FRAME, MSG_AUTH_FAIL, NB_SCHEMES
from qmt_gateway.protocol.codec import decode_envelope
from qmt_gateway.transport import registry
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.spi import (
    Endpoint,
    Prio,
    TransportOptions,
    ZmqClientSettings,
    ZmqServerSettings,
)
from tests.helpers.nb_harness import build_config, secret_for
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import RecordingClientHandler, RecordingServerHandler, wait_until

REPO_ROOT = Path(__file__).resolve().parents[2]


def _write_curve_files(directory: Path, name: str, pub: bytes, sec: bytes) -> tuple[Path, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    pub_p = directory / f"{name}.pub"
    sec_p = directory / f"{name}.key"
    pub_p.write_text(pub.decode("ascii") + "\n", encoding="utf-8")
    sec_p.write_text(sec.decode("ascii") + "\n", encoding="utf-8")
    if sys.platform != "win32":
        os.chmod(sec_p, 0o600)
    return pub_p, sec_p


# ============================================================================================== T-NB-ZMQ-21


def test_nb_zmq_21_non_zmq_runtime_never_loads_zmq(tmp_path: Path) -> None:
    """T-NB-ZMQ-21: Gateway configured without ZMQ endpoints runs a full session without importing zmq."""
    script = f"""
import asyncio, sys
from pathlib import Path
from qmt_gateway.northbound.runtime import start_northbound
from qmt_gateway.service import GatewayService
from qmt_gateway.sdk import GatewayClient
from tests.helpers.nb_harness import build_config, secret_for

async def run():
    cfg = build_config(Path({str(tmp_path / "gw.db")!r}), listeners=[{{"url": "tcp://127.0.0.1:0"}}])
    svc = await GatewayService.start(cfg)
    nb = await start_northbound(svc, cfg)
    assert nb is not None
    cli = GatewayClient(nb.bound_addresses[0], "alpha1", secret_for("alpha1"), accounts=["htsc_stock_01"])
    await cli.start()
    try:
        await cli.wait_ready(timeout=5.0)
        res = await cli.sys_ping()
        assert res.server_us > 0
    finally:
        await cli.close()
        await nb.stop(0.5)
        await svc.stop(grace_s=0.2)

asyncio.run(run())
assert "zmq" not in sys.modules, "zmq must not be imported when no ZMQ endpoints are configured"
print("OK")
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = f"{REPO_ROOT / 'src'}{os.pathsep}{REPO_ROOT}"
    proc = subprocess.run(
        [sys.executable, "-c", script],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    assert "OK" in proc.stdout


# ============================================================================================== T-NB-ZMQ-22..26


async def test_nb_zmq_22_zap_unknown_pubkey(tmp_path: Path) -> None:
    """T-NB-ZMQ-22: ZAP rejects unknown client CURVE public keys and increments nb_zmq_zap_denied_total."""
    zmq = pytest.importorskip("zmq")
    srv_pub, srv_sec = zmq.curve_keypair()
    ok_pub, _ok_sec = zmq.curve_keypair()
    bad_pub, bad_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "keys", "srv", srv_pub, srv_sec)

    sh = RecordingServerHandler()
    limiter = ConnectionLimiter(max_total=16, max_preauth=8, max_per_ip=8)
    opts = TransportOptions(
        auth_timeout_ms=2000,
        zmq=ZmqServerSettings(
            public_key_file=str(pub_f),
            secret_key_file=str(sec_f),
            client_curve_keys=((ok_pub.decode("ascii"), "alpha1"),),
            pool="remote",
        ),
    )
    srv = registry.create_server("zmq+tcp://127.0.0.1:0", opts, sh, limiter=limiter, allowed_schemes=NB_SCHEMES)
    await srv.start()
    try:
        ch = RecordingClientHandler()
        cli = registry.create_client(
            srv.bound_address,
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=srv_pub.decode("ascii"),
                    public_key=bad_pub.decode("ascii"),
                    secret_key=bad_sec.decode("ascii"),
                )
            ),
            ch,
            allowed_schemes=NB_SCHEMES,
        )
        with pytest.raises((ConnectionError, TimeoutError)):
            await cli.connect(1.0)
        cli.close("done")
        await asyncio.sleep(0.05)
        assert sh.connected == []
        assert srv.metrics_snapshot().get("nb_zmq_zap_denied_total{reason=unknown_key}", 0) >= 1
        assert limiter._total == 0 and limiter._preauth == 0
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_23_zap_known_pubkey_sets_user_id(tmp_path: Path) -> None:
    """T-NB-ZMQ-23: ZAP admits registered CURVE pubkey and propagates User-Id as curve_strategy_id."""
    zmq = pytest.importorskip("zmq")
    srv_pub, srv_sec = zmq.curve_keypair()
    cli_pub, cli_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "keys", "srv", srv_pub, srv_sec)

    sh = RecordingServerHandler(echo=True)
    opts = TransportOptions(
        auth_timeout_ms=2000,
        zmq=ZmqServerSettings(
            public_key_file=str(pub_f),
            secret_key_file=str(sec_f),
            client_curve_keys=((cli_pub.decode("ascii"), "alpha1"),),
            pool="remote",
        ),
    )
    srv = registry.create_server("zmq+tcp://127.0.0.1:0", opts, sh, allowed_schemes=NB_SCHEMES)
    await srv.start()
    try:
        ch = RecordingClientHandler()
        cli = registry.create_client(
            srv.bound_address,
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=srv_pub.decode("ascii"),
                    public_key=cli_pub.decode("ascii"),
                    secret_key=cli_sec.decode("ascii"),
                )
            ),
            ch,
            allowed_schemes=NB_SCHEMES,
        )
        await cli.connect(2.0)
        cli.send(b"hello-curve", Prio.HI)
        await wait_until(lambda: len(sh.connected) == 1 and len(ch.frames) == 1)
        sec = sh.connected[0].security()
        assert sec.curve_strategy_id == "alpha1"
        assert sec.curve_client_key == cli_pub.decode("ascii")
        cli.close("done")
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_24_zap_banned_source_rejected(tmp_path: Path) -> None:
    """T-NB-ZMQ-24: ZAP rejects connections from banned source IPs."""
    zmq = pytest.importorskip("zmq")
    srv_pub, srv_sec = zmq.curve_keypair()
    cli_pub, cli_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "keys", "srv", srv_pub, srv_sec)

    clock = FakeClock()
    limiter = ConnectionLimiter(
        max_total=16, max_preauth=8, max_per_ip=8, ban_max_failures=2, ban_duration_s=60.0, clock=clock
    )
    assert not limiter.record_auth_failure("127.0.0.1")
    assert limiter.record_auth_failure("127.0.0.1")

    sh = RecordingServerHandler()
    opts = TransportOptions(
        auth_timeout_ms=2000,
        zmq=ZmqServerSettings(
            public_key_file=str(pub_f),
            secret_key_file=str(sec_f),
            client_curve_keys=((cli_pub.decode("ascii"), "alpha1"),),
            pool="remote",
        ),
    )
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0", opts, sh, limiter=limiter, clock=clock, allowed_schemes=NB_SCHEMES
    )
    await srv.start()
    try:
        cli = registry.create_client(
            srv.bound_address,
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=srv_pub.decode("ascii"),
                    public_key=cli_pub.decode("ascii"),
                    secret_key=cli_sec.decode("ascii"),
                )
            ),
            RecordingClientHandler(),
            allowed_schemes=NB_SCHEMES,
        )
        with pytest.raises((ConnectionError, TimeoutError)):
            await cli.connect(1.0)
        cli.close("done")
        assert sh.connected == []
        assert limiter.rejected_counts.get("banned", 0) >= 1
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_25_zap_per_source_limit_shared_with_tls_remote_pool(tmp_path: Path, pki: PkiMaterial) -> None:
    """T-NB-ZMQ-25: per-source limit is shared between TLS and CURVE ZMQ in the same remote pool."""
    zmq = pytest.importorskip("zmq")
    from qmt_gateway.transport.tls import TlsClientSettings, TlsServerSettings

    srv_pub, srv_sec = zmq.curve_keypair()
    cli_pub, cli_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "keys", "srv", srv_pub, srv_sec)

    remote_lim = ConnectionLimiter(
        max_total=16, max_preauth=16, max_per_ip=1, per_source_reason="max_per_source"
    )
    tls_srv = registry.create_server(
        "tls://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            exposure="lan",
            tls=TlsServerSettings(cert_file=str(pki.server_a_cert), key_file=str(pki.server_a_key)),
        ),
        RecordingServerHandler(),
        limiter=remote_lim,
        allowed_schemes=NB_SCHEMES,
    )
    zmq_srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            exposure="lan",
            zmq=ZmqServerSettings(
                public_key_file=str(pub_f),
                secret_key_file=str(sec_f),
                client_curve_keys=((cli_pub.decode("ascii"), "alpha1"),),
                pool="remote",
            ),
        ),
        RecordingServerHandler(),
        limiter=remote_lim,
        allowed_schemes=NB_SCHEMES,
    )
    await tls_srv.start()
    await zmq_srv.start()
    tls_cli = registry.create_client(
        tls_srv.bound_address,
        TransportOptions(tls_client=TlsClientSettings(ca_file=str(pki.ca_cert))),
        RecordingClientHandler(),
        allowed_schemes=NB_SCHEMES,
    )
    try:
        await tls_cli.connect(2.0)
        assert remote_lim._total == 1
        zmq_cli = registry.create_client(
            zmq_srv.bound_address,
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=srv_pub.decode("ascii"),
                    public_key=cli_pub.decode("ascii"),
                    secret_key=cli_sec.decode("ascii"),
                )
            ),
            RecordingClientHandler(),
            allowed_schemes=NB_SCHEMES,
        )
        with pytest.raises((ConnectionError, TimeoutError)):
            await zmq_cli.connect(1.0)
        zmq_cli.close("done")
        assert remote_lim.rejected_counts.get("max_per_source", 0) >= 1
    finally:
        tls_cli.close("done")
        await zmq_srv.stop(0.2)
        await tls_srv.stop(0.2)


async def test_nb_zmq_26_loopback_plaintext_rejects_non_loopback() -> None:
    """T-NB-ZMQ-26: plaintext NULL ZAP policy rejects non-loopback source addresses."""
    pytest.importorskip("zmq")
    limiter = ConnectionLimiter(max_total=16, max_preauth=8, max_per_ip=8)
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(auth_timeout_ms=2000),
        RecordingServerHandler(),
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    try:
        allowed, reason, _uid, _meta = srv._zap_admit("203.0.113.9", "NULL", None)  # type: ignore[attr-defined]
        assert not allowed and reason == "non_loopback_null"
        assert limiter._total == 0
        assert srv.metrics_snapshot().get("nb_zmq_zap_denied_total{reason=non_loopback_null}") == 1
    finally:
        await srv.stop(0.2)


# ============================================================================================== T-NB-ZMQ-30..34


async def test_nb_zmq_30_single_frame_roundtrip() -> None:
    """T-NB-ZMQ-30: single-frame message roundtrip matches payload byte-for-byte without length prefix."""
    pytest.importorskip("zmq")
    sh = RecordingServerHandler(echo=True)
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0", TransportOptions(auth_timeout_ms=2000), sh, allowed_schemes=NB_SCHEMES
    )
    await srv.start()
    try:
        ch = RecordingClientHandler()
        cli = registry.create_client(srv.bound_address, TransportOptions(), ch, allowed_schemes=NB_SCHEMES)
        await cli.connect(2.0)
        payload = b'{"v":1,"t":"rpc_req","id":1,"m":"sys.ping","p":{}}'
        cli.send(payload, Prio.HI)
        await wait_until(lambda: len(ch.frames) == 1)
        assert sh.frames[0][1] == payload
        assert ch.frames[0] == payload
        cli.close("done")
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_31_multipart_and_empty_frame_rejected() -> None:
    """T-NB-ZMQ-31: authenticated multipart or empty inbound message closes session as bad_frame."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0", TransportOptions(auth_timeout_ms=5000), sh, allowed_schemes=NB_SCHEMES
    )
    await srv.start()
    ctx = zmq_asyncio.Context()
    dealer = ctx.socket(zmq.DEALER)
    try:
        ep = Endpoint.parse(srv.bound_address)
        dealer.connect(f"tcp://{ep.url_host}:{ep.port}")
        await dealer.send(b"init")
        await wait_until(lambda: len(sh.connected) == 1)
        sess = sh.connected[0]
        sess.mark_authenticated()
        # Send illegal 2-frame message from authenticated peer.
        await dealer.send_multipart([b"part1", b"part2"])
        await wait_until(lambda: len(sh.disconnected) == 1)
        assert sh.disconnected == [(sess, "bad_frame")]
        assert len(sh.frames) == 1  # only b"init", multipart was not processed
    finally:
        dealer.close(linger=0)
        ctx.term()
        await srv.stop(0.2)


async def test_nb_zmq_32_preauth_oversized_frame_auth_fail(tmp_path: Path) -> None:
    """T-NB-ZMQ-32: unauthenticated frame > preauth_max_frame_bytes yields auth_fail{E_BAD_FRAME} & counts failure."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")
    from qmt_gateway.northbound.runtime import start_northbound
    from qmt_gateway.service import GatewayService

    cfg = build_config(
        tmp_path / "gw.db",
        listeners=[{"url": "zmq+tcp://127.0.0.1:0"}],
        northbound={"preauth_max_frame_bytes": 4096},
    )
    clock = FakeClock()
    svc = await GatewayService.start(cfg, clock=clock, run_ticker=False)
    nb = await start_northbound(svc, cfg, run_ticker=False)
    assert nb is not None
    nb.hub.fail_delay_range = (0.0, 0.0)

    ctx = zmq_asyncio.Context()
    dealer = ctx.socket(zmq.DEALER)
    try:
        ep = Endpoint.parse(nb.bound_addresses[0])
        dealer.connect(f"tcp://{ep.url_host}:{ep.port}")
        # First frame exceeds preauth_max_frame_bytes (4096).
        await dealer.send(b"x" * 5000)
        await wait_until(lambda: nb.hub.metrics.get("nb_auth_fail_total", reason="bad_frame") == 1.0)
        clock.advance(0.01)
        nb.tick()
        first = await asyncio.wait_for(dealer.recv(), timeout=2.0)
        assert decode_envelope(first)[0].t == "challenge"
        reply = await asyncio.wait_for(dealer.recv(), timeout=2.0)
        env, _ = decode_envelope(reply)
        assert env.t == MSG_AUTH_FAIL and env.e is not None and env.e.code == E_BAD_FRAME
        await wait_until(lambda: len(nb.hub.sessions()) == 0)
    finally:
        dealer.close(linger=0)
        ctx.term()
        await nb.stop(0.5)
        await svc.stop(grace_s=0.2)


async def test_nb_zmq_33_curve_session_security_context(tmp_path: Path) -> None:
    """T-NB-ZMQ-33: CURVE ZMQ session reports encrypted, cb_type=qgw-curve-server-key, client key & strategy."""
    zmq = pytest.importorskip("zmq")
    srv_pub, srv_sec = zmq.curve_keypair()
    cli_pub, cli_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "keys", "srv", srv_pub, srv_sec)

    sh = RecordingServerHandler()
    opts = TransportOptions(
        auth_timeout_ms=2000,
        zmq=ZmqServerSettings(
            public_key_file=str(pub_f),
            secret_key_file=str(sec_f),
            client_curve_keys=((cli_pub.decode("ascii"), "alpha1"),),
            pool="remote",
        ),
    )
    srv = registry.create_server("zmq+tcp://127.0.0.1:0", opts, sh, allowed_schemes=NB_SCHEMES)
    await srv.start()
    try:
        cli = registry.create_client(
            srv.bound_address,
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=srv_pub.decode("ascii"),
                    public_key=cli_pub.decode("ascii"),
                    secret_key=cli_sec.decode("ascii"),
                )
            ),
            RecordingClientHandler(),
            allowed_schemes=NB_SCHEMES,
        )
        await cli.connect(2.0)
        cli.send(b"probe", Prio.HI)
        await wait_until(lambda: len(sh.connected) == 1)
        sec = sh.connected[0].security()
        assert sec.transport == "zmq+tcp"
        assert sec.encrypted is True
        assert sec.effective_ip == "127.0.0.1"
        assert sec.cb_type == "qgw-curve-server-key"
        assert sec.cb_candidates == (zmq.utils.z85.decode(srv_pub),)
        assert sec.curve_client_key == cli_pub.decode("ascii")
        assert sec.curve_strategy_id == "alpha1"
        assert cli.security().cb_type == "qgw-curve-server-key"
        assert cli.security().cb_candidates == sec.cb_candidates
        cli.close("done")
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_34_loopback_plaintext_security_context() -> None:
    """T-NB-ZMQ-34: loopback plaintext ZMQ session reports encrypted=False, loopback=True, cb_type=none."""
    pytest.importorskip("zmq")
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0", TransportOptions(auth_timeout_ms=2000), sh, allowed_schemes=NB_SCHEMES
    )
    await srv.start()
    try:
        cli = registry.create_client(
            srv.bound_address, TransportOptions(), RecordingClientHandler(), allowed_schemes=NB_SCHEMES
        )
        await cli.connect(2.0)
        cli.send(b"probe", Prio.HI)
        await wait_until(lambda: len(sh.connected) == 1)
        sec = sh.connected[0].security()
        assert sec.transport == "zmq+tcp"
        assert sec.encrypted is False
        assert sec.loopback is True
        assert sec.cb_type == "none"
        assert sec.cb_candidates == ()
        assert sec.curve_client_key is None
        assert sec.curve_strategy_id is None
        cli.close("done")
    finally:
        await srv.stop(0.2)


# ============================================================================================== T-NB-ZMQ-35..38


async def test_nb_zmq_35_disconnect_mid_handshake_releases_ticket() -> None:
    """T-NB-ZMQ-35: peer passes ZAP and disconnects before sending any frame -> ticket released once on disconnect."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    clock = FakeClock()
    limiter = ConnectionLimiter(max_total=8, max_preauth=4, max_per_ip=4, clock=clock)
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(auth_timeout_ms=500),
        RecordingServerHandler(),
        limiter=limiter,
        clock=clock,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    ctx = zmq_asyncio.Context()
    dealer = ctx.socket(zmq.DEALER)
    try:
        ep = Endpoint.parse(srv.bound_address)
        dealer.connect(f"tcp://{ep.url_host}:{ep.port}")
        await wait_until(lambda: limiter._preauth == 1 and limiter._total == 1)
        dealer.close(linger=0)
        await wait_until(lambda: limiter._preauth == 0 and limiter._total == 0)
        clock.advance(0.6)
        srv.tick(clock.mono())
        assert limiter._preauth == 0 and limiter._total == 0
        assert srv.metrics_snapshot().get("nb_preauth_timeout_total{transport=zmq+tcp}", 0) == 0
    finally:
        dealer.close(linger=0)
        ctx.destroy(linger=0)
        await srv.stop(0.2)


async def test_nb_zmq_36_logical_close_without_disconnect_keeps_ticket() -> None:
    """T-NB-ZMQ-36: logical close without TCP disconnect keeps ticket occupied until peer actually closes."""
    pytest.importorskip("zmq")
    limiter = ConnectionLimiter(max_total=8, max_preauth=8, max_per_ip=8)
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(auth_timeout_ms=5000),
        sh,
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    try:
        ch = RecordingClientHandler()
        cli = registry.create_client(srv.bound_address, TransportOptions(), ch, allowed_schemes=NB_SCHEMES)
        await cli.connect(2.0)
        cli.send(b"hi", Prio.HI)
        await wait_until(lambda: len(sh.connected) == 1)
        sess = sh.connected[0]
        sess.mark_authenticated()
        assert limiter._total == 1 and limiter._preauth == 0

        # Server logically closes session while client keeps TCP open.
        sess.close("replaced", terminal=b"bye")
        await wait_until(lambda: ch.frames == [b"bye"])
        await asyncio.sleep(0.05)
        assert limiter._total == 1  # ticket remains occupied while peer TCP stays open

        # Now client actually closes TCP -> ticket released.
        cli.close("done")
        await wait_until(lambda: limiter._total == 0)
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_37_silent_peer_preauth_deadline_metric() -> None:
    """T-NB-ZMQ-37: silent peer past preauth deadline increments metric once, drops late frames, and holds ticket
    until actual TCP disconnect (preventing silent-peer cap bypass)."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    clock = FakeClock()
    limiter = ConnectionLimiter(max_total=8, max_preauth=4, max_per_ip=2, clock=clock)
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(auth_timeout_ms=400),
        sh,
        limiter=limiter,
        clock=clock,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    ctx = zmq_asyncio.Context()
    d1 = ctx.socket(zmq.DEALER)
    d2 = ctx.socket(zmq.DEALER)
    d3 = ctx.socket(zmq.DEALER)
    for d in (d1, d2, d3):
        d.setsockopt(zmq.LINGER, 0)
        d.setsockopt(zmq.RECONNECT_IVL, -1)
    try:
        ep = Endpoint.parse(srv.bound_address)
        target = f"tcp://{ep.url_host}:{ep.port}"
        d1.connect(target)
        d2.connect(target)
        await wait_until(lambda: limiter._preauth == 2 and limiter._total == 2)
        clock.advance(0.45)
        srv.tick(clock.mono())
        # Both timed out once, yet tickets MUST remain occupied while TCP stays open.
        assert srv.metrics_snapshot().get("nb_preauth_timeout_total{transport=zmq+tcp}") == 2
        assert limiter._preauth == 2 and limiter._total == 2

        # A 3rd silent/live peer from the same source must still be rejected by max_per_ip=2.
        d3.connect(target)
        await wait_until(lambda: limiter.rejected_counts.get("max_per_ip", 0) >= 1)
        assert limiter._total == 2

        # Late frame from timed-out peer is dropped (never admitted to protocol layer).
        await d1.send(b"late-hello")
        await wait_until(lambda: srv.metrics_snapshot().get("nb_zmq_tombstone_dropped_total", 0) >= 1)
        assert sh.connected == []

        # Actual TCP disconnects release each ticket exactly once.
        d1.close(linger=0)
        d2.close(linger=0)
        d3.close(linger=0)
        await wait_until(lambda: limiter._preauth == 0 and limiter._total == 0)
    finally:
        for d in (d1, d2, d3):
            d.close(linger=0)
        ctx.destroy(linger=0)
        await srv.stop(0.2)


async def test_nb_zmq_38_thousand_connect_disconnect_cycles_zero_leak() -> None:
    """T-NB-ZMQ-38: 1000 connect/send/disconnect cycles leave pool counters at zero."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    limiter = ConnectionLimiter(max_total=256, max_preauth=256, max_per_ip=256)
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(auth_timeout_ms=5000),
        sh,
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    ctx = zmq_asyncio.Context()
    ep = Endpoint.parse(srv.bound_address)
    target = f"tcp://{ep.url_host}:{ep.port}"
    try:
        batch = 50
        for start_idx in range(0, 1000, batch):
            sockets = []
            for i in range(batch):
                d = ctx.socket(zmq.DEALER)
                d.setsockopt(zmq.LINGER, 0)
                d.connect(target)
                await d.send(f"c{start_idx + i}".encode())
                sockets.append(d)
            await wait_until(lambda target_n=start_idx + batch: len(sh.frames) >= target_n, timeout=5.0)
            for d in sockets:
                d.close(linger=0)
            await wait_until(lambda: limiter._total == 0, timeout=5.0)
        assert limiter._total == 0 and limiter._preauth == 0 and limiter._per_ip == {}
    finally:
        ctx.term()
        await srv.stop(0.2)


# ============================================================================================== T-NB-ZMQ-40..42


async def test_nb_zmq_40_slow_reader_hi_zero_loss() -> None:
    """T-NB-ZMQ-40: slow reader pausing client reads receives all 100 HI order_update frames in order."""
    pytest.importorskip("zmq")
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            hi_queue_max_bytes=16 << 20,
            zmq=ZmqServerSettings(sndhwm=4, rcvhwm=64),
        ),
        sh,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    try:
        ch = RecordingClientHandler()
        cli = registry.create_client(
            srv.bound_address,
            TransportOptions(zmq_client=ZmqClientSettings(rcvhwm=4)),
            ch,
            allowed_schemes=NB_SCHEMES,
        )
        await cli.connect(2.0)
        cli.send(b"init", Prio.HI)
        await wait_until(lambda: len(sh.connected) == 1)
        sess = sh.connected[0]

        cli.pause_reading()
        expected = [f"order_update:{i:03d}:".encode() + b"x" * 16384 for i in range(100)]
        for frame in expected:
            assert sess.send(frame, Prio.HI)
            await asyncio.sleep(0.001)
        cli.resume_reading()
        await wait_until(lambda: len(ch.frames) == 100, timeout=5.0)
        assert ch.frames == expected
        cli.close("done")
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_41_hi_backlog_overflow_slow_consumer() -> None:
    """T-NB-ZMQ-41: HI queue exceeding hi_queue_max_bytes closes session with slow_consumer."""
    pytest.importorskip("zmq")
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            hi_queue_max_bytes=256 * 1024,
            zmq=ZmqServerSettings(sndhwm=2, rcvhwm=64),
        ),
        sh,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    try:
        ch = RecordingClientHandler()
        cli = registry.create_client(
            srv.bound_address,
            TransportOptions(zmq_client=ZmqClientSettings(rcvhwm=2)),
            ch,
            allowed_schemes=NB_SCHEMES,
        )
        await cli.connect(2.0)
        cli.send(b"init", Prio.HI)
        await wait_until(lambda: len(sh.connected) == 1)
        sess = sh.connected[0]

        cli.pause_reading()
        closed_hit = False
        for i in range(1024):
            if not sess.send(f"{i:04d}".encode() + b"H" * 32768, Prio.HI):
                closed_hit = True
                break
            if i % 64 == 63:
                await asyncio.sleep(0.001)
        assert closed_hit and sess.closed
        await wait_until(lambda: sh.disconnected == [(sess, "slow_consumer")])
        cli.close("done")
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_42_lo_flood_hi_latency_vs_tcp() -> None:
    """T-NB-ZMQ-42: under LO flood, ZMQ HI write-to-wire p99 is <= 2x tcp baseline (with minimum floor)."""
    pytest.importorskip("zmq")

    async def measure(scheme: str) -> float:
        sh = RecordingServerHandler()
        srv = registry.create_server(
            f"{scheme}://127.0.0.1:0",
            TransportOptions(auth_timeout_ms=5000),
            sh,
            allowed_schemes=NB_SCHEMES,
        )
        await srv.start()
        cli = registry.create_client(
            srv.bound_address, TransportOptions(), RecordingClientHandler(), allowed_schemes=NB_SCHEMES
        )
        lat: list[float] = []
        sent_at: list[float] = [0.0] * 200
        stop = asyncio.Event()
        try:
            await cli.connect(2.0)
            if scheme == "zmq+tcp":
                cli.send(b"init", Prio.HI)
            await wait_until(lambda: len(sh.connected) == 1)
            sess: Any = sh.connected[0]
            orig_write = sess._write_frame

            def timed_write(frame: bytes) -> None:
                orig_write(frame)
                if frame.startswith(b"HI:"):
                    lat.append(time.perf_counter() - sent_at[int(frame[3:9])])

            sess._write_frame = timed_write

            async def flood() -> None:
                i = 0
                while not stop.is_set():
                    for _ in range(100):
                        sess.send(b"Q" * 256, Prio.LO, coalesce_key=f"q:{i % 1000}")
                        i += 1
                    await asyncio.sleep(0)

            ft = asyncio.create_task(flood())
            await asyncio.sleep(0.05)
            for n in range(200):
                sent_at[n] = time.perf_counter()
                assert sess.send(b"HI:%06d" % n + b"r" * 64, Prio.HI)
                await asyncio.sleep(0.001)
            await wait_until(lambda: len(lat) == 200, timeout=5.0)
            stop.set()
            await ft
        finally:
            stop.set()
            cli.close("done")
            await srv.stop(0.2)
        lat.sort()
        return lat[math.ceil(0.99 * len(lat)) - 1]

    tcp_p99 = await measure("tcp")
    zmq_p99 = await measure("zmq+tcp")
    # Allow a 1 ms noise floor on sub-millisecond loopback machines.
    assert zmq_p99 <= max(2.0 * tcp_p99, 0.001), f"zmq_p99={zmq_p99:.6f}s tcp_p99={tcp_p99:.6f}s"


# ============================================================================================== T-NB-ZMQ-43..46


async def test_nb_zmq_43_superseded_tombstone_drops_and_counts() -> None:
    """T-NB-ZMQ-43: frames from a logically closed peer are dropped by tombstone and counted."""
    pytest.importorskip("zmq")
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0", TransportOptions(auth_timeout_ms=5000), sh, allowed_schemes=NB_SCHEMES
    )
    await srv.start()
    try:
        ch = RecordingClientHandler()
        cli = registry.create_client(srv.bound_address, TransportOptions(), ch, allowed_schemes=NB_SCHEMES)
        await cli.connect(2.0)
        cli.send(b"first", Prio.HI)
        await wait_until(lambda: len(sh.connected) == 1)
        sess = sh.connected[0]
        sess.mark_authenticated()
        sess.close("superseded", terminal=b"bye")
        await wait_until(lambda: ch.frames == [b"bye"])

        # Stubborn peer keeps sending frames on the same socket.
        cli.send(b"stale-rpc-1", Prio.HI)
        cli.send(b"stale-rpc-2", Prio.HI)
        await wait_until(lambda: srv.metrics_snapshot().get("nb_zmq_tombstone_dropped_total", 0) >= 2)
        assert [f for _, f in sh.frames] == [b"first"]
        cli.close("done")
    finally:
        await srv.stop(0.2)


async def test_nb_zmq_44_zmtp_heartbeat_disconnects_dead_peer() -> None:
    """T-NB-ZMQ-44: dead peer (blackholed TCP after connect) closes session and releases ticket <= 2*hb_timeout."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    hb_timeout_ms = 400
    limiter = ConnectionLimiter(max_total=8, max_preauth=8, max_per_ip=8)
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            zmq=ZmqServerSettings(heartbeat_ivl_ms=100, hb_timeout_ms=hb_timeout_ms),
        ),
        sh,
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    ep = Endpoint.parse(srv.bound_address)

    blackhole = False
    relay_tasks: list[asyncio.Task[None]] = []
    relay_writers: list[asyncio.StreamWriter] = []
    server_eof = asyncio.Event()

    async def pipe(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, is_up: bool) -> None:
        try:
            while True:
                data = await reader.read(4096)
                if not data:
                    if not is_up:
                        server_eof.set()
                    break
                if blackhole:
                    await asyncio.sleep(0.05)
                    continue
                writer.write(data)
                await writer.drain()
        except Exception:
            if not is_up:
                server_eof.set()

    async def handle_conn(c_reader: asyncio.StreamReader, c_writer: asyncio.StreamWriter) -> None:
        s_reader, s_writer = await asyncio.open_connection(ep.host, ep.port)
        relay_writers.extend([c_writer, s_writer])
        relay_tasks.append(asyncio.create_task(pipe(c_reader, s_writer, True)))
        relay_tasks.append(asyncio.create_task(pipe(s_reader, c_writer, False)))

    proxy = await asyncio.start_server(handle_conn, "127.0.0.1", 0)
    proxy_port = proxy.sockets[0].getsockname()[1]
    ctx = zmq_asyncio.Context()
    dealer = ctx.socket(zmq.DEALER)
    dealer.setsockopt(zmq.LINGER, 0)
    dealer.setsockopt(zmq.HEARTBEAT_IVL, 0)  # disable client-side HB so only server HB drives disconnect
    try:
        dealer.connect(f"tcp://127.0.0.1:{proxy_port}")
        await dealer.send(b"hello")
        await wait_until(lambda: len(sh.connected) == 1)
        sess = sh.connected[0]
        sess.mark_authenticated()
        assert limiter._total == 1

        # Blackhole all further TCP bytes in both directions without closing TCP.
        blackhole = True
        t0 = time.monotonic()
        await asyncio.wait_for(server_eof.wait(), timeout=2.0)
        elapsed = time.monotonic() - t0
        assert elapsed <= 2.0 * (hb_timeout_ms / 1000.0) + 0.3
        await wait_until(lambda: sess.closed and limiter._total == 0, timeout=1.0)
    finally:
        blackhole = False
        for t in relay_tasks:
            t.cancel()
        if relay_tasks:
            await asyncio.gather(*relay_tasks, return_exceptions=True)
        for w in relay_writers:
            w.close()
        proxy.close()
        await proxy.wait_closed()
        dealer.close(linger=0)
        ctx.term()
        await srv.stop(0.2)


async def test_nb_zmq_45_tombstone_table_capacity_eviction() -> None:
    """T-NB-ZMQ-45: tombstone table stays bounded and evicts oldest cleanly at capacity."""
    pytest.importorskip("zmq")
    limiter = ConnectionLimiter(max_total=8, max_preauth=8, max_per_ip=8)
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(auth_timeout_ms=5000),
        sh,
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    srv._tombstone_cap = 2  # type: ignore[attr-defined]
    await srv.start()
    clients = []
    try:
        for i in range(3):
            ch = RecordingClientHandler()
            cli = registry.create_client(srv.bound_address, TransportOptions(), ch, allowed_schemes=NB_SCHEMES)
            await cli.connect(2.0)
            cli.send(f"c{i}".encode(), Prio.HI)
            await wait_until(lambda n=i + 1: len(sh.connected) == n)
            sess = sh.connected[-1]
            sess.mark_authenticated()
            sess.close("replaced", terminal=b"bye")
            await wait_until(lambda c=ch: c.frames == [b"bye"])
            clients.append(cli)
            assert len(srv._tombstones) <= 2  # type: ignore[attr-defined]
        assert srv.metrics_snapshot().get("nb_zmq_tombstone_evicted_total", 0) >= 1
        assert limiter._total == 2
    finally:
        for c in clients:
            c.close("done")
        await srv.stop(0.2)


async def test_nb_zmq_46_dealer_wrong_server_key_fails_handshake_without_sending(tmp_path: Path) -> None:
    """T-NB-ZMQ-46: DEALER configured with wrong server CURVE key fails handshake and sends 0 northbound frames."""
    zmq = pytest.importorskip("zmq")
    srv_pub, srv_sec = zmq.curve_keypair()
    wrong_pub, _wrong_sec = zmq.curve_keypair()
    cli_pub, cli_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "keys", "srv", srv_pub, srv_sec)

    sh = RecordingServerHandler()
    opts = TransportOptions(
        auth_timeout_ms=2000,
        zmq=ZmqServerSettings(
            public_key_file=str(pub_f),
            secret_key_file=str(sec_f),
            client_curve_keys=((cli_pub.decode("ascii"), "alpha1"),),
            pool="remote",
        ),
    )
    srv = registry.create_server("zmq+tcp://127.0.0.1:0", opts, sh, allowed_schemes=NB_SCHEMES)
    await srv.start()
    try:
        cli = registry.create_client(
            srv.bound_address,
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=wrong_pub.decode("ascii"),
                    public_key=cli_pub.decode("ascii"),
                    secret_key=cli_sec.decode("ascii"),
                )
            ),
            RecordingClientHandler(),
            allowed_schemes=NB_SCHEMES,
        )
        with pytest.raises((ConnectionError, TimeoutError)):
            await cli.connect(1.0)
        assert cli.send(b"must-not-send", Prio.HI) is False
        cli.close("done")
        await asyncio.sleep(0.05)
        assert sh.connected == [] and sh.frames == []
    finally:
        await srv.stop(0.2)


# ============================================================================================== T-NB-ZMQ-50..53


async def _zmq_nb_handshake(
    cli: Any,
    ch: RecordingClientHandler,
    *,
    strategy_id: str,
    secret: str,
    channel_mode: str | None = None,
    wrong_proof: bool = False,
) -> tuple[str, dict[str, Any], Any]:
    """Perform one raw qgw-nb/1 JSON handshake over an already-connected ClientTransport."""
    import msgspec
    from qmt_gateway.constants import MSG_HELLO
    from qmt_gateway.protocol import nb_auth
    from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope

    await wait_until(lambda: len(ch.frames) >= 1)
    chal_env, _ = decode_envelope(ch.frames[0])
    assert chal_env.t == "challenge"
    chal = msgspec.json.decode(bytes(chal_env.p or b"{}"))
    cb_type = chal["cb_type"]
    sec = cli.security()
    cb_data = sec.cb_candidates[0] if cb_type != "none" and sec.cb_candidates else b""

    c_nonce = nb_auth.new_nonce()
    params = nb_auth.params_string(
        accounts=None,
        last_seq_map=None,
        seq_epoch=None,
        codecs=["msgpack", "json"],
        channel_mode=channel_mode,
        max_frame_bytes=None,
    )
    t_c = nb_auth.client_transcript(
        proto=chal["proto"],
        gateway_id=chal["gateway_id"],
        server_nonce=nb_auth.b64url_decode_32(chal["server_nonce"]),
        server_codecs=chal["codecs"],
        auth=chal["auth"],
        cb_type=cb_type,
        cb_data=cb_data,
        client_nonce=c_nonce,
        strategy_id=strategy_id,
        client_instance_id="inst-zmq-50-test",
        params=params,
    )
    key = nb_auth.derive_key(secret if not wrong_proof else secret + "_wrong")
    hello_p: dict[str, Any] = {
        "strategy_id": strategy_id,
        "client_instance_id": "inst-zmq-50-test",
        "client_nonce": nb_auth.b64url_encode(c_nonce),
        "codecs": ["msgpack", "json"],
        "proof": nb_auth.b64url_encode(nb_auth.client_proof(key, t_c)),
    }
    if channel_mode is not None:
        hello_p["channel_mode"] = channel_mode
    cli.send(encode_envelope(codec=CODEC_JSON, t=MSG_HELLO, ts_us=1, p=hello_p), Prio.HI)
    await wait_until(lambda: len(ch.frames) >= 2)
    resp_env, _ = decode_envelope(ch.frames[1])
    p_dict = msgspec.json.decode(bytes(resp_env.p)) if resp_env.p else {}
    return resp_env.t, p_dict, resp_env.e


async def test_nb_zmq_50_curve_mitm_rejected(tmp_path: Path) -> None:
    """T-NB-ZMQ-50: MITM terminating CURVE with another keypair and forwarding frames fails server proof."""
    zmq = pytest.importorskip("zmq")
    from qmt_gateway.constants import E_AUTH_FAILED, MSG_HELLO_ACK
    from qmt_gateway.northbound.runtime import start_northbound
    from qmt_gateway.service import GatewayService

    srv_pub, srv_sec = zmq.curve_keypair()
    mitm_pub, mitm_sec = zmq.curve_keypair()
    cli_pub, cli_sec = zmq.curve_keypair()
    srv_pub_f, srv_sec_f = _write_curve_files(tmp_path / "srv", "srv", srv_pub, srv_sec)
    mitm_pub_f, mitm_sec_f = _write_curve_files(tmp_path / "mitm", "mitm", mitm_pub, mitm_sec)

    cfg = build_config(
        tmp_path / "gw.db",
        listeners=[
            {
                "url": "zmq+tcp://127.0.0.1:0",
                "zmq": {"curve": {"public_key_file": str(srv_pub_f), "secret_key_file": str(srv_sec_f)}},
            }
        ],
        strategies={"alpha1": {"zmq_curve_public_keys": [cli_pub.decode("ascii")]}},
    )
    svc = await GatewayService.start(cfg, run_ticker=True)
    nb = await start_northbound(svc, cfg, run_ticker=True)
    assert nb is not None
    nb.hub.fail_delay_range = (0.0, 0.0)

    # MITM server relays messages to the real Gateway via its own CURVE DEALER client.
    mitm_sh = RecordingServerHandler()
    mitm_srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            zmq=ZmqServerSettings(
                public_key_file=str(mitm_pub_f),
                secret_key_file=str(mitm_sec_f),
                client_curve_keys=((cli_pub.decode("ascii"), "alpha1"),),
                pool="remote",
            ),
        ),
        mitm_sh,
        allowed_schemes=NB_SCHEMES,
    )
    await mitm_srv.start()

    upstream_ch = RecordingClientHandler()
    upstream_cli = registry.create_client(
        nb.bound_addresses[0],
        TransportOptions(
            zmq_client=ZmqClientSettings(
                server_public_key=srv_pub.decode("ascii"),
                public_key=cli_pub.decode("ascii"),
                secret_key=cli_sec.decode("ascii"),
            )
        ),
        upstream_ch,
        allowed_schemes=NB_SCHEMES,
    )
    await upstream_cli.connect(2.0)

    async def _relay() -> None:
        upstream_ch_idx = 0
        mitm_sh_idx = 0
        while True:
            while upstream_ch_idx < len(upstream_ch.frames) and mitm_sh.connected:
                mitm_sh.connected[0].send(upstream_ch.frames[upstream_ch_idx], Prio.HI)
                upstream_ch_idx += 1
            while mitm_sh_idx < len(mitm_sh.frames):
                upstream_cli.send(mitm_sh.frames[mitm_sh_idx][1], Prio.HI)
                mitm_sh_idx += 1
            await asyncio.sleep(0.005)

    relay_task = asyncio.create_task(_relay())
    cli_ch = RecordingClientHandler()
    cli = registry.create_client(
        mitm_srv.bound_address,
        TransportOptions(
            zmq_client=ZmqClientSettings(
                server_public_key=mitm_pub.decode("ascii"),
                public_key=cli_pub.decode("ascii"),
                secret_key=cli_sec.decode("ascii"),
            )
        ),
        cli_ch,
        allowed_schemes=NB_SCHEMES,
    )
    try:
        await cli.connect(2.0)
        await wait_until(lambda: len(cli_ch.frames) >= 1)
        chal_env, _ = decode_envelope(cli_ch.frames[0])
        assert chal_env.t == "challenge"
        # Wait: real server is already in PREAUTH; client computes proof using mitm_pub (what client connected to).
        from qmt_gateway.constants import MSG_HELLO
        from qmt_gateway.protocol import nb_auth
        from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope
        import msgspec

        chal = msgspec.json.decode(bytes(chal_env.p or b"{}"))
        c_nonce = nb_auth.new_nonce()
        params = nb_auth.params_string(
            accounts=None,
            last_seq_map=None,
            seq_epoch=None,
            codecs=["msgpack", "json"],
            channel_mode=None,
            max_frame_bytes=None,
        )
        t_c = nb_auth.client_transcript(
            proto=chal["proto"],
            gateway_id=chal["gateway_id"],
            server_nonce=nb_auth.b64url_decode_32(chal["server_nonce"]),
            server_codecs=chal["codecs"],
            auth=chal["auth"],
            cb_type="qgw-curve-server-key",
            cb_data=zmq.utils.z85.decode(mitm_pub),
            client_nonce=c_nonce,
            strategy_id="alpha1",
            client_instance_id="inst-zmq-50-mitm",
            params=params,
        )
        key = nb_auth.derive_key(secret_for("alpha1"))
        cli.send(
            encode_envelope(
                codec=CODEC_JSON,
                t=MSG_HELLO,
                ts_us=1,
                p={
                    "strategy_id": "alpha1",
                    "client_instance_id": "inst-zmq-50-mitm",
                    "client_nonce": nb_auth.b64url_encode(c_nonce),
                    "codecs": ["msgpack", "json"],
                    "proof": nb_auth.b64url_encode(nb_auth.client_proof(key, t_c)),
                },
            ),
            Prio.HI,
        )
        await wait_until(lambda: len(cli_ch.frames) >= 2)
        resp_env, _ = decode_envelope(cli_ch.frames[1])
        assert resp_env.t == MSG_AUTH_FAIL and resp_env.e is not None and resp_env.e.code == E_AUTH_FAILED

        # Positive control: connecting directly with real srv_pub completes full handshake -> hello_ack.
        ok_ch = RecordingClientHandler()
        ok_cli = registry.create_client(
            nb.bound_addresses[0],
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=srv_pub.decode("ascii"),
                    public_key=cli_pub.decode("ascii"),
                    secret_key=cli_sec.decode("ascii"),
                )
            ),
            ok_ch,
            allowed_schemes=NB_SCHEMES,
        )
        await ok_cli.connect(2.0)
        ok_t, ok_p, ok_e = await _zmq_nb_handshake(
            ok_cli, ok_ch, strategy_id="alpha1", secret=secret_for("alpha1")
        )
        assert ok_t == MSG_HELLO_ACK and ok_e is None and ok_p.get("session_id")
        assert nb.hub.metrics.get("nb_auth_fail_total", reason="proof") >= 1.0
        ok_cli.close("done")
        assert MSG_HELLO_ACK != resp_env.t
    finally:
        relay_task.cancel()
        await asyncio.gather(relay_task, return_exceptions=True)
        cli.close("done")
        upstream_cli.close("done")
        await mitm_srv.stop(0.2)
        await nb.stop(0.5)
        await svc.stop(grace_s=0.2)


async def test_nb_zmq_51_borrowed_curve_key_rejected(tmp_path: Path) -> None:
    """T-NB-ZMQ-51: client holding alpha1's CURVE key cannot authenticate as beta2 even with beta2's secret."""
    zmq = pytest.importorskip("zmq")
    from qmt_gateway.constants import E_AUTH_FAILED
    from qmt_gateway.northbound.runtime import start_northbound
    from qmt_gateway.service import GatewayService

    srv_pub, srv_sec = zmq.curve_keypair()
    cli_a_pub, cli_a_sec = zmq.curve_keypair()
    cli_b_pub, _cli_b_sec = zmq.curve_keypair()
    srv_pub_f, srv_sec_f = _write_curve_files(tmp_path / "srv", "srv", srv_pub, srv_sec)

    cfg = build_config(
        tmp_path / "gw.db",
        listeners=[
            {
                "url": "zmq+tcp://127.0.0.1:0",
                "zmq": {"curve": {"public_key_file": str(srv_pub_f), "secret_key_file": str(srv_sec_f)}},
            }
        ],
        strategies={
            "alpha1": {"zmq_curve_public_keys": [cli_a_pub.decode("ascii")]},
            "beta2": {"zmq_curve_public_keys": [cli_b_pub.decode("ascii")]},
        },
    )
    svc = await GatewayService.start(cfg, run_ticker=True)
    nb = await start_northbound(svc, cfg, run_ticker=True)
    assert nb is not None
    nb.hub.fail_delay_range = (0.0, 0.0)

    # End-to-end over real CURVE ZmqClientTransport -> ZmqSessionServerTransport -> NorthboundHub.
    ch = RecordingClientHandler()
    cli = registry.create_client(
        nb.bound_addresses[0],
        TransportOptions(
            zmq_client=ZmqClientSettings(
                server_public_key=srv_pub.decode("ascii"),
                public_key=cli_a_pub.decode("ascii"),
                secret_key=cli_a_sec.decode("ascii"),
            )
        ),
        ch,
        allowed_schemes=NB_SCHEMES,
    )
    try:
        await cli.connect(2.0)
        resp_t, _p, err = await _zmq_nb_handshake(
            cli, ch, strategy_id="beta2", secret=secret_for("beta2")
        )
        assert resp_t == MSG_AUTH_FAIL
        assert err is not None and err.code == E_AUTH_FAILED
        assert "alpha1" not in (err.msg or "") and "alpha1" not in str(err.data or "")
        assert nb.hub.metrics.get("nb_auth_fail_total", reason="pin") >= 1.0
        assert "beta2" not in nb.hub.active and "alpha1" not in nb.hub.active
    finally:
        cli.close("done")
        await nb.stop(0.5)
        await svc.stop(grace_s=0.2)


async def test_nb_zmq_52_split_without_quote_channel_or_curve_key(tmp_path: Path) -> None:
    """T-NB-ZMQ-52: split is rejected with E_INVALID_PARAM{supported:[multiplexed]} if unconfigured or missing key."""
    from qmt_gateway.constants import E_INVALID_PARAM
    from qmt_gateway.northbound.runtime import start_northbound
    from qmt_gateway.service import GatewayService
    from tests.helpers.nb_client import HandshakeRejected, NbTestClient

    # (a) quote_channel not configured
    cfg_no_qc = build_config(tmp_path / "gw1.db", listeners=[{"url": "tcp://127.0.0.1:0"}])
    svc1 = await GatewayService.start(cfg_no_qc, run_ticker=True)
    nb1 = await start_northbound(svc1, cfg_no_qc, run_ticker=True)
    assert nb1 is not None
    cli1 = NbTestClient(nb1.bound_addresses[0])
    try:
        await cli1.connect()
        with pytest.raises(HandshakeRejected) as exc1:
            await cli1.handshake("alpha1", secret_for("alpha1"), channel_mode="split")
        assert exc1.value.code == E_INVALID_PARAM
        assert exc1.value.data == {"supported": ["multiplexed"]}
    finally:
        cli1.close()
        await nb1.stop(0.5)
        await svc1.stop(grace_s=0.2)

    # (b) CURVE quote_channel configured: alpha1 has no key (rejected), beta2 has key (accepted)
    zmq = pytest.importorskip("zmq")
    q_pub, q_sec = zmq.curve_keypair()
    c_pub, _ = zmq.curve_keypair()
    q_pub_f, q_sec_f = _write_curve_files(tmp_path / "qc", "qc", q_pub, q_sec)

    cfg_qc = build_config(
        tmp_path / "gw2.db",
        listeners=[{"url": "tcp://127.0.0.1:0"}],
        northbound={
            "quote_channel": {
                "url": "zmqpub+tcp://127.0.0.1:0",
                "curve": {"public_key_file": str(q_pub_f), "secret_key_file": str(q_sec_f)},
            }
        },
        strategies={
            "alpha1": {"zmq_curve_public_keys": []},
            "beta2": {"zmq_curve_public_keys": [c_pub.decode("ascii")]},
        },
    )
    svc2 = await GatewayService.start(cfg_qc, run_ticker=True)
    nb2 = await start_northbound(svc2, cfg_qc, run_ticker=True)
    assert nb2 is not None
    cli_a = NbTestClient(nb2.bound_addresses[0])
    cli_b = NbTestClient(nb2.bound_addresses[0])
    try:
        await cli_a.connect()
        with pytest.raises(HandshakeRejected) as exc_a:
            await cli_a.handshake("alpha1", secret_for("alpha1"), channel_mode="split")
        assert exc_a.value.code == E_INVALID_PARAM
        assert exc_a.value.data == {"supported": ["multiplexed"]}

        await cli_b.connect()
        ack_b = await cli_b.handshake("beta2", secret_for("beta2"), channel_mode="split")
        assert ack_b["session_id"]
    finally:
        cli_a.close()
        cli_b.close()
        await nb2.stop(0.5)
        await svc2.stop(grace_s=0.2)


async def test_nb_zmq_53_wrong_proof_hides_supported_modes(tmp_path: Path) -> None:
    """T-NB-ZMQ-53: requesting split with an invalid proof returns E_AUTH_FAILED without leaking supported."""
    from qmt_gateway.constants import E_AUTH_FAILED
    from qmt_gateway.northbound.runtime import start_northbound
    from qmt_gateway.service import GatewayService
    from tests.helpers.nb_client import HandshakeRejected, NbTestClient

    cfg = build_config(tmp_path / "gw.db", listeners=[{"url": "tcp://127.0.0.1:0"}])
    svc = await GatewayService.start(cfg, run_ticker=True)
    nb = await start_northbound(svc, cfg, run_ticker=True)
    assert nb is not None
    nb.hub.fail_delay_range = (0.0, 0.0)
    cli = NbTestClient(nb.bound_addresses[0])
    try:
        await cli.connect()
        with pytest.raises(HandshakeRejected) as exc:
            await cli.handshake("alpha1", secret_for("alpha1") + "_bad", channel_mode="split")
        assert exc.value.code == E_AUTH_FAILED
        assert exc.value.data is None
    finally:
        cli.close()
        await nb.stop(0.5)
        await svc.stop(grace_s=0.2)


# ============================================================================================== Regressions


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX file permission & UID checks")
async def test_zmq_curve_secret_key_permissions_and_uid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CURVE secret key must be <=0600 and owned by current effective UID; errors never echo key text."""
    zmq = pytest.importorskip("zmq")
    from qmt_gateway.errors import ConfigError
    from qmt_gateway.transport.zmq_nb import load_curve_key

    srv_pub, srv_sec = zmq.curve_keypair()
    sec_text = srv_sec.decode("ascii")
    pub_f, sec_f = _write_curve_files(tmp_path / "perm", "srv", srv_pub, srv_sec)

    # 0644 and 0640 must both fail without echoing secret key.
    for bad_mode in (0o644, 0o640, 0o700):
        os.chmod(sec_f, bad_mode)
        with pytest.raises(ConfigError, match="0600") as exc_info:
            load_curve_key(str(sec_f), is_secret=True, label="zmq.curve.secret_key_file")
        assert sec_text not in str(exc_info.value)

    # Restore 0600 and test wrong UID ownership (e.g. root when non-root, or uid+1).
    os.chmod(sec_f, 0o600)
    real_stat = os.stat

    class _FakeStat:
        def __init__(self, orig: os.stat_result) -> None:
            self.st_mode = orig.st_mode
            self.st_uid = orig.st_uid + 1

    monkeypatch.setattr(os, "stat", lambda p, *a, **kw: _FakeStat(real_stat(p, *a, **kw)))
    with pytest.raises(ConfigError, match="current user") as uid_exc:
        load_curve_key(str(sec_f), is_secret=True, label="zmq.curve.secret_key_file")
    assert sec_text not in str(uid_exc.value)
    monkeypatch.undo()

    # Positive control: 0600 owned by current UID succeeds, and server starts cleanly.
    loaded_z85, loaded_raw = load_curve_key(str(sec_f), is_secret=True)
    assert loaded_z85 == sec_text and len(loaded_raw) == 32
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=2000,
            zmq=ZmqServerSettings(public_key_file=str(pub_f), secret_key_file=str(sec_f), pool="remote"),
        ),
        RecordingServerHandler(),
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    await srv.stop(0.1)


async def test_zmq_router_fd_reuse_not_poisoned_by_probes_or_denials(tmp_path: Path) -> None:
    """P0-2 regression: raw TCP probes and ZAP-denied disconnects must never poison reused fds."""
    import socket

    zmq = pytest.importorskip("zmq")
    srv_pub, srv_sec = zmq.curve_keypair()
    ok_pub, ok_sec = zmq.curve_keypair()
    bad_pub, bad_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "p02", "srv", srv_pub, srv_sec)

    limiter = ConnectionLimiter(max_total=8, max_preauth=8, max_per_ip=8)
    sh = RecordingServerHandler(echo=True)
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            zmq=ZmqServerSettings(
                public_key_file=str(pub_f),
                secret_key_file=str(sec_f),
                client_curve_keys=((ok_pub.decode("ascii"), "alpha1"),),
                pool="remote",
            ),
        ),
        sh,
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    ep = Endpoint.parse(srv.bound_address)
    try:
        # 1. Raw TCP probe connect & close (forces fd allocation + release).
        for _ in range(5):
            raw = socket.create_connection((ep.host, ep.port))
            await asyncio.sleep(0.01)
            raw.close()
        # 2. ZAP-denied CURVE client connect & close.
        bad_cli = registry.create_client(
            srv.bound_address,
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=srv_pub.decode("ascii"),
                    public_key=bad_pub.decode("ascii"),
                    secret_key=bad_sec.decode("ascii"),
                )
            ),
            RecordingClientHandler(),
            allowed_schemes=NB_SCHEMES,
        )
        with pytest.raises((ConnectionError, TimeoutError)):
            await bad_cli.connect(0.5)
        bad_cli.close("done")
        await asyncio.sleep(0.05)
        assert limiter._total == 0

        # 3. Legitimate client connects (reusing freed OS fd) and exchanges multiple frames.
        ch = RecordingClientHandler()
        cli = registry.create_client(
            srv.bound_address,
            TransportOptions(
                zmq_client=ZmqClientSettings(
                    server_public_key=srv_pub.decode("ascii"),
                    public_key=ok_pub.decode("ascii"),
                    secret_key=ok_sec.decode("ascii"),
                )
            ),
            ch,
            allowed_schemes=NB_SCHEMES,
        )
        await cli.connect(2.0)
        for i in range(5):
            cli.send(f"frame-{i}".encode(), Prio.HI)
            await wait_until(lambda n=i + 1: len(ch.frames) == n)
        assert ch.frames == [f"frame-{i}".encode() for i in range(5)]
        assert sh.disconnected == []
        assert limiter._total == 1

        cli.close("done")
        await wait_until(lambda: limiter._total == 0 and len(sh.disconnected) == 1)
    finally:
        await srv.stop(0.2)


async def test_zmq_router_routing_id_reuse_cannot_hijack(tmp_path: Path) -> None:
    """P1 regression: new peer reusing an earlier peer's routing_id cannot inject frames into its session."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    srv_pub, srv_sec = zmq.curve_keypair()
    a_pub, a_sec = zmq.curve_keypair()
    b_pub, b_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "rid", "srv", srv_pub, srv_sec)

    limiter = ConnectionLimiter(max_total=8, max_preauth=8, max_per_ip=8)
    sh = RecordingServerHandler()
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            zmq=ZmqServerSettings(
                public_key_file=str(pub_f),
                secret_key_file=str(sec_f),
                client_curve_keys=((a_pub.decode("ascii"), "alpha1"), (b_pub.decode("ascii"), "beta2")),
                pool="remote",
            ),
        ),
        sh,
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    ep = Endpoint.parse(srv.bound_address)
    target = f"tcp://{ep.url_host}:{ep.port}"
    ctx = zmq_asyncio.Context()
    d1 = ctx.socket(zmq.DEALER)
    d2 = ctx.socket(zmq.DEALER)
    try:
        for sock, pub, sec in ((d1, a_pub, a_sec), (d2, b_pub, b_sec)):
            sock.setsockopt(zmq.LINGER, 0)
            sock.setsockopt(zmq.ROUTING_ID, b"SHARED-ID")
            sock.setsockopt(zmq.CURVE_SERVERKEY, srv_pub)
            sock.setsockopt(zmq.CURVE_PUBLICKEY, pub)
            sock.setsockopt(zmq.CURVE_SECRETKEY, sec)

        d1.connect(target)
        await d1.send(b"from-alpha")
        await wait_until(lambda: len(sh.connected) == 1 and len(sh.frames) == 1)
        s_alpha = sh.connected[0]
        s_alpha.mark_authenticated()
        assert s_alpha.security().curve_strategy_id == "alpha1"

        # Close d1 and immediately connect d2 (beta2) with the exact same routing_id.
        d1.close(linger=0)
        d2.connect(target)
        await d2.send(b"from-beta")
        await wait_until(lambda: len(sh.connected) == 2 and len(sh.frames) == 2)
        s_beta = sh.connected[1]
        assert s_beta is not s_alpha
        assert s_alpha.closed
        assert s_beta.security().curve_strategy_id == "beta2"
        assert sh.frames[0] == (s_alpha, b"from-alpha")
        assert sh.frames[1] == (s_beta, b"from-beta")
        d2.close(linger=0)
        await wait_until(lambda: limiter._total == 0)
    finally:
        d1.close(linger=0)
        d2.close(linger=0)
        ctx.destroy(linger=0)
        await srv.stop(0.2)


async def test_zmq_stop_flushes_bye_within_grace(tmp_path: Path) -> None:
    """P2 regression: ZmqSessionServerTransport.stop(grace_s) flushes bye{server_stop} before closing."""
    pytest.importorskip("zmq")
    from qmt_gateway.constants import MSG_BYE
    from qmt_gateway.northbound.runtime import start_northbound
    from qmt_gateway.service import GatewayService

    cfg = build_config(tmp_path / "gw.db", listeners=[{"url": "zmq+tcp://127.0.0.1:0"}])
    svc = await GatewayService.start(cfg, run_ticker=True)
    nb = await start_northbound(svc, cfg, run_ticker=True)
    assert nb is not None

    ch = RecordingClientHandler()
    cli = registry.create_client(nb.bound_addresses[0], TransportOptions(), ch, allowed_schemes=NB_SCHEMES)
    try:
        await cli.connect(2.0)
        resp_t, _p, err = await _zmq_nb_handshake(cli, ch, strategy_id="alpha1", secret=secret_for("alpha1"))
        assert resp_t == "hello_ack" and err is None
        ch.frames.clear()

        await nb.stop(grace_s=1.0)
        await wait_until(
            lambda: any(decode_envelope(f)[0].t == MSG_BYE for f in ch.frames),
            timeout=2.0,
        )
        bye_envs = [decode_envelope(f)[0] for f in ch.frames if decode_envelope(f)[0].t == MSG_BYE]
        assert bye_envs, f"expected bye{{server_stop}}, got frames={ch.frames!r}"
    finally:
        cli.close("done")
        await svc.stop(grace_s=0.2)


async def test_zmq_zap_loop_survives_non_zmq_exception() -> None:
    """P2 regression: a non-ZMQ exception in ZAP admit_fn replies 500 and keeps _zap_loop alive."""
    pytest.importorskip("zmq")
    sh = RecordingServerHandler(echo=True)
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0", TransportOptions(auth_timeout_ms=2000), sh, allowed_schemes=NB_SCHEMES
    )
    await srv.start()
    orig_admit = srv._zap_admit  # type: ignore[attr-defined]
    raised = [False]

    def flaky_admit(peer_ip: str, mech: str | None, cli_pub: str | None) -> Any:
        if not raised[0]:
            raised[0] = True
            raise RuntimeError("injected non-ZMQ ZAP error")
        return orig_admit(peer_ip, mech, cli_pub)

    srv._hub._domains[srv._domain].admit_fn = flaky_admit  # type: ignore[attr-defined]
    try:
        bad = registry.create_client(
            srv.bound_address, TransportOptions(), RecordingClientHandler(), allowed_schemes=NB_SCHEMES
        )
        with pytest.raises((ConnectionError, TimeoutError)):
            await bad.connect(1.0)
        bad.close("done")
        assert raised[0] is True

        # Subsequent legitimate client must still be admitted cleanly (_zap_loop still alive).
        ch = RecordingClientHandler()
        ok = registry.create_client(srv.bound_address, TransportOptions(), ch, allowed_schemes=NB_SCHEMES)
        await ok.connect(2.0)
        ok.send(b"after-zap-err", Prio.HI)
        await wait_until(lambda: ch.frames == [b"after-zap-err"])
        ok.close("done")
    finally:
        await srv.stop(0.2)


async def test_zmq_router_out_of_order_unbound_disconnect_preserves_older_live_peer(tmp_path: Path) -> None:
    """P1 regression: later unbound DEALER disconnecting before an older unbound DEALER sends its first frame
    must NOT drop the older live peer's ticket or identity."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    srv_pub, srv_sec = zmq.curve_keypair()
    a_pub, a_sec = zmq.curve_keypair()
    b_pub, b_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "ooo", "srv", srv_pub, srv_sec)

    limiter = ConnectionLimiter(max_total=8, max_preauth=8, max_per_ip=8)
    sh = RecordingServerHandler(echo=True)
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            zmq=ZmqServerSettings(
                public_key_file=str(pub_f),
                secret_key_file=str(sec_f),
                client_curve_keys=((a_pub.decode("ascii"), "alpha1"), (b_pub.decode("ascii"), "beta2")),
                pool="remote",
            ),
        ),
        sh,
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    ep = Endpoint.parse(srv.bound_address)
    target = f"tcp://{ep.url_host}:{ep.port}"
    ctx = zmq_asyncio.Context()
    d1 = ctx.socket(zmq.DEALER)
    d2 = ctx.socket(zmq.DEALER)
    try:
        for sock, pub, sec in ((d1, a_pub, a_sec), (d2, b_pub, b_sec)):
            sock.setsockopt(zmq.LINGER, 0)
            sock.setsockopt(zmq.RECONNECT_IVL, -1)
            sock.setsockopt(zmq.CURVE_SERVERKEY, srv_pub)
            sock.setsockopt(zmq.CURVE_PUBLICKEY, pub)
            sock.setsockopt(zmq.CURVE_SECRETKEY, sec)

        # Both pass ZAP without sending any frame (both unbound).
        d1.connect(target)
        await wait_until(lambda: limiter._preauth == 1 and limiter._total == 1)
        d2.connect(target)
        await wait_until(lambda: limiter._preauth == 2 and limiter._total == 2)

        # Out-of-order disconnect: newer d2 closes BEFORE older d1 sends its first frame.
        d2.close(linger=0)
        await wait_until(lambda: limiter._preauth == 1 and limiter._total == 1)

        # Older live d1 now sends its first frame -> MUST still bind cleanly as alpha1!
        await d1.send(b"hello-from-d1")
        reply = await asyncio.wait_for(d1.recv(), timeout=2.0)
        assert reply == b"hello-from-d1"
        assert len(sh.connected) == 1
        assert sh.connected[0].security().curve_strategy_id == "alpha1"
        assert sh.connected[0].security().curve_client_key == a_pub.decode("ascii")
        assert limiter._total == 1

        d1.close(linger=0)
        await wait_until(lambda: limiter._total == 0 and limiter._preauth == 0)
    finally:
        d1.close(linger=0)
        d2.close(linger=0)
        ctx.destroy(linger=0)
        await srv.stop(0.2)


async def test_zmq_router_outbound_generation_fence_blocks_stale_write() -> None:
    """P1 regression: outbound writer refuses to send stale session frames after routing_id generation changes."""
    pytest.importorskip("zmq")
    sh = RecordingServerHandler()
    srv: Any = registry.create_server(
        "zmq+tcp://127.0.0.1:0", TransportOptions(auth_timeout_ms=5000), sh, allowed_schemes=NB_SCHEMES
    )
    await srv.start()
    ch = RecordingClientHandler()
    cli = registry.create_client(srv.bound_address, TransportOptions(), ch, allowed_schemes=NB_SCHEMES)
    try:
        await cli.connect(2.0)
        cli.send(b"init", Prio.HI)
        await wait_until(lambda: len(sh.connected) == 1)
        sess = sh.connected[0]
        # Simulate a newer connection generation taking over the same routing_id.
        srv._ident_gen[sess.ident] = sess._conn_gen + 1
        sess._sched.push_hi(b"must-not-leak-to-new-peer")
        assert srv._flush_session_once(sess) is False
        await asyncio.sleep(0.05)
        assert ch.frames == []
    finally:
        cli.close("done")
        await srv.stop(0.2)


async def test_zmq_router_bounded_multipart_discards_excess_frames() -> None:
    """P1 regression: oversized multipart message is drained in O(1) memory and closes peer as bad_frame."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    sh = RecordingServerHandler(echo=True)
    srv = registry.create_server(
        "zmq+tcp://127.0.0.1:0", TransportOptions(auth_timeout_ms=5000), sh, allowed_schemes=NB_SCHEMES
    )
    await srv.start()
    ep = Endpoint.parse(srv.bound_address)
    ctx = zmq_asyncio.Context()
    bad = ctx.socket(zmq.DEALER)
    bad.setsockopt(zmq.LINGER, 0)
    try:
        bad.connect(f"tcp://{ep.url_host}:{ep.port}")
        await bad.send(b"init")
        await wait_until(lambda: len(sh.connected) == 1)
        sess = sh.connected[0]
        sess.mark_authenticated()
        # Send 256-part multipart message; server drains excess parts without buffering all 256 and closes bad_frame.
        await bad.send_multipart([b"x" * 64] * 256)
        await wait_until(lambda: sh.disconnected == [(sess, "bad_frame")])

        # Healthy peer still works normally after the multipart flood.
        ch = RecordingClientHandler()
        ok = registry.create_client(srv.bound_address, TransportOptions(), ch, allowed_schemes=NB_SCHEMES)
        await ok.connect(2.0)
        ok.send(b"healthy", Prio.HI)
        await wait_until(lambda: ch.frames == [b"healthy"])
        ok.close("done")
    finally:
        bad.close(linger=0)
        ctx.destroy(linger=0)
        await srv.stop(0.2)


async def test_zmq_router_unbound_disconnect_churn_no_metadata_accumulation() -> None:
    """P1 regression (T-76B): 1 idle peer + 24 sequential same-IP unbound disconnects leaves only 1 slot/metadata
    entry before and after preauth timeout sweep, and never over-counts preauth timeouts."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    clock = FakeClock()
    limiter = ConnectionLimiter(max_total=8, max_preauth=8, max_per_ip=8, clock=clock)
    sh = RecordingServerHandler(echo=True)
    srv: Any = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(auth_timeout_ms=500),
        sh,
        limiter=limiter,
        clock=clock,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    ep = Endpoint.parse(srv.bound_address)
    target = f"tcp://{ep.url_host}:{ep.port}"
    ctx = zmq_asyncio.Context()
    idle = ctx.socket(zmq.DEALER)
    idle.setsockopt(zmq.LINGER, 0)
    idle.setsockopt(zmq.RECONNECT_IVL, -1)
    try:
        idle.connect(target)
        await wait_until(lambda: limiter._preauth == 1 and limiter._total == 1)

        for _ in range(24):
            churn = ctx.socket(zmq.DEALER)
            churn.setsockopt(zmq.LINGER, 0)
            churn.setsockopt(zmq.RECONNECT_IVL, -1)
            try:
                churn.connect(target)
                await wait_until(lambda: limiter._preauth == 2 and limiter._total == 2)
            finally:
                churn.close(linger=0)
            await wait_until(lambda: limiter._preauth == 1 and limiter._total == 1)

        assert srv._total_unbound_slots() == 1
        assert len(srv._open_fds) == 1
        assert len(srv._active_ticket_ids) == 0

        # Preauth timeout sweep counts only the single live idle peer (not the 24 disconnected peers).
        clock.advance(0.6)
        srv.tick(clock.mono())
        assert srv._total_unbound_slots() == 1
        assert srv.metrics_snapshot().get("nb_preauth_timeout_total{transport=zmq+tcp}") == 1

        idle.close(linger=0)
        await wait_until(lambda: limiter._total == 0 and limiter._preauth == 0)
        assert srv._total_unbound_slots() == 0
        assert srv._unbound_slots == {}
    finally:
        idle.close(linger=0)
        ctx.destroy(linger=0)
        await srv.stop(0.2)


async def test_zmq_router_missing_peer_ip_does_not_steal_other_source_slot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """P1 regression (T-76B): when peer_ip_for_fd returns None, an unbound disconnect must never steal another
    live source's slot; the surviving source binds cleanly and the orphaned slot is reclaimed on reconciliation."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")
    from qmt_gateway.transport import zmq_nb

    monkeypatch.setattr(zmq_nb, "peer_ip_for_fd", lambda _fd, _host: None)

    srv_pub, srv_sec = zmq.curve_keypair()
    a1_pub, a1_sec = zmq.curve_keypair()
    a2_pub, a2_sec = zmq.curve_keypair()
    b_pub, b_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "noip", "srv", srv_pub, srv_sec)

    limiter = ConnectionLimiter(max_total=8, max_preauth=8, max_per_ip=4)
    sh = RecordingServerHandler(echo=True)
    srv: Any = registry.create_server(
        "zmq+tcp://127.0.0.1:0",
        TransportOptions(
            auth_timeout_ms=5000,
            zmq=ZmqServerSettings(
                public_key_file=str(pub_f),
                secret_key_file=str(sec_f),
                client_curve_keys=(
                    (a1_pub.decode("ascii"), "alpha1"),
                    (a2_pub.decode("ascii"), "alpha2"),
                    (b_pub.decode("ascii"), "beta1"),
                ),
                pool="remote",
            ),
        ),
        sh,
        limiter=limiter,
        allowed_schemes=NB_SCHEMES,
    )
    await srv.start()
    orig_admit = srv._zap_admit
    key_to_ip = {
        a1_pub.decode("ascii"): "198.51.100.1",
        a2_pub.decode("ascii"): "198.51.100.1",
        b_pub.decode("ascii"): "198.51.100.2",
    }

    def remap_ip_admit(peer_ip: str, mech: str | None, cli_pub: str | None) -> Any:
        return orig_admit(key_to_ip.get(cli_pub or "", peer_ip), mech, cli_pub)

    srv._hub._domains[srv._domain].admit_fn = remap_ip_admit

    ep = Endpoint.parse(srv.bound_address)
    target = f"tcp://{ep.url_host}:{ep.port}"
    ctx = zmq_asyncio.Context()
    d_a1 = ctx.socket(zmq.DEALER)
    d_b = ctx.socket(zmq.DEALER)
    d_a2 = ctx.socket(zmq.DEALER)
    try:
        for sock, pub, sec in ((d_a1, a1_pub, a1_sec), (d_b, b_pub, b_sec), (d_a2, a2_pub, a2_sec)):
            sock.setsockopt(zmq.LINGER, 0)
            sock.setsockopt(zmq.RECONNECT_IVL, -1)
            sock.setsockopt(zmq.CURVE_SERVERKEY, srv_pub)
            sock.setsockopt(zmq.CURVE_PUBLICKEY, pub)
            sock.setsockopt(zmq.CURVE_SECRETKEY, sec)

        d_a1.connect(target)
        await wait_until(lambda: limiter._total == 1)
        d_b.connect(target)
        await wait_until(lambda: limiter._total == 2)
        d_a2.connect(target)
        await wait_until(lambda: limiter._total == 3)

        # Later same-IP (source A) peer disconnects while peer_ip_for_fd is None.
        d_a2.close(linger=0)
        await wait_until(lambda: len(srv._open_fds) == 2)
        # Source B's slot MUST NOT be stolen!
        assert len(srv._unbound_slots.get("198.51.100.2", ())) == 1

        # Source B sends its first frame -> accepted and echoed; orphaned source A slot is reconciled.
        await d_b.send(b"hello-from-b")
        assert await asyncio.wait_for(d_b.recv(), timeout=2.0) == b"hello-from-b"
        await wait_until(lambda: limiter._total == 2)
        assert len(srv._unbound_slots.get("198.51.100.1", ())) == 1

        # Surviving source A peer also sends its first frame -> accepted and echoed.
        await d_a1.send(b"hello-from-a1")
        assert await asyncio.wait_for(d_a1.recv(), timeout=2.0) == b"hello-from-a1"
        assert srv._total_unbound_slots() == 0
        assert limiter._total == 2

        d_b.close(linger=0)
        d_a1.close(linger=0)
        await wait_until(lambda: limiter._total == 0 and limiter._preauth == 0)
    finally:
        for sock in (d_a1, d_b, d_a2):
            sock.close(linger=0)
        ctx.destroy(linger=0)
        await srv.stop(0.2)


# --- Merged from tests/component/test_nb_zmq_caps.py ---


def _zap_prop(key: str, val: bytes) -> bytes:
    kb = key.encode("ascii")
    return bytes([len(kb)]) + kb + len(val).to_bytes(4, "big") + val


async def test_nb_zmq_01_libzmq_capabilities() -> None:
    """T-NB-ZMQ-01: verify CURVE, ZAP metadata, Peer-Address, SRCFD+monitor, XPUB prefix, and event loop support."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")
    from zmq.utils.monitor import parse_monitor_message

    # 1. CURVE must be compiled into libzmq.
    assert zmq.has("curve") is True

    ctx = zmq_asyncio.Context()
    zap = ctx.socket(zmq.REP)
    zap.bind("inproc://zeromq.zap.01")

    srv_pub, srv_sec = zmq.curve_keypair()
    cli_pub, cli_sec = zmq.curve_keypair()

    router = ctx.socket(zmq.ROUTER)
    router.setsockopt(zmq.ZAP_DOMAIN, b"qgw-cap-probe")
    router.setsockopt(zmq.CURVE_SERVER, 1)
    router.setsockopt(zmq.CURVE_PUBLICKEY, srv_pub)
    router.setsockopt(zmq.CURVE_SECRETKEY, srv_sec)

    # 4a. Probe draft ROUTER_NOTIFY (expected unavailable in prebuilt wheels; must not crash probe).
    router_notify_supported = False
    if hasattr(zmq, "ROUTER_NOTIFY") and hasattr(zmq, "NOTIFY_DISCONNECT"):
        try:
            router.setsockopt(zmq.ROUTER_NOTIFY, zmq.NOTIFY_DISCONNECT)
            router_notify_supported = True
        except zmq.ZMQError:
            router_notify_supported = False

    # 4b. Verify SRCFD + socket monitor EVENT_DISCONNECTED path.
    mon = router.get_monitor_socket(zmq.EVENT_ACCEPTED | zmq.EVENT_DISCONNECTED)
    port = router.bind_to_random_port("tcp://127.0.0.1")

    async def _zap_once() -> None:
        req = await zap.recv_multipart()
        ver, seq = req[0], req[1]
        meta = _zap_prop("X-Qgw-Ticket", b"tk-42")
        await zap.send_multipart([ver, seq, b"200", b"OK", b"alpha1", meta])

    zap_task = asyncio.create_task(_zap_once())
    dealer = ctx.socket(zmq.DEALER)
    try:
        dealer.setsockopt(zmq.CURVE_SERVERKEY, srv_pub)
        dealer.setsockopt(zmq.CURVE_PUBLICKEY, cli_pub)
        dealer.setsockopt(zmq.CURVE_SECRETKEY, cli_sec)
        dealer.connect(f"tcp://127.0.0.1:{port}")

        await dealer.send(b"probe")
        frames = await asyncio.wait_for(router.recv_multipart(copy=False), timeout=3.0)
        assert len(frames) == 2
        payload = frames[1]

        # 2. ZAP User-Id and custom X-Qgw-Ticket metadata readable on inbound frame.
        assert payload.get("User-Id") == "alpha1"
        assert payload.get("X-Qgw-Ticket") == "tk-42"

        # 3. Peer-Address readable on inbound frame.
        assert payload.get("Peer-Address") == "127.0.0.1"

        # 4. Either ROUTER_NOTIFY works or SRCFD + monitor EVENT_DISCONNECTED works (and verify SRCFD matches).
        src_fd = int(payload.get(zmq.SRCFD))
        assert src_fd >= 0

        accepted_fd = None
        while accepted_fd is None:
            ev = parse_monitor_message(await asyncio.wait_for(mon.recv_multipart(), timeout=3.0))
            if ev["event"] == zmq.EVENT_ACCEPTED:
                accepted_fd = int(ev["value"])
        assert accepted_fd == src_fd or router_notify_supported

        dealer.close(linger=0)
        disconnected_fd = None
        while disconnected_fd is None:
            ev = parse_monitor_message(await asyncio.wait_for(mon.recv_multipart(), timeout=3.0))
            if ev["event"] == zmq.EVENT_DISCONNECTED:
                disconnected_fd = int(ev["value"])
        assert disconnected_fd == src_fd

        await asyncio.wait_for(zap_task, timeout=3.0)
    finally:
        dealer.close(linger=0)
        mon.close(linger=0)
        router.close(linger=0)
        zap.close(linger=0)

    # 5. XPUB prefix topic delivery.
    xpub = ctx.socket(zmq.XPUB)
    sub = ctx.socket(zmq.SUB)
    try:
        xport = xpub.bind_to_random_port("tcp://127.0.0.1")
        sub.connect(f"tcp://127.0.0.1:{xport}")
        sub.setsockopt(zmq.SUBSCRIBE, b"q.tokA.")
        sub_evt = await asyncio.wait_for(xpub.recv(), timeout=3.0)
        assert sub_evt == b"\x01q.tokA."

        await xpub.send_multipart([b"q.tokB.600000.SH|", b"ignored"])
        await xpub.send_multipart([b"q.tokA.600000.SH|", b"wanted"])
        got = await asyncio.wait_for(sub.recv_multipart(), timeout=3.0)
        assert got == [b"q.tokA.600000.SH|", b"wanted"]
    finally:
        sub.close(linger=0)
        xpub.close(linger=0)
        ctx.term()

    # 6. Event loop policy check on Windows (Selector must be active for ZMQ; non-Windows verifies Selector loop).
    loop = asyncio.get_running_loop()
    if sys.platform == "win32":
        assert isinstance(loop, asyncio.SelectorEventLoop)
    else:
        assert hasattr(loop, "add_reader") and hasattr(loop, "remove_reader")


async def test_zmq_proactor_event_loop_rejected_with_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """Explicit Proactor negative test: runs on native Windows Proactor CI and simulated Proactor on Linux/Selector."""
    from qmt_gateway.errors import ConfigError
    from qmt_gateway.transport import registry
    from qmt_gateway.transport.spi import TransportOptions, ZmqQuotePublisherSettings
    from qmt_gateway.transport.zmq_nb import ensure_zmq_loop_supported
    from tests.helpers.transport_kit import RecordingClientHandler, RecordingServerHandler

    loop = asyncio.get_running_loop()
    proactor_cls = getattr(asyncio, "ProactorEventLoop", None)
    if proactor_cls is None or not isinstance(loop, proactor_cls):
        # Simulate Windows ProactorEventLoop on Linux or Windows Selector jobs.
        monkeypatch.setattr(asyncio, "ProactorEventLoop", type(loop), raising=False)

    with pytest.raises(ConfigError, match="ProactorEventLoop"):
        ensure_zmq_loop_supported(loop)

    srv = registry.create_server("zmq+tcp://127.0.0.1:0", TransportOptions(), RecordingServerHandler())
    with pytest.raises(ConfigError, match="ProactorEventLoop"):
        await asyncio.wait_for(srv.start(), timeout=2.0)

    pub = registry.create_quote_publisher("zmqpub+tcp://127.0.0.1:0", ZmqQuotePublisherSettings())
    with pytest.raises(ConfigError, match="ProactorEventLoop"):
        await asyncio.wait_for(pub.start(), timeout=2.0)

    cli = registry.create_client("zmq+tcp://127.0.0.1:9", TransportOptions(), RecordingClientHandler())
    with pytest.raises(ConfigError, match="ProactorEventLoop"):
        await asyncio.wait_for(cli.connect(0.5), timeout=2.0)

    sub = registry.create_quote_subscriber(lambda _t, _p: None)
    with pytest.raises(ConfigError, match="ProactorEventLoop"):
        await asyncio.wait_for(sub.connect("zmqpub+tcp://127.0.0.1:9"), timeout=2.0)
