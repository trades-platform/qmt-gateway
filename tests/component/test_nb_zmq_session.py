"""Northbound ZMQ session transport tests (T-NB-ZMQ-21..26, 30..38, 40..46)."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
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


# ============================================================================================== T-NB-ZMQ-43..46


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


# --- Merged from tests/component/test_nb_zmq_caps.py ---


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
