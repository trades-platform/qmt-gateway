"""Cross-transport consistency matrix (T-NB-TRN-07..14, tasks §9.1–§9.3).

Each test ID is one function that loops over the northbound transports itself (no parametrize): ``unix``
(POSIX only), ``tcp``, ``tls``, ``ws``, ``wss`` and ``npipe`` (fake NPFS backend, so it also runs off Windows).
Servers come from ``registry.create_server`` (npipe: the concrete class with the fake backend) and clients are
our own northbound client transports; ``tls``/``wss`` use the session test PKI.
"""

from __future__ import annotations

import asyncio
import importlib.util
import itertools
import os
import sys
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest

from qmt_gateway.constants import NB_SCHEMES
from qmt_gateway.transport import registry
from qmt_gateway.transport.npipe import NpipeClientTransport, NpipeServerTransport
from qmt_gateway.transport.npipe_backend import PipeError
from qmt_gateway.transport.spi import (
    ClientTransport,
    Endpoint,
    PeerSession,
    Prio,
    ServerTransport,
    TransportOptions,
    ZmqClientSettings,
    ZmqServerSettings,
)
from qmt_gateway.transport.tcp import TcpPeerSession
from qmt_gateway.transport.tls import TlsClientSettings, TlsServerSettings
from qmt_gateway.transport.ws import WsPeerSession
from tests.agent.fake_npfs import FakeNpfs, FakeServerBackend
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import RecordingClientHandler, RecordingServerHandler, wait_until
from tests.helpers.wire_capture import WireCapture

ALL_SCHEMES = ("unix", "tcp", "tls", "ws", "wss", "npipe", "zmq+tcp", "zmq+tcp+curve")
CAPTURED = frozenset({"unix", "tls", "wss"})  # tasks §2.3: WireCapture exercised on unix/tls/wss
TUNABLE = ("tcp", "tls", "ws", "wss")  # design: ``tuning`` only on tcp/tls/ws/wss listeners
NB_OPTS: dict[str, Any] = dict(
    auth_timeout_ms=5000,
    inbound_frames_per_turn=256,
    inbound_bytes_per_turn=1 << 20,
    close_flush_timeout_ms=1000,
)
# Server-side on_disconnect reason when the client closes cleanly (WS: Close frame echoed back).
CLIENT_CLOSE_REASON = {
    "unix": "eof",
    "tcp": "eof",
    "tls": "eof",
    "npipe": "eof",
    "ws": "peer_close",
    "wss": "peer_close",
    "zmq+tcp": "eof",
    "zmq+tcp+curve": "eof",
}
FILLER = b"F" * 65536
HOL_SAMPLES = 300
HOL_P99_LIMIT_S = 0.005
MEASUREMENT_BOUNDARY = "Gateway in-process queue -> transport.write, excludes kernel/network"
_SEQ = itertools.count()


def _is_proactor_loop() -> bool:
    if sys.platform == "win32" and os.environ.get("QGW_WIN_LOOP", "").lower() != "selector":
        return True
    proactor = getattr(asyncio, "ProactorEventLoop", None)
    if proactor is None:
        return False
    try:
        return isinstance(asyncio.get_running_loop(), proactor)
    except RuntimeError:
        return False


def _matrix(schemes: tuple[str, ...] = ALL_SCHEMES) -> tuple[str, ...]:
    has_zmq = importlib.util.find_spec("zmq") is not None and not _is_proactor_loop()
    return tuple(
        s
        for s in schemes
        if not (s == "unix" and sys.platform == "win32") and not (s.startswith("zmq") and not has_zmq)
    )


@dataclass(frozen=True)
class _Env:
    pki: PkiMaterial
    unix_dir: Path
    zmq_dir: Path | None = None
    zmq_srv_pub: str = ""
    zmq_srv_pub_file: str = ""
    zmq_srv_sec_file: str = ""
    zmq_cli_pub: str = ""
    zmq_cli_sec: str = ""


@pytest.fixture
def env(pki: PkiMaterial, tmp_path_factory: pytest.TempPathFactory) -> _Env:
    # Short private (0700) directory: unix:// paths are limited to 92 bytes.
    zdir = tmp_path_factory.mktemp("mtx_zmq")
    srv_pub = srv_pub_f = srv_sec_f = cli_pub = cli_sec = ""
    if importlib.util.find_spec("zmq") is not None:
        import zmq

        sp, ss = zmq.curve_keypair()
        cp, cs = zmq.curve_keypair()
        pub_p = zdir / "srv.pub"
        sec_p = zdir / "srv.key"
        pub_p.write_text(sp.decode("ascii") + "\n", encoding="utf-8")
        sec_p.write_text(ss.decode("ascii") + "\n", encoding="utf-8")
        if sys.platform != "win32":
            os.chmod(sec_p, 0o600)
        srv_pub, srv_pub_f, srv_sec_f = sp.decode("ascii"), str(pub_p), str(sec_p)
        cli_pub, cli_sec = cp.decode("ascii"), cs.decode("ascii")
    return _Env(
        pki=pki,
        unix_dir=tmp_path_factory.mktemp("mtx"),
        zmq_dir=zdir,
        zmq_srv_pub=srv_pub,
        zmq_srv_pub_file=srv_pub_f,
        zmq_srv_sec_file=srv_sec_f,
        zmq_cli_pub=cli_pub,
        zmq_cli_sec=cli_sec,
    )


@dataclass
class _Pair:
    scheme: str
    server: ServerTransport
    client: ClientTransport
    sh: RecordingServerHandler
    ch: RecordingClientHandler

    async def session(self) -> TcpPeerSession:
        await wait_until(lambda: len(self.sh.connected) >= 1)
        return cast(TcpPeerSession, self.sh.connected[0])

    def server_frames(self) -> list[bytes]:
        return [f for _, f in self.sh.frames]

    async def aclose(self) -> None:
        self.client.close("done")
        await self.server.stop(0.5)


def _server_opts(scheme: str, env: _Env, **kw: Any) -> TransportOptions:
    tls = None
    zmq_srv = None
    if scheme in ("tls", "wss"):
        tls = TlsServerSettings(cert_file=str(env.pki.server_a_cert), key_file=str(env.pki.server_a_key))
    if scheme == "zmq+tcp":
        zmq_srv = ZmqServerSettings(sndhwm=4, rcvhwm=64)
    elif scheme == "zmq+tcp+curve":
        zmq_srv = ZmqServerSettings(
            public_key_file=env.zmq_srv_pub_file,
            secret_key_file=env.zmq_srv_sec_file,
            client_curve_keys=((env.zmq_cli_pub, "alpha1"),),
            sndhwm=4,
            rcvhwm=64,
            pool="remote",
        )
    return TransportOptions(**{**NB_OPTS, **kw}, tls=tls, zmq=zmq_srv)


def _client_opts(scheme: str, env: _Env) -> TransportOptions:
    if scheme in ("tls", "wss"):
        return TransportOptions(tls_client=TlsClientSettings(ca_file=str(env.pki.ca_cert)))
    if scheme == "zmq+tcp":
        return TransportOptions(zmq_client=ZmqClientSettings(rcvhwm=4))
    if scheme == "zmq+tcp+curve":
        return TransportOptions(
            zmq_client=ZmqClientSettings(
                server_public_key=env.zmq_srv_pub,
                public_key=env.zmq_cli_pub,
                secret_key=env.zmq_cli_sec,
                rcvhwm=4,
            )
        )
    return TransportOptions()


def _listen_url(scheme: str, env: _Env) -> str:
    n = next(_SEQ)
    if scheme == "unix":
        return f"unix://{env.unix_dir}/s{n}.sock"
    if scheme == "npipe":
        return f"npipe://./pipe/qgw-mtx-{os.getpid()}-{n}"
    if scheme in ("ws", "wss"):
        return f"{scheme}://127.0.0.1:0/qgw"
    if scheme.startswith("zmq+tcp"):
        return "zmq+tcp://127.0.0.1:0"
    return f"{scheme}://127.0.0.1:0"


async def _open_pair(
    scheme: str,
    env: _Env,
    *,
    server_kw: dict[str, Any] | None = None,
    echo: bool = False,
    capture: WireCapture | None = None,
    on_connect: Callable[[PeerSession], None] | None = None,
) -> _Pair:
    """Start a ``scheme`` listener and connect one of our clients to it; returns once on_connect fired."""
    sh = RecordingServerHandler(echo=echo)
    sh.on_connect_hook = on_connect
    ch = RecordingClientHandler()
    server_handler = capture.wrap_server_handler(sh) if capture is not None else sh
    client_handler = capture.wrap_client_handler(ch) if capture is not None else ch
    sopts = _server_opts(scheme, env, **(server_kw or {}))
    copts = _client_opts(scheme, env)
    url = _listen_url(scheme, env)
    client: ClientTransport | None = None
    if scheme == "npipe":
        npfs = FakeNpfs()
        ep = Endpoint.parse(url)
        client_pid = 4100 + next(_SEQ) % 1000
        server: ServerTransport = NpipeServerTransport(
            ep,
            sopts,
            server_handler,
            backend_factory=lambda: FakeServerBackend(npfs, error_cls=PipeError, pid=7000),
        )
        client = NpipeClientTransport(
            ep,
            copts,
            client_handler,
            backend_factory=lambda: FakeServerBackend(npfs, error_cls=PipeError, pid=client_pid),
        )
    else:
        server = registry.create_server(url, sopts, server_handler, allowed_schemes=NB_SCHEMES)
    await server.start()
    try:
        if client is None:
            client = registry.create_client(server.bound_address, copts, client_handler, allowed_schemes=NB_SCHEMES)
        if capture is not None:
            capture.wrap_client(client)
        await client.connect(5.0)
        pair = _Pair(scheme, server, client, sh, ch)
        await pair.session()
    except BaseException:
        if client is not None:
            client.close("setup_failed")
        await server.stop(0.2)
        raise
    return pair


def _payload(tag: str) -> bytes:
    # ~100 KB with every byte value: spans several TLS records / reads and needs a 64-bit WS length.
    return tag.encode() + b"|" + bytes(range(256)) * 400 + b"\r\n\x00|" + tag.encode()


def _run_in_loop(
    factory: Callable[[], asyncio.AbstractEventLoop], fn: Callable[..., Coroutine[Any, Any, Any]], *args: Any
) -> Any:
    with asyncio.Runner(loop_factory=factory) as runner:
        return runner.run(fn(*args))


# ---------------------------------------------------------------------------------------------- per-scheme cases


async def _roundtrip_case(scheme: str, env: _Env, *, capture: bool) -> None:
    cap = WireCapture() if capture else None
    payload = _payload(scheme)
    pair = await _open_pair(scheme, env, echo=True, capture=cap, server_kw={"preauth_max_frame_bytes": 1 << 20})
    try:
        s = await pair.session()
        expected_transport = "zmq+tcp" if scheme.startswith("zmq+tcp") else scheme
        assert s.transport_name == expected_transport and s.security().transport == expected_transport
        pair.client.send(payload, Prio.HI)
        await wait_until(lambda: len(pair.ch.frames) >= 1)
        pair.client.close("done")
        await wait_until(lambda: pair.sh.disconnected != [] and pair.ch.disconnected != [])
        await asyncio.sleep(0.05)  # room for any duplicate callback to show up
    finally:
        await pair.aclose()
    assert pair.sh.connected == [s], scheme
    assert len(pair.sh.frames) == 1 and pair.sh.frames[0][0] is s, scheme
    assert pair.sh.frames[0][1] == payload, f"{scheme}: server received a different payload"
    assert pair.sh.disconnected == [(s, CLIENT_CLOSE_REASON[scheme])], (scheme, pair.sh.disconnected)
    assert len(pair.ch.frames) == 1 and pair.ch.frames[0] == payload, f"{scheme}: echo differs"
    assert len(pair.ch.disconnected) == 1, (scheme, pair.ch.disconnected)
    assert s.closed
    if cap is not None:
        assert cap.frames() and cap.contains(payload), scheme
        assert cap.client_sent == [payload] and cap.server_received == [payload], scheme
        assert cap.server_sent == [payload] and cap.client_received == [payload], scheme


async def _max_frame_case(scheme: str, env: _Env) -> None:
    limit = 20_000  # above preauth_max_frame_bytes: proves set_max_frame_bytes replaced the limit
    pair = await _open_pair(
        scheme, env, server_kw={"preauth_max_frame_bytes": 4096}, on_connect=lambda s: s.set_max_frame_bytes(limit)
    )
    try:
        s = await pair.session()
        pair.client.send(b"a" * limit, Prio.HI)
        await wait_until(lambda: len(pair.sh.frames) == 1)
        assert not s.closed, scheme
        pair.client.send(b"b" * (limit + 1), Prio.HI)
        if scheme.startswith("zmq"):
            await wait_until(lambda: pair.sh.disconnected != [])
        else:
            await wait_until(lambda: pair.sh.disconnected != [] and pair.ch.disconnected != [])
        await asyncio.sleep(0.02)
    finally:
        await pair.aclose()
    assert [len(f) for f in pair.server_frames()] == [limit], scheme
    assert pair.sh.disconnected == [(s, "bad_frame")], (scheme, pair.sh.disconnected)
    if scheme in ("ws", "wss"):
        assert cast(WsPeerSession, s).close_code == 1009, scheme
    if not scheme.startswith("zmq"):
        assert len(pair.ch.disconnected) == 1, scheme


async def _slow_consumer_case(scheme: str, env: _Env) -> None:
    pair = await _open_pair(scheme, env, server_kw={"hi_queue_max_bytes": 1 << 20, "hi_write_watermark": 256 << 10})
    sent: list[bytes] = []
    try:
        s = await pair.session()
        pair.client.pause_reading()
        ok = True
        for n in range(1024):
            frame = b"%06d" % n + b"H" * 65530
            ok = s.send(frame, Prio.HI)
            if not ok:
                break
            sent.append(frame)
            await asyncio.sleep(0.001)
        assert not ok and s.closed, scheme
        assert s.send(b"after", Prio.HI) is False
        await wait_until(lambda: pair.sh.disconnected != [])
        pair.client.resume_reading()
        if not scheme.startswith("zmq"):
            await wait_until(lambda: pair.ch.disconnected != [])
        await asyncio.sleep(0.05)
    finally:
        await pair.aclose()
    assert pair.sh.disconnected == [(s, "slow_consumer")], (scheme, pair.sh.disconnected)
    got = pair.ch.frames
    # Whatever reached the client is a gap-free prefix of the HI stream (nothing dropped, then sent on).
    assert [f[:6] for f in got] == [f[:6] for f in sent[: len(got)]], scheme
    assert all(f == sent[i] for i, f in enumerate(got)), scheme


# ---------------------------------------------------------------------------------------------- tests


async def _uvloop_roundtrips(env: _Env) -> list[str]:
    done = []
    for scheme in _matrix(("unix", "tcp", "tls", "ws", "wss")):
        await _roundtrip_case(scheme, env, capture=scheme in CAPTURED)
        done.append(scheme)
    return done


async def test_nb_trn_07_callbacks_exactly_once_and_payload_identical(env: _Env) -> None:
    for scheme in _matrix():
        await _roundtrip_case(scheme, env, capture=scheme in CAPTURED)
    if importlib.util.find_spec("uvloop") is not None:
        import uvloop

        done = await asyncio.to_thread(_run_in_loop, uvloop.new_event_loop, _uvloop_roundtrips, env)
        assert done == list(_matrix(("unix", "tcp", "tls", "ws", "wss")))


async def test_nb_trn_08_set_max_frame_bytes_effective(env: _Env) -> None:
    for scheme in _matrix():
        await _max_frame_case(scheme, env)


async def test_nb_trn_12_hi_overflow_closes_slow_consumer(env: _Env) -> None:
    for scheme in _matrix():
        await _slow_consumer_case(scheme, env)


