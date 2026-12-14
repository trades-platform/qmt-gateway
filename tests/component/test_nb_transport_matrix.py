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
import math
import os
import socket
import sys
import time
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


def _tr(s: PeerSession) -> asyncio.Transport:
    tr = cast(TcpPeerSession, s)._transport
    assert tr is not None
    return tr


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


async def _pause_case(scheme: str, env: _Env) -> None:
    pair = await _open_pair(scheme, env)
    try:
        s = await pair.session()
        # (a) paused before the peer sends anything
        s.pause_reading()
        for i in range(10):
            pair.client.send(b"a%d" % i, Prio.HI)
        await asyncio.sleep(0.08)
        assert pair.server_frames() == [], scheme
        s.resume_reading()
        await wait_until(lambda: len(pair.server_frames()) == 10)
        assert pair.server_frames() == [b"a%d" % i for i in range(10)], scheme

        # (b) paused by the handler while a burst is being dispatched: the rest of the burst waits
        base_len = len(pair.server_frames())

        def pause_on_b0(sess: PeerSession, frame: bytes) -> None:
            if frame == b"b0":
                sess.pause_reading()

        pair.sh.on_frame_hook = pause_on_b0
        for i in range(10):
            pair.client.send(b"b%d" % i, Prio.HI)
        await wait_until(lambda: b"b0" in pair.server_frames())
        await asyncio.sleep(0.08)
        assert pair.server_frames()[base_len:] == [b"b0"], (scheme, pair.server_frames()[base_len:])
        pair.sh.on_frame_hook = None
        s.resume_reading()
        await wait_until(lambda: len(pair.server_frames()) == base_len + 10)
        assert pair.server_frames()[base_len:] == [b"b%d" % i for i in range(10)], scheme
        assert not s.closed and pair.sh.disconnected == [], scheme
    finally:
        await pair.aclose()


async def _block_writer(s: TcpPeerSession, backlog: int) -> int:
    """With the client paused, queue HI filler until ``backlog`` bytes of it stay queued behind a full transport.

    A queued HI backlog keeps the writer blocked for LO even if the kernel later absorbs more (receive-buffer
    autotuning): the writer refills the transport buffer with HI first."""
    n = 0
    for _ in range(256):
        for _ in range(4):
            assert s.send(FILLER, Prio.HI)
            n += 1
        await asyncio.sleep(0.002)
        if s.hi_backlog_bytes() >= backlog:
            return n
    raise AssertionError("HI backlog never built up behind the paused client")


async def _lo_coalesce_case(scheme: str, env: _Env) -> None:
    lo_wm = 16384
    pair = await _open_pair(scheme, env, server_kw={"lo_write_watermark": lo_wm, "hi_write_watermark": 4 * lo_wm})
    try:
        s = await pair.session()
        pair.client.pause_reading()
        n_filler = await _block_writer(s, (4 << 20) if scheme.startswith("zmq") else (1 << 20))
        keys = ("q:600000.SH", "q:000001.SZ")
        for i in range(100):
            for k in keys:
                assert s.send(f"{k}#{i:03d}".encode(), Prio.LO, coalesce_key=k)
            if i % 10 == 9:
                await asyncio.sleep(0.005)  # the writer gets turns but stays blocked
        st = s.stats()
        assert st.lo_keys == 2 and st.coalesced_total >= 198, (scheme, st)
        assert s.hi_backlog_bytes() > 0, scheme  # the writer stayed blocked throughout
        assert s.send(b"RPT", Prio.HI)  # a HI report produced during the flood
        pair.client.resume_reading()
        await wait_until(lambda: any(f.startswith(keys[1].encode()) for f in pair.ch.frames))
        await asyncio.sleep(0.05)
        frames = list(pair.ch.frames)
    finally:
        await pair.aclose()
    assert frames[:n_filler] == [FILLER] * n_filler, scheme
    assert frames[n_filler:] == [b"RPT", b"q:600000.SH#099", b"q:000001.SZ#099"], (scheme, frames[n_filler:])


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


async def _hol_latency_case(scheme: str, env: _Env) -> tuple[float, int, int]:
    """p99 of HI ``send()`` → ``transport.write`` while LO quotes flood a slowly reading client."""
    pair = await _open_pair(scheme, env)
    sent_at = [0.0] * HOL_SAMPLES
    lat: list[float] = []
    stop = asyncio.Event()
    try:
        s = await pair.session()
        orig_write = s._write_frame

        def timed_write(frame: bytes) -> None:
            orig_write(frame)
            if frame[:3] == b"HI:":
                lat.append(time.perf_counter() - sent_at[int(frame[3:9])])

        s._write_frame = timed_write  # type: ignore[method-assign]
        quote = b"Q" * 384

        async def lo_flood() -> None:
            i = 0
            while not stop.is_set():
                for _ in range(200):
                    s.send(quote, Prio.LO, coalesce_key=f"q:{i % 3000}")
                    i += 1
                await asyncio.sleep(0)

        async def slow_reader() -> None:
            while not stop.is_set():
                pair.client.pause_reading()
                await asyncio.sleep(0.02)
                pair.client.resume_reading()
                await asyncio.sleep(0.002)
                pair.ch.frames.clear()

        tasks = [asyncio.create_task(lo_flood()), asyncio.create_task(slow_reader())]
        await asyncio.sleep(0.1)  # steady state: buffers full, LO coalescing
        for n in range(HOL_SAMPLES):
            frame = b"HI:%06d" % n + b"r" * 120
            sent_at[n] = time.perf_counter()
            assert s.send(frame, Prio.HI)
            await asyncio.sleep(0.001)
        await wait_until(lambda: len(lat) == HOL_SAMPLES)
        stop.set()
        await asyncio.gather(*tasks)
        st = s.stats()
        assert not s.closed, scheme
    finally:
        stop.set()
        await pair.aclose()
    lat.sort()
    p99 = lat[math.ceil(0.99 * len(lat)) - 1]
    return p99, st.frames_out - HOL_SAMPLES, st.coalesced_total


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


async def test_nb_trn_09_server_pause_and_resume_reading(env: _Env) -> None:
    for scheme in _matrix():
        await _pause_case(scheme, env)


@pytest.mark.perf
async def test_nb_trn_10_hi_latency_under_lo_flood_p99(env: _Env) -> None:
    results: dict[str, tuple[float, int, int]] = {}
    for scheme in _matrix(("tcp", "tls", "ws", "wss", "unix")):
        results[scheme] = await _hol_latency_case(scheme, env)
    for scheme, (p99, lo_written, coalesced) in results.items():
        print(
            f"T-NB-TRN-10 {scheme}: HI enqueue->write p99={p99 * 1000:.3f} ms "
            f"(n={HOL_SAMPLES}, LO written={lo_written}, LO coalesced={coalesced}; boundary: {MEASUREMENT_BOUNDARY})"
        )
    for scheme, (p99, lo_written, coalesced) in results.items():
        assert lo_written > 0 and coalesced > 0, (scheme, lo_written, coalesced)  # the flood really contended
        assert p99 < HOL_P99_LIMIT_S, f"{scheme}: p99 {p99 * 1000:.3f} ms >= 5 ms"
    assert {"tls", "wss"} <= results.keys()


async def test_nb_trn_11_lo_same_key_keeps_latest(env: _Env) -> None:
    for scheme in _matrix():
        await _lo_coalesce_case(scheme, env)


async def test_nb_trn_12_hi_overflow_closes_slow_consumer(env: _Env) -> None:
    for scheme in _matrix():
        await _slow_consumer_case(scheme, env)


async def test_nb_trn_13_listener_tuning_applied(env: _Env) -> None:
    for idx, scheme in enumerate(TUNABLE):
        sndbuf = 32768 + 16384 * idx  # distinct per listener
        lo_wm = 8192 * (idx + 1)
        hi_wm = 4 * lo_wm
        pair = await _open_pair(
            scheme, env, server_kw={"sndbuf": sndbuf, "lo_write_watermark": lo_wm, "hi_write_watermark": hi_wm}
        )
        try:
            s = await pair.session()
            tr = _tr(s)
            sock = tr.get_extra_info("socket")
            assert sock is not None, scheme
            got = sock.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF)
            assert sndbuf <= got <= 2 * sndbuf, (scheme, sndbuf, got)  # Linux reports twice the request
            # asyncio pauses at size > high: high = watermark - 1 pauses at >= lo_write_watermark (exact-watermark fix).
            assert tr.get_write_buffer_limits() == (lo_wm // 4, lo_wm - 1), (scheme, tr.get_write_buffer_limits())

            # LO is written only while the buffer is below lo_write_watermark ...
            pair.client.pause_reading()
            quote = b"Q" * 512
            for batch in range(64):
                for j in range(256):
                    s.send(quote, Prio.LO, coalesce_key=f"k{batch}-{j}")
                await asyncio.sleep(0.01)
                if s.stats().lo_keys > 0:
                    before = (s.stats().lo_keys, tr.get_write_buffer_size())
                    await asyncio.sleep(0.03)
                    if (s.stats().lo_keys, tr.get_write_buffer_size()) == before:
                        break
            else:
                raise AssertionError(f"{scheme}: LO writer never blocked")
            buffered = tr.get_write_buffer_size()
            assert lo_wm <= buffered < lo_wm + len(quote) + 16, (scheme, lo_wm, buffered)

            # ... while HI keeps flowing up to hi_write_watermark.
            hi_frame = b"H" * 4096
            for _ in range(16 * hi_wm // len(hi_frame)):  # keeps a HI backlog even if the kernel absorbs more
                assert s.send(hi_frame, Prio.HI)
            await wait_until(lambda: tr.get_write_buffer_size() >= hi_wm)
            await asyncio.sleep(0.03)
            buffered = tr.get_write_buffer_size()
            assert hi_wm <= buffered < hi_wm + len(hi_frame) + 16, (scheme, hi_wm, buffered)
            assert s.hi_backlog_bytes() > 0, scheme
            assert not s.closed, scheme
        finally:
            await pair.aclose()


async def _windows_subset(env: _Env) -> None:
    for scheme in ("tls", "ws", "wss", "npipe"):
        await _roundtrip_case(scheme, env, capture=scheme in CAPTURED)
        await _max_frame_case(scheme, env)
        await _pause_case(scheme, env)
        await _lo_coalesce_case(scheme, env)
        await _slow_consumer_case(scheme, env)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows Proactor/Selector loop matrix (tasks §9.3)")
def test_nb_trn_14_windows_proactor_and_selector_loops(
    pki: PkiMaterial, tmp_path_factory: pytest.TempPathFactory
) -> None:
    env = _Env(
        pki=pki,
        unix_dir=tmp_path_factory.mktemp("mtx"),
        zmq_dir=tmp_path_factory.mktemp("mtx_zmq"),
    )
    factories: list[Callable[[], asyncio.AbstractEventLoop]] = [
        getattr(asyncio, "ProactorEventLoop"),
        getattr(asyncio, "SelectorEventLoop"),
    ]
    for factory in factories:
        _run_in_loop(factory, _windows_subset, env)
