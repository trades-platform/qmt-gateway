"""libzmq / pyzmq capability probe for northbound ZMQ transport (T-NB-ZMQ-01)."""

from __future__ import annotations

import asyncio
import sys

import pytest

zmq = pytest.importorskip("zmq")
zmq_asyncio = pytest.importorskip("zmq.asyncio")
from zmq.utils.monitor import parse_monitor_message  # noqa: E402


def _zap_prop(key: str, val: bytes) -> bytes:
    kb = key.encode("ascii")
    return bytes([len(kb)]) + kb + len(val).to_bytes(4, "big") + val


async def test_nb_zmq_01_libzmq_capabilities() -> None:
    """T-NB-ZMQ-01: verify CURVE, ZAP metadata, Peer-Address, SRCFD+monitor, XPUB prefix, and event loop support."""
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
