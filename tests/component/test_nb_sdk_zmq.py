"""SDK ZMQ transport and split quote channel tests (T-NB-ZMQ-60..63, T-NB-QCH-20..23)."""

from __future__ import annotations

import asyncio
import importlib.util
import os
import sys
from pathlib import Path
from typing import Any

import msgspec
import pytest

from qmt_gateway.constants import E_SESSION_CLOSED, NB_PROTO
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.errors import ConfigError
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import CODEC_JSON, encode_envelope
from qmt_gateway.sdk import ClientHandlers, ClientState, GatewayClient, NbEvent, ZmqClientSettings
from qmt_gateway.sdk.client import ClientHooks
from qmt_gateway.transport.spi import ClientHandler, Prio
from tests.helpers.nb_harness import STOCK, NbHarness, secret_for
from tests.helpers.transport_kit import wait_until


def _write_curve_files(directory: Path, name: str, pub: bytes, sec: bytes) -> tuple[Path, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    pub_p = directory / f"{name}.pub"
    sec_p = directory / f"{name}.key"
    pub_p.write_text(pub.decode("ascii") + "\n", encoding="utf-8")
    sec_p.write_text(sec.decode("ascii") + "\n", encoding="utf-8")
    if sys.platform != "win32":
        os.chmod(sec_p, 0o600)
    return pub_p, sec_p


def _snap(symbol: str = "600000.SH", last_e4: int = 105500) -> QuoteSnapshot:
    return QuoteSnapshot(
        symbol=symbol,
        level="LEVEL_1",
        exch_ts_ms=1765000000000,
        recv_us=1765000000000000,
        last_e4=last_e4,
        open_e4=101000,
        high_e4=106000,
        low_e4=100500,
        pre_close_e4=100000,
        volume=1000,
        amount_e4=105500000,
        bid_px_e4=[105400],
        bid_vol=[100],
        ask_px_e4=[105500],
        ask_vol=[100],
        status=0,
        stale=False,
    )


# ============================================================================================== T-NB-ZMQ-60..63


def test_nb_zmq_plaintext_remote_rejected_at_construction() -> None:
    """T-NB-ZMQ-60: plaintext zmq+tcp:// to a non-loopback address fails at GatewayClient construction."""
    for url in ("zmq+tcp://10.8.0.5:7211", "zmq+tcp://203.0.113.7:7211", "zmq+tcp://gw.example.com:7211"):
        with pytest.raises(ConfigError, match="loopback"):
            GatewayClient(url, "alpha1", secret_for("alpha1"), accounts=[STOCK])


def test_nb_zmq_missing_pyzmq_permanent_config_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """T-NB-ZMQ-61: missing pyzmq fails zmq+tcp and channel_mode='split' with ConfigError mentioning nb-zmq."""
    real_find_spec = importlib.util.find_spec

    def fake_find_spec(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "zmq":
            return None
        return real_find_spec(name, *args, **kwargs)

    monkeypatch.setattr(importlib.util, "find_spec", fake_find_spec)
    with pytest.raises(ConfigError, match="nb-zmq"):
        GatewayClient("zmq+tcp://127.0.0.1:7211", "alpha1", secret_for("alpha1"), accounts=[STOCK])
    with pytest.raises(ConfigError, match="nb-zmq"):
        GatewayClient("tcp://127.0.0.1:7201", "alpha1", secret_for("alpha1"), accounts=[STOCK], channel_mode="split")


async def test_nb_zmq_curve_session_rejects_cert_sha256_binding() -> None:
    """T-NB-ZMQ-62: CURVE zmq+tcp client receiving challenge cb_type='qgw-cert-sha256' aborts without hello."""
    zmq = pytest.importorskip("zmq")
    z85 = pytest.importorskip("zmq.utils.z85")

    srv_pub, _ = zmq.curve_keypair()
    sent_frames: list[bytes] = []

    class _FakeCurveTransport:
        def __init__(self, handler: ClientHandler) -> None:
            self._h = handler
            self.closed = False

        async def connect(self, timeout_s: float) -> None:
            chal = encode_envelope(
                t="challenge",
                ts_us=1,
                codec=CODEC_JSON,
                p={
                    "proto": NB_PROTO,
                    "gateway_id": "qgw-test",
                    "server_nonce": nb_auth.b64url_encode(nb_auth.new_nonce()),
                    "codecs": ["msgpack", "json"],
                    "cb_type": "qgw-cert-sha256",
                    "auth": ["hmac-sha256"],
                },
            )
            self._h.on_frame(chal)

        def send(self, frame: bytes, prio: Prio = Prio.HI, coalesce_key: str | None = None) -> bool:
            sent_frames.append(frame)
            return True

        def close(self, reason: str) -> None:
            if not self.closed:
                self.closed = True
                self._h.on_disconnect(reason)

        def security(self) -> Any:
            from qmt_gateway.transport.spi import SessionSecurity

            return SessionSecurity(
                transport="zmq+tcp",
                encrypted=True,
                cb_type="qgw-curve-server-key",
                cb_candidates=(z85.decode(srv_pub),),
            )

        def pause_reading(self) -> None:
            pass

        def resume_reading(self) -> None:
            pass

    states: list[tuple[ClientState, str | None]] = []
    client = GatewayClient(
        "zmq+tcp://127.0.0.1:7211",
        "alpha1",
        secret_for("alpha1"),
        accounts=[STOCK],
        zmq=ZmqClientSettings(server_public_key=srv_pub.decode("ascii")),
        handlers=ClientHandlers(on_connection_state=lambda s, d: states.append((s, d))),
        _hooks=ClientHooks(transport_factory=lambda _u, _o, h: _FakeCurveTransport(h)),
    )
    await client.start()
    try:
        await wait_until(lambda: any(s is ClientState.BACKOFF for s, _ in states))
        assert sent_frames == []
        assert any(s is ClientState.BACKOFF and d and "protocol" in d for s, d in states)
    finally:
        await client.close()


async def test_nb_zmq_curve_rpc_roundtrip_and_reconnect(tmp_path: Path) -> None:
    """T-NB-ZMQ-63: full RPC roundtrip and disconnect/reconnect over CURVE zmq+tcp."""
    zmq = pytest.importorskip("zmq")
    srv_pub, srv_sec = zmq.curve_keypair()
    cli_pub, cli_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "srv", "srv", srv_pub, srv_sec)
    cpub_f, csec_f = _write_curve_files(tmp_path / "cli", "cli", cli_pub, cli_sec)

    async with NbHarness(
        tmp_path,
        listeners=[
            {
                "url": "zmq+tcp://127.0.0.1:0",
                "zmq": {"curve": {"public_key_file": str(pub_f), "secret_key_file": str(sec_f)}},
            }
        ],
        strategies={"alpha1": {"zmq_curve_public_keys": [cli_pub.decode("ascii")]}},
    ) as h:
        stop_tk = asyncio.Event()

        async def _tk() -> None:
            while not stop_tk.is_set():
                h.advance(50)
                await asyncio.sleep(0.02)

        tk = asyncio.create_task(_tk())
        events: list[NbEvent] = []
        client = GatewayClient(
            h.url(),
            "alpha1",
            secret_for("alpha1"),
            accounts=[STOCK],
            zmq=ZmqClientSettings(
                server_public_key=srv_pub.decode("ascii"),
                public_key_file=str(cpub_f),
                secret_key_file=str(csec_f),
            ),
            handlers=ClientHandlers(on_event=lambda ev: events.append(ev)),
        )
        await client.start()
        try:
            await client.wait_ready(timeout=5.0)
            ping = await client.sys_ping()
            assert ping.server_us > 0
            placed = await client.place_order(
                account_id=STOCK,
                client_order_id=client.new_client_order_id(),
                biz="BUY",
                symbol="600000.SH",
                qty=100,
                price_type="LIMIT",
                price_e4=102300,
            )
            assert placed.order.order_uid >= 1

            # Drop active session from server side -> SDK reconnects cleanly and continues RPCs.
            sess = h.hub.active["alpha1"]
            h.hub.evict(sess, "server_stop", h.hub._bye(sess, E_SESSION_CLOSED, "server_stop"))
            await wait_until(lambda: client.stats.sessions >= 2, timeout=5.0)
            await client.wait_ready(timeout=5.0)
            orders = await client.query_orders(account_id=STOCK)
            assert len(orders.orders) == 1
        finally:
            stop_tk.set()
            await tk
            await client.close()


# ============================================================================================== T-NB-QCH-20..23


async def test_split_session_reconnect_heals_quotes(tmp_path: Path) -> None:
    """T-NB-QCH-20: after main session disconnects and reconnects, split SDK heals quotes via snapshot."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "hb_interval_ms": 250}},
    ) as h:
        stop_tk = asyncio.Event()

        async def _tk() -> None:
            while not stop_tk.is_set():
                h.advance(50)
                await asyncio.sleep(0.02)

        tk = asyncio.create_task(_tk())
        quotes: list[QuoteSnapshot] = []
        client = GatewayClient(
            h.url(),
            "alpha1",
            secret_for("alpha1"),
            accounts=[STOCK],
            channel_mode="split",
            handlers=ClientHandlers(on_quote=lambda q: quotes.append(q)),
        )
        await client.start()
        try:
            await client.wait_ready(timeout=5.0)
            await client.subscribe_quotes(["600000.SH"])
            await wait_until(
                lambda: h.hub.quote_channel is not None
                and h.hub.quote_channel.publisher.active_subscribers >= 1  # type: ignore[attr-defined]
            )
            await asyncio.sleep(0.05)

            # Update LVC snapshot directly, force main session reconnect -> split heals new price via snapshot.
            row1 = [
                "600000.SH", 1765000001000, 10.89, 10.10, 10.90, 10.05, 10.00,
                2000, 20000.0, [10.88], [10], [10.89], [10], 0,
            ]
            h.svc._app.quotes.ingest_rows("htsc-01", [row1], h.clock.now_us())
            quotes.clear()
            sess = h.hub.active["alpha1"]
            h.hub.evict(sess, "server_stop", h.hub._bye(sess, E_SESSION_CLOSED, "server_stop"))
            await wait_until(lambda: client.stats.sessions >= 2, timeout=5.0)
            await wait_until(lambda: any(q.symbol == "600000.SH" and q.last_e4 == 108900 for q in quotes), timeout=5.0)
        finally:
            stop_tk.set()
            await tk
            await client.close()


async def test_quote_channel_only_drop_rebuilds_without_main_reconnect(tmp_path: Path) -> None:
    """T-NB-QCH-21: quote channel silence > 3*hb_interval_ms rebuilds SUB and snapshots without main reconnect."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "hb_interval_ms": 200}},
    ) as h:
        stop_tk = asyncio.Event()

        async def _tk() -> None:
            while not stop_tk.is_set():
                h.advance(50)
                await asyncio.sleep(0.02)

        tk = asyncio.create_task(_tk())
        quotes: list[QuoteSnapshot] = []
        sub_connects = 0
        from qmt_gateway.transport import registry

        def sub_factory(cb: Any) -> Any:
            real_sub = registry.create_quote_subscriber(cb)

            class _WrapSub:
                async def connect(self, url: str, *, server_public_key: str | None = None) -> None:
                    nonlocal sub_connects
                    sub_connects += 1
                    if sub_connects == 1:
                        # Simulate network blackhole on first SUB connection (no heartbeats arrive).
                        return None
                    await real_sub.connect(url, server_public_key=server_public_key)

                def set_topics(self, topics: Any) -> None:
                    real_sub.set_topics(topics)

                async def close(self) -> None:
                    await real_sub.close()

            return _WrapSub()

        client = GatewayClient(
            h.url(),
            "alpha1",
            secret_for("alpha1"),
            accounts=[STOCK],
            channel_mode="split",
            handlers=ClientHandlers(on_quote=lambda q: quotes.append(q)),
            _hooks=ClientHooks(quote_subscriber_factory=sub_factory),
        )
        await client.start()
        try:
            await client.wait_ready(timeout=5.0)
            await client.subscribe_quotes(["600000.SH"])
            row2 = [
                "600000.SH", 1765000002000, 10.99, 10.10, 11.00, 10.05, 10.00,
                3000, 30000.0, [10.98], [10], [10.99], [10], 0,
            ]
            h.svc._app.quotes.ingest_rows("htsc-01", [row2], h.clock.now_us())
            await wait_until(lambda: sub_connects >= 2, timeout=3.0)
            await wait_until(lambda: any(q.symbol == "600000.SH" and q.last_e4 == 109900 for q in quotes), timeout=3.0)
            assert client.stats.sessions == 1
            assert client.state is ClientState.LIVE
        finally:
            stop_tk.set()
            await tk
            await client.close()


async def test_unsubscribe_drops_inflight_quotes(tmp_path: Path) -> None:
    """T-NB-QCH-22: after unsubscribe_quotes returns, handler receives zero real or late in-flight quotes."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "hb_interval_ms": 250}},
    ) as h:
        delivered: list[tuple[str, int]] = []
        client = GatewayClient(
            h.url(),
            "alpha1",
            secret_for("alpha1"),
            accounts=[STOCK],
            channel_mode="split",
            handlers=ClientHandlers(on_quote=lambda q: delivered.append((q.symbol, q.last_e4))),
        )
        await client.start()
        try:
            await client.wait_ready(timeout=5.0)
            await client.subscribe_quotes(["600000.SH"])
            assert h.hub.quote_channel is not None
            pub = h.hub.quote_channel.publisher
            await wait_until(
                lambda: client._gen is not None
                and client._gen.qch_prefix_b != b""
                and pub.active_subscribers >= 1  # type: ignore[attr-defined]
                and len(pub._sub_counts) >= 2  # type: ignore[attr-defined]
            )
            # Positive control over real XPUB -> SUB pipeline before unsubscribe.
            h.hub.fanout.on_quote(_snap("600000.SH", 106000))
            await wait_until(lambda: ("600000.SH", 106000) in delivered, timeout=2.0)

            gen = client._gen
            assert gen is not None
            await client.unsubscribe_quotes(["600000.SH"])
            delivered.clear()
            # Real server publish after unsubscribe produces nothing, and late in-flight frame is also filtered.
            h.hub.fanout.on_quote(_snap("600000.SH", 106500))
            payload = encode_envelope(t="quote", ts_us=1, codec="msgpack", p=_snap("600000.SH", 107000))
            client._on_qch_msg(gen, gen.qch_prefix_b + b"600000.SH|", payload)
            await asyncio.sleep(0.05)
            assert delivered == []
        finally:
            await client.close()


async def test_split_channel_delivers_quotes_across_source_switches(tmp_path: Path) -> None:
    """Switching to a source with a slower clock and back must not be dropped as out-of-order quotes."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "hb_interval_ms": 250}},
    ) as h:
        got: list[tuple[str, int | None]] = []
        client = GatewayClient(
            h.url(),
            "alpha1",
            secret_for("alpha1"),
            accounts=[STOCK],
            channel_mode="split",
            handlers=ClientHandlers(on_quote=lambda q: got.append((q.source, q.last_e4))),
        )
        await client.start()
        try:
            await client.wait_ready(timeout=5.0)
            await client.subscribe_quotes(["600000.SH"])
            await wait_until(lambda: client._gen is not None and client._gen.qch_prefix_b != b"")
            gen = client._gen
            assert gen is not None
            topic = gen.qch_prefix_b + b"600000.SH|"

            async def feed(expect: bool, **changes: Any) -> None:
                snap = msgspec.structs.replace(_snap(), **changes)
                client._on_qch_msg(gen, topic, encode_envelope(t="quote", ts_us=1, codec="msgpack", p=snap))
                if expect:
                    await wait_until(lambda: got[-1:] == [(snap.source, snap.last_e4)], timeout=2.0)

            await feed(True, last_e4=1, exch_ts_ms=9_000)
            await feed(True, last_e4=2, exch_ts_ms=5_000, source="tickflow", source_epoch=1)
            await feed(False, last_e4=3, exch_ts_ms=9_100)  # reordered frame of the previous source
            await feed(False, last_e4=4, exch_ts_ms=4_000, source="tickflow", source_epoch=1)
            await feed(True, last_e4=5, exch_ts_ms=4_500, source_epoch=2)
            assert got == [("", 1), ("tickflow", 2), ("", 5)]
        finally:
            await client.close()


async def test_blocking_quote_handler_does_not_delay_events(tmp_path: Path) -> None:
    """T-NB-QCH-23: blocking on_quote handler in split mode does not delay on_event delivery."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "hb_interval_ms": 250}},
    ) as h:
        stop_tk = asyncio.Event()

        async def _tk() -> None:
            while not stop_tk.is_set():
                h.advance(50)
                await asyncio.sleep(0.02)

        tk = asyncio.create_task(_tk())
        quote_entered = asyncio.Event()
        release_quote = asyncio.Event()
        events: list[NbEvent] = []

        async def slow_on_quote(q: QuoteSnapshot) -> None:
            quote_entered.set()
            await release_quote.wait()

        client = GatewayClient(
            h.url(),
            "alpha1",
            secret_for("alpha1"),
            accounts=[STOCK],
            channel_mode="split",
            handlers=ClientHandlers(on_quote=slow_on_quote, on_event=lambda ev: events.append(ev)),
        )
        await client.start()
        try:
            await client.wait_ready(timeout=5.0)
            await client.subscribe_quotes(["600000.SH"])
            await wait_until(lambda: client._gen is not None and client._gen.qch_sub is not None)
            assert h.hub.quote_channel is not None
            await wait_until(lambda: h.hub.quote_channel.publisher.active_subscribers >= 1)  # type: ignore[attr-defined]
            await asyncio.sleep(0.05)

            h.hub.fanout.on_quote(_snap("600000.SH", 105500))
            await asyncio.wait_for(quote_entered.wait(), timeout=2.0)

            # While on_quote is blocked, place an order and verify ack event arrives promptly.
            await client.place_order(
                account_id=STOCK,
                client_order_id=client.new_client_order_id(),
                biz="BUY",
                symbol="600000.SH",
                qty=100,
                price_type="LIMIT",
                price_e4=102300,
            )
            await wait_until(lambda: len(events) >= 1, timeout=2.0)
            assert events[0].type == "ack"
        finally:
            release_quote.set()
            stop_tk.set()
            await tk
            await client.close()


# ============================================================================================== Regressions


async def test_sdk_zmq_proactor_loop_fails_fast_without_hang(monkeypatch: pytest.MonkeyPatch) -> None:
    """P1 regression: simulated Windows Proactor (no add_reader/remove_reader) fails fast with ConfigError
    and never blocks in ctx.term()."""
    pytest.importorskip("zmq")
    from qmt_gateway.transport import registry
    from qmt_gateway.transport.spi import TransportOptions
    from tests.helpers.transport_kit import RecordingClientHandler

    loop = asyncio.get_running_loop()

    def _no_selector(*_a: Any, **_kw: Any) -> Any:
        raise NotImplementedError("ProactorEventLoop has no add_reader/remove_reader")

    monkeypatch.setattr(loop, "add_reader", _no_selector)
    monkeypatch.setattr(loop, "remove_reader", _no_selector)

    # 1. Direct ZmqClientTransport.connect() raises ConfigError promptly without hanging in ctx.term().
    tr = registry.create_client("zmq+tcp://127.0.0.1:9", TransportOptions(), RecordingClientHandler())
    with pytest.raises(ConfigError, match="Selector"):
        await asyncio.wait_for(tr.connect(0.5), timeout=2.0)

    # 2. GatewayClient enters permanent FAILED("config") without retry loop or hang.
    cli = GatewayClient("zmq+tcp://127.0.0.1:9", "alpha1", secret_for("alpha1"), accounts=[STOCK])
    await cli.start()
    try:
        await asyncio.wait_for(wait_until(lambda: cli.state is ClientState.FAILED), timeout=2.0)
        assert cli.state_detail == "config"
    finally:
        await cli.close()


