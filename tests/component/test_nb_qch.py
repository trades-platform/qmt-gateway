"""Northbound split quote channel tests (T-NB-QCH-01..15)."""

from __future__ import annotations

import asyncio
import logging
import os
import socket
import sys
import time
from pathlib import Path

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import MSG_QUOTE
from qmt_gateway.domain.models import QuoteSnapshot
from qmt_gateway.northbound.runtime import start_northbound
from qmt_gateway.service import GatewayService
from qmt_gateway.transport import registry
from qmt_gateway.transport.spi import ZmqClientSettings, ZmqQuotePublisherSettings
from tests.helpers.nb_harness import NbHarness, build_config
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


def _snap(symbol: str = "600000.SH", last_e4: int = 102300) -> QuoteSnapshot:
    return QuoteSnapshot(
        symbol=symbol,
        level="LEVEL_1",
        exch_ts_ms=1765000000000,
        recv_us=1765000000000000,
        last_e4=last_e4,
        open_e4=101000,
        high_e4=103000,
        low_e4=100500,
        pre_close_e4=100000,
        volume=1000,
        amount_e4=102300000,
        bid_px_e4=[102200],
        bid_vol=[100],
        ask_px_e4=[102300],
        ask_vol=[100],
        status=0,
        stale=False,
    )


# ============================================================================================== T-NB-QCH-01..04


async def test_nb_qch_02_loopback_publisher_publishes_and_rejects_non_loopback() -> None:
    """T-NB-QCH-02: loopback plaintext publisher works on loopback, rejects non-loopback via ZAP & counts matched."""
    pytest.importorskip("zmq")
    pub = registry.create_quote_publisher("zmqpub+tcp://127.0.0.1:0", ZmqQuotePublisherSettings())
    await pub.start()
    pub.register_token("tok1")
    got: list[tuple[bytes, bytes]] = []
    sub = registry.create_quote_subscriber(lambda t, p: got.append((t, p)))
    try:
        assert pub.server_public_key is None
        allowed, reason, _u, _m = pub._zap_admit("203.0.113.5", "NULL", None)  # type: ignore[attr-defined]
        assert not allowed and reason == "non_loopback_null"

        # Unmatched publish does not increment nb_qch_published_total.
        assert pub.publish(b"q.tok1.600000.SH|", b"nobody-subscribed") is False
        assert pub.metrics_snapshot().get("nb_qch_published_total", 0) == 0

        sub.set_topics([b"q.tok1."])
        await sub.connect(pub.bound_address)
        await wait_until(lambda: pub.active_subscribers >= 1)
        # Allow ZMQ subscription propagation before publishing.
        for i in range(20):
            pub.publish(b"q.tok1.600000.SH|", f"m{i}".encode())
            if got:
                break
            await asyncio.sleep(0.02)
        assert got and got[-1][0] == b"q.tok1.600000.SH|"
        assert pub.metrics_snapshot().get("nb_qch_published_total", 0) >= 1
    finally:
        await sub.close()
        await pub.stop(0.2)


async def test_nb_qch_03_unknown_pubkey_subscriber_rejected(tmp_path: Path) -> None:
    """T-NB-QCH-03: CURVE XPUB rejects unknown subscriber public key in ZAP and counts rejection."""
    zmq = pytest.importorskip("zmq")
    srv_pub, srv_sec = zmq.curve_keypair()
    ok_pub, _ = zmq.curve_keypair()
    bad_pub, bad_sec = zmq.curve_keypair()
    pub_f, sec_f = _write_curve_files(tmp_path / "qc", "qc", srv_pub, srv_sec)

    pub = registry.create_quote_publisher(
        "zmqpub+tcp://127.0.0.1:0",
        ZmqQuotePublisherSettings(
            public_key_file=str(pub_f),
            secret_key_file=str(sec_f),
            client_curve_keys=((ok_pub.decode("ascii"), "alpha1"),),
            pool="remote",
        ),
    )
    await pub.start()
    got: list[tuple[bytes, bytes]] = []
    sub = registry.create_quote_subscriber(
        lambda t, p: got.append((t, p)),
        zmq_client=ZmqClientSettings(
            server_public_key=srv_pub.decode("ascii"),
            public_key=bad_pub.decode("ascii"),
            secret_key=bad_sec.decode("ascii"),
        ),
    )
    try:
        sub.set_topics([b"q."])
        await sub.connect(pub.bound_address, server_public_key=srv_pub.decode("ascii"))
        await wait_until(lambda: pub.metrics_snapshot().get("nb_qch_rejected_total{reason=unknown_key}", 0) >= 1)
        pub.publish(b"q.tok.600000.SH|", b"secret")
        await asyncio.sleep(0.05)
        assert got == []
        assert pub.active_subscribers == 0
    finally:
        await sub.close()
        await pub.stop(0.2)


# ============================================================================================== T-NB-QCH-05..13


async def test_nb_qch_05_split_main_channel_carries_no_quotes(tmp_path: Path) -> None:
    """T-NB-QCH-05: split session main channel receives zero quote frames."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0"}},
    ) as h:
        cli = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        qc = (await cli.rpc("get_quote_channel")).p
        assert qc is not None
        got: list[tuple[bytes, bytes]] = []
        sub = registry.create_quote_subscriber(lambda t, p: got.append((t, p)))
        try:
            sub.set_topics([qc["topic_prefix"].encode()])
            await sub.connect(qc["url"])
            assert h.hub.quote_channel is not None
            await wait_until(lambda: h.hub.quote_channel.publisher.active_subscribers >= 1)  # type: ignore[attr-defined]
            await asyncio.sleep(0.05)
            assert (await cli.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
            h.hub.fanout.on_quote(_snap("600000.SH", 105500))
            await wait_until(lambda: len(got) == 1)
            await asyncio.sleep(0.03)
            assert not any(f.t == MSG_QUOTE for f in cli.frames)
        finally:
            await sub.close()
            cli.close()


async def test_nb_qch_06_payload_byte_identical_to_multiplexed_msgpack(tmp_path: Path) -> None:
    """T-NB-QCH-06: split quote channel frame 2 is byte-identical to msgpack multiplexed quote frame."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}, "mux": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0"}},
    ) as h:
        cli_a = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        cli_m = await h.connect("mux", channel_mode="multiplexed", codecs=("msgpack",))
        qc = (await cli_a.rpc("get_quote_channel")).p
        assert qc is not None
        got: list[tuple[bytes, bytes]] = []
        sub = registry.create_quote_subscriber(lambda t, p: got.append((t, p)))
        try:
            sub.set_topics([f"{qc['topic_prefix']}600000.SH|".encode()])
            await sub.connect(qc["url"])
            assert h.hub.quote_channel is not None
            await wait_until(lambda: h.hub.quote_channel.publisher.active_subscribers >= 1)  # type: ignore[attr-defined]
            await asyncio.sleep(0.05)
            assert (await cli_a.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
            assert (await cli_m.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
            h.hub.fanout.on_quote(_snap("600000.SH", 105500))
            await wait_until(lambda: len(got) == 1)
            mux_q = await cli_m.recv_until(MSG_QUOTE)
            assert got[0][1] == mux_q.raw
        finally:
            await sub.close()
            cli_a.close()
            cli_m.close()


async def test_nb_qch_07_no_cross_session_quote_leakage(tmp_path: Path) -> None:
    """T-NB-QCH-07: unsubscribed session B and broad/wildcard SUB ('', 'q.', 'h.', partial token) receive nothing;
    under CURVE, strategy B's key cannot subscribe strategy A's active token either."""
    zmq = pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path / "plain",
        strategies={"alpha1": {}, "beta2": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "hb_interval_ms": 250}},
    ) as h:
        cli_a = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        cli_b = await h.connect("beta2", channel_mode="split", codecs=("msgpack",))
        qc_a = (await cli_a.rpc("get_quote_channel")).p
        qc_b = (await cli_b.rpc("get_quote_channel")).p
        assert qc_a is not None and qc_b is not None
        got_a: list[bytes] = []
        got_b: list[bytes] = []
        got_wild: list[tuple[bytes, bytes]] = []
        sub_a = registry.create_quote_subscriber(lambda _t, p: got_a.append(p))
        sub_b = registry.create_quote_subscriber(lambda _t, p: got_b.append(p))
        sub_wild = registry.create_quote_subscriber(lambda t, p: got_wild.append((t, p)))
        try:
            sub_a.set_topics([f"{qc_a['topic_prefix']}600000.SH|".encode(), qc_a["hb_topic"].encode()])
            sub_b.set_topics([f"{qc_b['topic_prefix']}600000.SH|".encode()])
            # Broad/wildcard/partial prefixes must all be rejected by XPUB_MANUAL.
            partial_a = qc_a["topic_prefix"][:8].encode()
            sub_wild.set_topics([b"", b"q.", b"h.", partial_a, b"q.nonexistent."])
            await sub_a.connect(qc_a["url"])
            await sub_b.connect(qc_b["url"])
            await sub_wild.connect(qc_a["url"])
            assert h.hub.quote_channel is not None
            await wait_until(lambda: h.hub.quote_channel.publisher.active_subscribers >= 3)  # type: ignore[attr-defined]
            await asyncio.sleep(0.05)
            assert (await cli_a.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
            h.hub.fanout.on_quote(_snap("600000.SH", 105500))
            h.advance(300)
            await wait_until(lambda: len(got_a) >= 2)
            await asyncio.sleep(0.05)
            assert got_b == []
            assert got_wild == [], f"wildcard subscriber leaked frames: {got_wild!r}"
        finally:
            await sub_wild.close()
            await sub_a.close()
            await sub_b.close()
            cli_a.close()
            cli_b.close()

    # CURVE User-Id isolation: strategy B's CURVE key cannot subscribe to strategy A's exact token.
    q_pub, q_sec = zmq.curve_keypair()
    a_pub, a_sec = zmq.curve_keypair()
    b_pub, b_sec = zmq.curve_keypair()
    q_pub_f, q_sec_f = _write_curve_files(tmp_path / "curve", "qch", q_pub, q_sec)
    async with NbHarness(
        tmp_path / "curve_gw",
        strategies={
            "alpha1": {"zmq_curve_public_keys": [a_pub.decode("ascii")]},
            "beta2": {"zmq_curve_public_keys": [b_pub.decode("ascii")]},
        },
        northbound={
            "quote_channel": {
                "url": "zmqpub+tcp://127.0.0.1:0",
                "curve": {"public_key_file": str(q_pub_f), "secret_key_file": str(q_sec_f)},
            }
        },
    ) as h2:
        cli_a2 = await h2.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        qc_a2 = (await cli_a2.rpc("get_quote_channel")).p
        assert qc_a2 is not None
        got_a2: list[bytes] = []
        got_b_stolen: list[bytes] = []
        sub_a2 = registry.create_quote_subscriber(
            lambda _t, p: got_a2.append(p),
            zmq_client=ZmqClientSettings(
                server_public_key=q_pub.decode("ascii"),
                public_key=a_pub.decode("ascii"),
                secret_key=a_sec.decode("ascii"),
            ),
        )
        sub_b_steal = registry.create_quote_subscriber(
            lambda _t, p: got_b_stolen.append(p),
            zmq_client=ZmqClientSettings(
                server_public_key=q_pub.decode("ascii"),
                public_key=b_pub.decode("ascii"),
                secret_key=b_sec.decode("ascii"),
            ),
        )
        try:
            sub_a2.set_topics([qc_a2["topic_prefix"].encode()])
            sub_b_steal.set_topics([qc_a2["topic_prefix"].encode(), b"", b"q."])
            await sub_a2.connect(qc_a2["url"], server_public_key=qc_a2["server_curve_public_key"])
            await sub_b_steal.connect(qc_a2["url"], server_public_key=qc_a2["server_curve_public_key"])
            assert h2.hub.quote_channel is not None
            await wait_until(lambda: h2.hub.quote_channel.publisher.active_subscribers >= 2)  # type: ignore[attr-defined]
            await asyncio.sleep(0.05)
            assert (await cli_a2.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
            h2.hub.fanout.on_quote(_snap("600000.SH", 109900))
            await wait_until(lambda: len(got_a2) == 1)
            await asyncio.sleep(0.05)
            assert got_b_stolen == []
        finally:
            await sub_b_steal.close()
            await sub_a2.close()
            cli_a2.close()


async def test_nb_qch_08_unsubscribe_stops_publishing(tmp_path: Path) -> None:
    """T-NB-QCH-08: after unsubscribe_quotes returns, publisher emits no further quotes for that symbol."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0"}},
    ) as h:
        cli = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        qc = (await cli.rpc("get_quote_channel")).p
        assert qc is not None
        got: list[bytes] = []
        sub = registry.create_quote_subscriber(lambda _t, p: got.append(p))
        try:
            sub.set_topics([f"{qc['topic_prefix']}600000.SH|".encode()])
            await sub.connect(qc["url"])
            assert h.hub.quote_channel is not None
            await wait_until(lambda: h.hub.quote_channel.publisher.active_subscribers >= 1)  # type: ignore[attr-defined]
            await asyncio.sleep(0.05)
            assert (await cli.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
            h.hub.fanout.on_quote(_snap("600000.SH", 105500))
            await wait_until(lambda: len(got) == 1)
            got.clear()
            assert (await cli.rpc("unsubscribe_quotes", {"symbols": ["600000.SH"]})).e is None
            h.hub.fanout.on_quote(_snap("600000.SH", 106600))
            await asyncio.sleep(0.05)
            assert got == []
        finally:
            await sub.close()
            cli.close()


async def test_nb_qch_09_revoked_session_stops_quotes_and_heartbeats(tmp_path: Path) -> None:
    """T-NB-QCH-09: revoking a split session stops both quote publishing and quote heartbeats immediately."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "hb_interval_ms": 250}},
    ) as h:
        cli = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        qc = (await cli.rpc("get_quote_channel")).p
        assert qc is not None
        got: list[tuple[bytes, bytes]] = []
        sub = registry.create_quote_subscriber(lambda t, p: got.append((t, p)))
        try:
            sub.set_topics([qc["topic_prefix"].encode(), qc["hb_topic"].encode()])
            await sub.connect(qc["url"])
            assert h.hub.quote_channel is not None
            await wait_until(lambda: h.hub.quote_channel.publisher.active_subscribers >= 1)  # type: ignore[attr-defined]
            await asyncio.sleep(0.05)
            assert (await cli.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
            # Positive control: both quote and heartbeat arrive BEFORE revocation.
            h.hub.fanout.on_quote(_snap("600000.SH", 106600))
            h.advance(300)
            await wait_until(
                lambda: any(t.startswith(qc["topic_prefix"].encode()) for t, _ in got)
                and any(t == qc["hb_topic"].encode() for t, _ in got)
            )
            assert h.handle.close_sessions(strategy_id="alpha1") == 1
            got.clear()
            h.hub.fanout.on_quote(_snap("600000.SH", 107700))
            h.advance(300)
            await asyncio.sleep(0.05)
            assert got == []
        finally:
            await sub.close()
            cli.close()


async def test_nb_qch_10_tokens_never_appear_in_logs_or_metrics(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """T-NB-QCH-10: session quote channel tokens never appear in DEBUG logs or metric names/labels."""
    pytest.importorskip("zmq")
    caplog.set_level(logging.DEBUG)
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0"}},
    ) as h:
        cli = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        qc = (await cli.rpc("get_quote_channel")).p
        assert qc is not None
        token = qc["topic_prefix"][2:-1]
        assert (await cli.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
        h.hub.fanout.on_quote(_snap("600000.SH", 108800))
        h.advance(1000)
        snap = h.handle.metrics_snapshot()
        assert token not in caplog.text
        assert all(token not in k for k in snap)
        cli.close()


async def test_nb_qch_11_split_gets_params_and_rotates_token_on_reconnect(tmp_path: Path) -> None:
    """T-NB-QCH-11: split session fetches parameters via get_quote_channel; reconnect receives fresh token."""
    pytest.importorskip("zmq")
    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "hb_interval_ms": 400}},
    ) as h:
        cli1 = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        r1 = await cli1.rpc("get_quote_channel")
        assert r1.e is None and r1.p is not None
        qc1 = r1.p
        assert qc1["codec"] == "msgpack" and qc1["hb_interval_ms"] == 400
        assert qc1["topic_prefix"].startswith("q.") and qc1["hb_topic"].startswith("h.")
        cli1.close()

        cli2 = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        r2 = await cli2.rpc("get_quote_channel")
        assert r2.e is None and r2.p is not None
        assert r2.p["topic_prefix"] != qc1["topic_prefix"]
        assert r2.p["hb_topic"] != qc1["hb_topic"]
        cli2.close()


async def test_nb_qch_14_slow_subscriber_isolated_from_fast_and_main_hi(tmp_path: Path) -> None:
    """T-NB-QCH-14: slow subscriber hitting SNDHWM increments nb_qch_dropped_total; fast sub & main HI unaffected."""
    zmq = pytest.importorskip("zmq")
    zmq_asyncio = pytest.importorskip("zmq.asyncio")

    async with NbHarness(
        tmp_path,
        strategies={"alpha1": {}, "beta2": {}},
        northbound={"quote_channel": {"url": "zmqpub+tcp://127.0.0.1:0", "sndhwm": 1000}},
    ) as h:
        cli_a = await h.connect("alpha1", channel_mode="split", codecs=("msgpack",))
        cli_b = await h.connect("beta2", channel_mode="split", codecs=("msgpack",))
        qc_a = (await cli_a.rpc("get_quote_channel")).p
        qc_b = (await cli_b.rpc("get_quote_channel")).p
        assert qc_a is not None and qc_b is not None

        assert (await cli_a.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None
        assert (await cli_b.rpc("subscribe_quotes", {"symbols": ["600000.SH"]})).e is None

        # Fast sub reads actively with ample RCVHWM; slow sub never reads (RCVHWM=2).
        fast_got: list[bytes] = []
        sub_fast = registry.create_quote_subscriber(
            lambda _t, p: fast_got.append(p),
            zmq_client=ZmqClientSettings(rcvhwm=100_000),
        )
        ctx = zmq_asyncio.Context()
        sub_slow = ctx.socket(zmq.SUB)
        sub_slow.setsockopt(zmq.LINGER, 0)
        sub_slow.setsockopt(zmq.RCVHWM, 2)
        sub_slow.setsockopt(zmq.SUBSCRIBE, qc_b["topic_prefix"].encode())
        try:
            sub_fast.set_topics([qc_a["topic_prefix"].encode()])
            await sub_fast.connect(qc_a["url"])
            from qmt_gateway.transport.spi import Endpoint

            ep = Endpoint.parse(qc_b["url"])
            sub_slow.connect(f"tcp://{ep.url_host}:{ep.port}")
            assert h.hub.quote_channel is not None
            pub = h.hub.quote_channel.publisher
            await wait_until(lambda: pub.active_subscribers >= 2)  # type: ignore[attr-defined]
            await wait_until(lambda: len(pub._sub_counts) >= 2)  # type: ignore[attr-defined]

            # Saturate sub_slow's RCVHWM + loopback TCP buffer + publisher SNDHWM=1000 so XPUB_NODROP triggers EAGAIN.
            base = QuoteSnapshot(
                symbol="600000.SH",
                level="LEVEL_1",
                exch_ts_ms=1765000000000,
                recv_us=1765000000000000,
                last_e4=102300,
                open_e4=101000,
                high_e4=103000,
                low_e4=100500,
                pre_close_e4=100000,
                volume=1000,
                amount_e4=102300000,
                bid_px_e4=[102200, 102100, 102000, 101900, 101800],
                bid_vol=[100, 200, 300, 400, 500],
                ask_px_e4=[102300, 102400, 102500, 102600, 102700],
                ask_vol=[100, 200, 300, 400, 500],
                status=0,
                stale=False,
            )
            pushed = 0
            for i in range(40_000):
                h.hub.fanout.on_quote(base)
                pushed += 1
                if i % 200 == 199:
                    await asyncio.sleep(0.001)
                    if pub.metrics_snapshot().get("nb_qch_dropped_total", 0) >= 20 and pushed >= 1000:
                        break

            dropped = int(pub.metrics_snapshot().get("nb_qch_dropped_total", 0))
            assert dropped >= 1, f"expected nb_qch_dropped_total >= 1 after {pushed} pushes, got {dropped}"
            # Fast subscriber received 100% of pushed frames with zero loss.
            await wait_until(lambda: len(fast_got) == pushed, timeout=5.0)

            # Main channel HI RPC remains fast under quote load.
            t0 = time.monotonic()
            resp = await cli_a.rpc("sys.ping")
            assert resp.e is None and (time.monotonic() - t0) < 0.2
        finally:
            await sub_fast.close()
            sub_slow.close(linger=0)
            ctx.destroy(linger=0)
            cli_a.close()
            cli_b.close()


# ============================================================================================== T-NB-QCH-15


async def test_nb_qch_15_publisher_bind_failure_rolls_back_all_listeners(tmp_path: Path) -> None:
    """T-NB-QCH-15: if quote_channel fails to bind, every already-started listener is stopped and startup fails."""
    zmq = pytest.importorskip("zmq")
    busy = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    busy.bind(("127.0.0.1", 0))
    busy.listen(1)
    busy_port = busy.getsockname()[1]

    # Allocate a free port for the main listener so we can verify it is closed after rollback.
    probe_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    probe_sock.bind(("127.0.0.1", 0))
    main_port = probe_sock.getsockname()[1]
    probe_sock.close()

    cfg = build_config(
        tmp_path / "gw.db",
        listeners=[{"url": f"tcp://127.0.0.1:{main_port}"}],
        northbound={"quote_channel": {"url": f"zmqpub+tcp://127.0.0.1:{busy_port}"}},
    )
    svc = await GatewayService.start(cfg, clock=FakeClock(), run_ticker=False)
    try:
        with pytest.raises((OSError, zmq.ZMQError)):
            await start_northbound(svc, cfg, run_ticker=False)
        # Main listener must be rolled back (port no longer listening).
        check = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            assert check.connect_ex(("127.0.0.1", main_port)) != 0
        finally:
            check.close()
    finally:
        busy.close()
        await svc.stop(grace_s=0.2)


# ============================================================================================== Regressions


async def test_qch_single_subscriber_per_token_and_rebuild() -> None:
    """P1 regression: at most 1 active subscriber pipe per session token; second live SUB on the same token
    is rejected (preventing same-token HWM stalls), while rebuild after disconnect succeeds immediately."""
    pytest.importorskip("zmq")
    pub = registry.create_quote_publisher("zmqpub+tcp://127.0.0.1:0", ZmqQuotePublisherSettings(max_subscribers=8))
    await pub.start()
    pub.register_token("tokA")
    got1: list[bytes] = []
    got2: list[bytes] = []
    got3: list[bytes] = []
    sub1 = registry.create_quote_subscriber(lambda _t, p: got1.append(p))
    sub2 = registry.create_quote_subscriber(lambda _t, p: got2.append(p))
    sub3 = registry.create_quote_subscriber(lambda _t, p: got3.append(p))
    try:
        sub1.set_topics([b"q.tokA."])
        await sub1.connect(pub.bound_address)
        await wait_until(lambda: len(pub._sub_counts) == 1)  # type: ignore[attr-defined]

        # Second concurrent SUB attempting the exact same token must be rejected.
        sub2.set_topics([b"q.tokA."])
        await sub2.connect(pub.bound_address)
        await wait_until(
            lambda: pub.metrics_snapshot().get("nb_qch_rejected_total{reason=duplicate_token_sub}", 0) >= 1
        )
        assert pub.publish(b"q.tokA.600000.SH|", b"only-sub1") is True
        await wait_until(lambda: got1 == [b"only-sub1"])
        await asyncio.sleep(0.05)
        assert got2 == []

        # After sub1 disconnects, a rebuilt sub3 for the same token is immediately accepted.
        await sub1.close()
        await wait_until(lambda: len(pub._sub_counts) == 0)  # type: ignore[attr-defined]
        sub3.set_topics([b"q.tokA."])
        await sub3.connect(pub.bound_address)
        await wait_until(lambda: len(pub._sub_counts) == 1)  # type: ignore[attr-defined]
        assert pub.publish(b"q.tokA.600000.SH|", b"after-rebuild") is True
        await wait_until(lambda: got3 == [b"after-rebuild"])
    finally:
        await sub3.close()
        await sub2.close()
        await sub1.close()
        await pub.stop(0.2)


