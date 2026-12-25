"""SDK connection supervision and verification order (design D9/D10/D21, tasks §20.1): T-NB-SDK-01..09 and
T-NB-SDK-62 (public ``ws_headers``).

Servers are :class:`tests.helpers.nb_fake_server.FakeNbServer` (real server transports + scripted handshake) and
``RawTlsServer`` (a protocol-less TLS listener that records every decrypted byte the client writes).
"""

from __future__ import annotations

import asyncio
import json
import logging
import ssl
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import msgspec
import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_SESSION_CLOSED
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.sdk import ClientFailedError, ClientHandlers, ClientState, GatewayClient, NbEvent, TlsClientSettings
from qmt_gateway.sdk.client import ClientHooks
from qmt_gateway.transport.spi import ClientHandler, ClientTransport, Endpoint, TransportOptions
from qmt_gateway.transport.ws import WsClientTransport, WsSettings
from tests.helpers.nb_fake_server import (
    EPOCH_A,
    EPOCH_B,
    STOCK,
    FakeNbServer,
    RawTlsServer,
    fake_secret,
    sample_payload,
    sdk_client,
)
from tests.helpers.nb_sdk_kit import handshake, live, tick_until
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import wait_until
import time
from qmt_gateway.domain.models import OrderSnapshot
from qmt_gateway.sdk import SdkUsageError
from tests.helpers.nb_client import Frame
from tests.helpers.nb_fake_server import (
    NO_REPLY,
    FakeConn,
    sample_order,
)
from tests.helpers.nb_harness import NbHarness
from tests.helpers.nb_sdk_kit import (
    Gate,
    advance,
    hub_client,
    store_doc,
    write_store,
)
import random
from collections.abc import Callable
import qmt_gateway.sdk.client as sdk_client_mod
from qmt_gateway.constants import E_PAYLOAD_TOO_LARGE, E_SESSION_REPLACED, NB_SCHEMES
from qmt_gateway.transport import registry
from tests.helpers.nb_fake_server import (
    CREDIT,
)
from tests.helpers.nb_harness import secret_for
from tests.helpers.nb_sdk_kit import (
    conn_at,
    emit,
)

SECRET = fake_secret("alpha1")


class _States:
    def __init__(self) -> None:
        self.seen: list[tuple[ClientState, str | None]] = []

    def __call__(self, state: ClientState, detail: str | None) -> None:
        self.seen.append((state, detail))

    def details(self, state: ClientState) -> list[str | None]:
        return [d for s, d in self.seen if s is state]


async def _closed_quietly(cli: GatewayClient) -> None:
    await asyncio.wait_for(cli.close(), 5)


# ============================================================================================ 01 / 02


async def test_nb_sdk_01_plaintext_remote_url_rejected_at_construction() -> None:
    for url in (
        "ws://203.0.113.7:7280/qgw",
        "tcp://203.0.113.7:7201",
        "tcp://localhost:7201",
        "ws://10.0.0.5:7280/qgw",
        "tcp://[::ffff:127.0.0.1]:7201",
        "tcp://127.1:7201",
        "zmq+tcp://203.0.113.7:7201",
        "http://127.0.0.1:7201",
    ):
        with pytest.raises(ConfigError):
            GatewayClient(url, "alpha1", SECRET, accounts=[STOCK])
    # Encrypted remote URLs and loopback plaintext are accepted (nothing is connected at construction).
    for url in (
        "tls://203.0.113.7:7443",
        "wss://gw.example.com:8443/qgw",
        "tcp://127.0.0.1:7201",
        "ws://[::1]:7/q",
        "zmq+tcp://127.0.0.1:7201",
    ):
        cli = GatewayClient(url, "alpha1", SECRET, accounts=[STOCK])
        assert cli.state is ClientState.CLOSED and cli.stats.connect_attempts == 0
        assert SECRET not in repr(cli)


async def test_nb_sdk_02_unsupported_platform_scheme_fails_without_reconnect(tmp_path: Path) -> None:
    if sys.platform != "win32":
        with pytest.raises(ConfigError):
            GatewayClient("npipe://./pipe/qgw-nb", "alpha1", SECRET, accounts=[STOCK])
    else:
        with pytest.raises(ConfigError):
            GatewayClient(f"unix://{tmp_path.as_posix()}/nb.sock", "alpha1", SECRET, accounts=[STOCK])

    # A permanent configuration error surfacing at connect time is never retried either.
    calls: list[str] = []

    def factory(url: str, opts: TransportOptions, handler: ClientHandler) -> ClientTransport:
        calls.append(url)
        raise ConfigError("transport scheme not available on this platform")

    clock = FakeClock()
    states = _States()
    cli = GatewayClient(
        "tcp://127.0.0.1:9",
        "alpha1",
        SECRET,
        accounts=[STOCK],
        clock=clock,
        handlers=ClientHandlers(on_connection_state=states),
        _hooks=ClientHooks(transport_factory=factory),
    )
    await cli.start()
    with pytest.raises(ClientFailedError) as ei:
        await asyncio.wait_for(cli.wait_closed(), 5)
    assert ei.value.reason == "config"
    for _ in range(5):
        clock.advance(60)
        await asyncio.sleep(0.01)
    assert calls == ["tcp://127.0.0.1:9"] and cli.state is ClientState.FAILED
    assert ClientState.BACKOFF not in [s for s, _ in states.seen]
    await _closed_quietly(cli)


# ============================================================================================ 03 / 04


async def test_nb_sdk_03_default_rejects_tls12_only_server(pki: PkiMaterial) -> None:
    raw = await RawTlsServer(pki.server_a_cert, pki.server_a_key, max_version=ssl.TLSVersion.TLSv1_2).start()
    try:
        states = _States()
        cli = GatewayClient(
            raw.url("tls"),
            "alpha1",
            SECRET,
            accounts=[STOCK],
            tls=TlsClientSettings(ca_file=str(pki.ca_cert)),
            clock=FakeClock(),
            handlers=ClientHandlers(on_connection_state=states),
        )
        await cli.start()
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        detail = cli.state_detail or ""
        assert detail.startswith("connect_failed"), detail
        assert raw.handshakes_ok == 0 and raw.total_bytes == 0
        assert ClientState.AUTHENTICATING not in [s for s, _ in states.seen]
        await _closed_quietly(cli)

        # Explicit TLSv1_2 opt-in completes the TLS handshake (and still writes nothing before the challenge).
        cli12 = GatewayClient(
            raw.url("tls"),
            "alpha1",
            SECRET,
            accounts=[STOCK],
            tls=TlsClientSettings(ca_file=str(pki.ca_cert), min_version="TLSv1_2"),
            clock=FakeClock(),
        )
        await cli12.start()
        await wait_until(lambda: raw.handshakes_ok == 1)
        await asyncio.sleep(0.05)
        assert cli12.state is ClientState.CONNECTING
        await _closed_quietly(cli12)
        await wait_until(lambda: len(raw.received) == 1)
        assert raw.total_bytes == 0
    finally:
        await raw.stop()


async def test_nb_sdk_04_pin_mismatch_writes_no_application_bytes(pki: PkiMaterial) -> None:
    good_pin = pki.fingerprint(pki.server_a_cert)
    bad_pin = "00" * 32
    for scheme, alpn in (("tls", "qgw-nb/1"), ("wss", "http/1.1")):
        raw = await RawTlsServer(pki.server_a_cert, pki.server_a_key, alpn=(alpn,)).start()
        try:
            cli = GatewayClient(
                raw.url(scheme),
                "alpha1",
                SECRET,
                accounts=[STOCK],
                tls=TlsClientSettings(ca_file=str(pki.ca_cert), server_cert_sha256=[bad_pin]),
                clock=FakeClock(),
            )
            await cli.start()
            await wait_until(lambda: len(raw.received) >= 1)
            assert raw.handshakes_ok >= 1, scheme  # the TLS handshake itself completed ...
            assert raw.total_bytes == 0, (scheme, raw.received)  # ... but no application/upgrade byte followed
            await wait_until(lambda: cli.state is ClientState.BACKOFF)
            assert (cli.state_detail or "").startswith("connect_failed"), cli.state_detail
            assert cli.stats.handshake_attempts == 0
            await _closed_quietly(cli)

            if scheme == "wss":
                # Positive control: with the right pin the same capture sees the WebSocket upgrade request.
                ok = GatewayClient(
                    raw.url(scheme),
                    "alpha1",
                    SECRET,
                    accounts=[STOCK],
                    tls=TlsClientSettings(ca_file=str(pki.ca_cert), server_cert_sha256=[good_pin.upper()]),
                    clock=FakeClock(),
                )
                await ok.start()
                n = len(raw.received)
                await wait_until(lambda: raw.handshakes_ok >= 2)
                await asyncio.sleep(0.05)
                await _closed_quietly(ok)
                await wait_until(lambda: len(raw.received) > n)
                assert raw.received[-1].startswith(b"GET /qgw HTTP/1.1\r\n")
        finally:
            await raw.stop()

    # Positive control for tls: the correct pin authenticates against a real server transport.
    async with FakeNbServer("tls", pki=pki) as srv:
        srv.auto_ack = {"seq_epoch": EPOCH_A}
        cli = sdk_client(srv, tls=srv.client_tls(server_cert_sha256=[good_pin]), clock=FakeClock())
        await cli.start()
        await wait_until(lambda: cli.state is ClientState.REPLAYING)
        await _closed_quietly(cli)


# ============================================================================================ 05 / 06


async def test_nb_sdk_05_gateway_id_mismatch_sends_no_hello() -> None:
    async with FakeNbServer("tcp", gateway_id="qgw-test") as srv:
        cli = sdk_client(srv, expected_gateway_id="qgw-prod", clock=FakeClock())
        await cli.start()
        conn = await srv.accept()
        await conn.wait_closed()
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        assert cli.state_detail == "gateway_id_mismatch"
        assert srv.handshakes == 0 and conn.frames == []
        await _closed_quietly(cli)


async def test_nb_sdk_06_duplicate_key_challenge_aborts() -> None:
    def dup_nonce(conn: Any) -> bytes:
        p = json.dumps(conn.challenge_p)[:-1] + ', "server_nonce": "' + conn.challenge_p["server_nonce"] + '"}'
        return ('{"v":1,"t":"challenge","ts_us":1,"p":' + p + "}").encode()

    def dup_top(conn: Any) -> bytes:
        return ('{"v":1,"t":"challenge","t":"challenge","ts_us":1,"p":' + json.dumps(conn.challenge_p) + "}").encode()

    for hook in (dup_nonce, dup_top):
        async with FakeNbServer("tcp") as srv:
            srv.challenge_raw = hook
            # Sanity: the frame is otherwise valid JSON whose last value wins.
            assert msgspec.json.decode(hook(SimpleNamespace(challenge_p={"server_nonce": "x"})))
            cli = sdk_client(srv, clock=FakeClock())
            await cli.start()
            conn = await srv.accept()
            await conn.wait_closed()
            await wait_until(lambda: cli.state is ClientState.BACKOFF)
            assert (cli.state_detail or "").startswith("protocol"), cli.state_detail
            assert srv.handshakes == 0 and conn.frames == []
            await _closed_quietly(cli)

    # The same strict inbound rules apply to every frame of an authenticated session (JSON and MessagePack):
    # duplicate top-level / nested keys and nesting deeper than 32 are protocol errors -- no callback, no RPC
    # completion, no cursor progress.
    for codec in ("json", "msgpack"):
        clock = FakeClock()
        seen: list[int] = []
        async with FakeNbServer("tcp", codecs=(codec,)) as srv:
            cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
            assert conn.codec == codec
            for i, mutate in enumerate(_STRICT_VIOLATIONS):
                if i:
                    conn, _ = await handshake(srv, i, clock=clock)
                    conn.replay_done_all()
                    await tick_until(clock, lambda: cli.state is ClientState.LIVE, step=0.1)
                good = conn.encode(
                    "order_update", acc=STOCK, seq=1, pseq=0, own="alpha1", p=sample_payload("order_update", STOCK)
                )
                conn.send_raw(mutate(good, codec))
                await wait_until(lambda: len(cli.stats.session_ends) == i + 1)  # noqa: B023
                assert cli.stats.session_ends[-1] == "protocol:undecodable frame"
                assert seen == [] and cli.cursors == {STOCK: 0}
            # an rpc_resp with a duplicated key never completes the pending call
            i = len(_STRICT_VIOLATIONS)
            conn, _ = await handshake(srv, i, clock=clock)
            conn.replay_done_all()
            await tick_until(clock, lambda: cli.state is ClientState.LIVE, step=0.1)
            call = asyncio.create_task(cli.sys_ping())
            req = await conn.recv("rpc_req")
            resp = conn.encode("rpc_resp", id=req.env.id if req.env is not None else None, p={"server_us": 1})
            conn.send_raw(_dup_top(resp, codec))
            with pytest.raises(GatewayError) as ei:
                await call
            assert ei.value.code == E_SESSION_CLOSED and ei.value.data["outcome"] == "unknown"
            assert cli.stats.session_ends[-1] == "protocol:undecodable frame"
            await _closed_quietly(cli)


def _add_pair(m: bytes, key: str, value: Any, codec: str) -> bytes:
    """Append one more ``key: value`` entry to an encoded map (duplicates are allowed by the raw encoding)."""
    if codec == "json":
        assert m.endswith(b"}")
        return m[:-1] + b"," + json.dumps(key).encode() + b":" + json.dumps(value).encode() + b"}"
    extra = msgspec.msgpack.encode(key) + msgspec.msgpack.encode(value)
    if 0x80 <= m[0] <= 0x8E:
        return bytes([m[0] + 1]) + m[1:] + extra
    assert m[0] == 0xDE
    return b"\xde" + (int.from_bytes(m[1:3], "big") + 1).to_bytes(2, "big") + m[3:] + extra


def _dup_top(frame: bytes, codec: str) -> bytes:
    return _add_pair(frame, "v", 1, codec)


def _deep(frame: bytes, codec: str) -> bytes:
    nested: Any = []
    for _ in range(32):
        nested = [nested]
    return _add_pair(frame, "zz", nested, codec)  # map + 33 nested arrays: depth 34


def _dup_nested(frame: bytes, codec: str) -> bytes:
    dec = msgspec.json.decode if codec == "json" else msgspec.msgpack.decode
    enc = (lambda o: msgspec.json.encode(o)) if codec == "json" else (lambda o: msgspec.msgpack.encode(o))
    env = dec(frame)
    p = env.pop("p")
    raw_p = _add_pair(enc(p), "order_uid", p["order_uid"], codec)  # same value: only the duplicate is wrong
    head = enc(env)
    return _add_pair(head, "p", "PLACEHOLDER", codec).replace(enc("PLACEHOLDER"), raw_p)


_STRICT_VIOLATIONS = (_dup_top, _dup_nested, _deep)


# ============================================================================================ 07 / 08 / 09


async def test_nb_sdk_07_required_binding_rejects_cb_none(pki: PkiMaterial) -> None:
    for scheme in ("wss", "tls"):
        async with FakeNbServer(scheme, pki=pki, cb_type="none") as srv:
            cli = sdk_client(srv, clock=FakeClock())
            await cli.start()
            conn = await srv.accept()
            await conn.wait_closed()
            await wait_until(lambda: cli.state is ClientState.BACKOFF)
            assert cli.state_detail == "channel_binding_unavailable"
            assert srv.handshakes == 0 and conn.frames == []
            assert cli.stats.backoff_delays and 30.0 <= cli.stats.backoff_delays[-1] <= 32.0
            await _closed_quietly(cli)


async def test_nb_sdk_08_allow_none_proceeds(pki: PkiMaterial) -> None:
    async with FakeNbServer("wss", pki=pki, cb_type="none") as srv:
        cli = sdk_client(srv, channel_binding="allow_none", clock=FakeClock())
        await cli.start()
        conn = await srv.accept()
        await conn.expect_hello()
        assert conn.proof_ok is True  # proof computed over cb_type=none with empty cb_data
        conn.ack(seq_epoch=EPOCH_A)
        conn.replay_done_all()
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert cli.state is ClientState.LIVE
        await _closed_quietly(cli)


async def test_nb_sdk_09_bad_server_proof_or_tampered_ack_closes(tmp_path: Path) -> None:
    stored = {
        "v": 1,
        "strategy_id": "alpha1",
        "gateway_id": "qgw-fake",
        "observe_all": False,
        "latest_epoch": EPOCH_A,
        "accounts": {STOCK: {"epoch": EPOCH_A, "seq": 5}},
    }
    cases: list[dict[str, Any]] = [
        {"proof": "A" * 43},
        {"tamper": {"seq_epoch": EPOCH_B}},
        {"tamper": {"hb_interval_ms": 5}},
        {"gateway_id": "qgw-other"},
    ]
    for i, ack_kw in enumerate(cases):
        store = tmp_path / f"seq{i}.json"
        raw = json.dumps(stored).encode()
        store.write_bytes(raw)
        events: list[NbEvent] = []
        states = _States()
        async with FakeNbServer("tcp") as srv:
            cli = sdk_client(
                srv,
                clock=FakeClock(),
                seq_store_path=str(store),
                handlers=ClientHandlers(on_event=events.append, on_connection_state=states),
            )
            await cli.start()
            conn = await srv.accept()
            hello = await conn.expect_hello()
            assert hello["seq_epoch"] == EPOCH_A and hello["last_seq_map"] == {STOCK: 5}
            conn.ack(seq_epoch=EPOCH_B if "tamper" not in ack_kw else EPOCH_A, **ack_kw)
            conn.event(STOCK, 6, pseq=5)  # must never be processed
            conn.replay_done(STOCK, 6, owner_head=6)
            await conn.wait_closed()
            await wait_until(lambda: cli.state is ClientState.BACKOFF)
            assert cli.state_detail == "server_auth_failed", (i, cli.state_detail)
            assert states.details(ClientState.BACKOFF) == ["server_auth_failed"]
            assert ClientState.REPLAYING not in [s for s, _ in states.seen]
            assert events == [] and cli.stats.sessions == 0
            assert 30.0 <= cli.stats.backoff_delays[-1] <= 32.0
            await _closed_quietly(cli)
        assert store.read_bytes() == raw, i  # the (tampered) epoch was never persisted


# ============================================================================================ 62

_SENT = "Zq9-hdr-sentinel"
_BAD_WS_HEADERS: list[Any] = [
    [("Sec-WebSocket-Protocol", _SENT)],
    [("sec-websocket-key", _SENT)],
    [("SEC-WEBSOCKET-VERSION", _SENT)],
    [("ORIGIN", _SENT)],
    [("origin", _SENT)],
    [("Host", _SENT)],
    [("hOsT", _SENT)],
    [("X-QGW-Proxy-Secret", _SENT)],
    [("x-qgw-proxy-secret", _SENT)],
    [("X-Token", _SENT + "\r")],
    [("X-Token", _SENT + "\n")],
    [("X-Token", _SENT + "\0")],
    [("X-Token", _SENT + "\x01")],
    [("X-Token", _SENT + "\x7f")],
    [("X-Token", _SENT + "\u2014")],  # em dash
    [("X-Token", _SENT + "\uff0d")],  # full-width hyphen-minus
    [("X-Token", _SENT + "\u00e9")],  # é
    [("X-Token", _SENT + "\u200b")],  # zero-width space
    _SENT,  # bare str container
    _SENT.encode(),  # bare bytes container
    [("X-Token", _SENT, "extra")],
    [("X-Token",)],
    [["X-Token", _SENT]],
    [(b"X-Token", _SENT)],
    [("X-Token", _SENT.encode())],
    [("X-Token", 42)],
]


async def test_nb_sdk_62_ws_headers_public_parameter(pki: PkiMaterial, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="qmt_gateway")
    good = [("CF-Access-Client-Id", "id.access"), ("Authorization", "Bearer\tabc 123")]
    # Non-WebSocket URLs refuse non-empty ws_headers at construction (permanent: nothing is ever started).
    urls = ["tls://127.0.0.1:7443", "tcp://127.0.0.1:7400"]
    if sys.platform != "win32":
        urls.append("unix:///tmp/qgw-sdk62.sock")
    for url in urls:
        with pytest.raises(ConfigError, match="ws_headers"):
            GatewayClient(url, "alpha1", SECRET, accounts=[STOCK], ws_headers=good)
        GatewayClient(url, "alpha1", SECRET, accounts=[STOCK], ws_headers=[], tls=_tls_for(url, pki))  # empty: fine

    # Every invalid header set fails at construction (public API and direct transport alike), naming at most the
    # header name: the value never appears in str()/repr() of the error, and no connection is attempted.
    async with FakeNbServer("ws") as srv:
        ep = Endpoint.parse(srv.url)
        for bad in _BAD_WS_HEADERS:
            with pytest.raises(ConfigError) as ei:
                GatewayClient(srv.url, "alpha1", SECRET, accounts=[STOCK], ws_headers=bad)
            assert _SENT not in str(ei.value) and _SENT not in repr(ei.value), bad
            with pytest.raises(ConfigError) as ej:
                WsClientTransport(ep, TransportOptions(ws=WsSettings(extra_headers=bad)), _NullHandler())
            assert _SENT not in str(ej.value) and _SENT not in repr(ej.value), bad
        await asyncio.sleep(0.05)
        assert srv.connections == 0

    good_pin = pki.fingerprint(pki.server_a_cert)
    wire = b"\r\nCF-Access-Client-Id: id.access\r\nAuthorization: Bearer\tabc 123\r\n\r\n"
    # wss with a matching pin: every upgrade request (also after a reconnect) carries the headers byte for byte.
    raw = await RawTlsServer(pki.server_a_cert, pki.server_a_key, alpn=("http/1.1",)).start()
    try:
        clock = FakeClock()
        cli = GatewayClient(
            raw.url("wss"),
            "alpha1",
            SECRET,
            accounts=[STOCK],
            tls=TlsClientSettings(ca_file=str(pki.ca_cert), server_cert_sha256=[good_pin]),
            ws_headers=good,
            connect_timeout_s=0.2,  # the raw server never answers the upgrade: the client retries
            clock=clock,
        )
        assert "id.access" not in repr(cli) and "abc 123" not in repr(cli)
        await cli.start()
        await tick_until(clock, lambda: len([r for r in raw.received if r]) >= 2, step=0.5, timeout=15)
        reqs = [r for r in raw.received if r]
        assert all(r.startswith(b"GET /qgw HTTP/1.1\r\n") and r.endswith(wire) for r in reqs[:2]), reqs
        await _closed_quietly(cli)
    finally:
        await raw.stop()

    # wss with a wrong pin: the TLS handshake completes but not a single byte (headers included) is written.
    raw = await RawTlsServer(pki.server_a_cert, pki.server_a_key, alpn=("http/1.1",)).start()
    try:
        cli = GatewayClient(
            raw.url("wss"),
            "alpha1",
            SECRET,
            accounts=[STOCK],
            tls=TlsClientSettings(ca_file=str(pki.ca_cert), server_cert_sha256=["00" * 32]),
            ws_headers=good,
            clock=FakeClock(),
        )
        await cli.start()
        await wait_until(lambda: len(raw.received) >= 1)
        assert raw.handshakes_ok >= 1 and raw.total_bytes == 0
        await _closed_quietly(cli)
    finally:
        await raw.stop()
    assert "id.access" not in caplog.text and "abc 123" not in caplog.text


class _NullHandler:
    def on_frame(self, frame: bytes) -> None:
        return None

    def on_disconnect(self, reason: str) -> None:
        return None


def _tls_for(url: str, pki: PkiMaterial) -> TlsClientSettings | None:
    return TlsClientSettings(ca_file=str(pki.ca_cert)) if url.startswith("tls") else None


# --- Merged from tests/component/test_nb_sdk_tasks.py ---

MiB = 1 << 20


def _events(conn: FakeConn, first: int, last: int, *, blob: int = 0) -> None:
    for seq in range(first, last + 1):
        conn.event(STOCK, seq, pseq=seq - 1, blob=blob)


def _subscribe_ok(c: FakeConn, f: Frame) -> Any:
    if f.env is not None and f.env.m == "subscribe_quotes":
        syms = list(f.p["symbols"])
        return {"subscribed": syms, "newly_subscribed": syms, "failed": {}}
    return NO_REPLY


# ============================================================================================ 10 / 11 / 12


async def _ping_rtt(conn: FakeConn, rid: int) -> float:
    t0 = time.perf_counter()
    conn.ping(rid)
    resp = await conn.recv("rpc_resp", pred=lambda f: f.id == rid, timeout=2)
    assert resp.e is None and isinstance(resp.p["server_us"], int)
    return time.perf_counter() - t0


async def test_nb_sdk_10_ping_answered_within_500ms_while_async_handler_blocked() -> None:
    clock = FakeClock()
    gate = Gate()

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event))
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: gate.entered == 1)
        for rid in (101, 102, 103):
            if rid == 103:  # events queued behind the blocked handler (queue not full)
                _events(conn, 2, 4)
                await wait_until(lambda: cli.queue_depth()[0] == 3)
            assert await _ping_rtt(conn, rid) < 0.5
        assert gate.entered == 1 and cli.queue_depth()[2] is False  # still blocked, reading never paused
        assert cli.stats.pings_answered == 3
        gate.open()
        await wait_until(lambda: cli.cursors.get(STOCK) == 4)
        assert cli.state is ClientState.LIVE and srv.connections == 1
        await cli.close()


async def test_nb_sdk_11_idle_30s_session_not_hb_timeout(tmp_path: Path) -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock)  # hello_ack: hb_interval_ms=1000, hb_timeout_ms=10000
        for i in range(300):  # 30 s idle: only the server heartbeat (every 1 s) arrives
            if i % 10 == 0:
                conn.hb({STOCK: 0})
            await advance(clock, 0.1, pause=0.003)
        assert cli.state is ClientState.LIVE and srv.connections == 1 and cli.stats.session_ends == []
        assert len(conn.received("hb")) >= 29  # the client heartbeat kept going
        # Control: without any inbound frame the same session is ended after hb_timeout_ms.
        await tick_until(clock, lambda: bool(cli.stats.session_ends), step=0.1)
        assert cli.stats.session_ends == ["hb_timeout"]
        await cli.close()

    # The real hub: neither side ends an idle 30 s session (server hb + client hb, 1 s / 10 s defaults).
    async with NbHarness(tmp_path) as h:
        hc = hub_client(h)
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        sess = h.session_of("alpha1")
        for _ in range(150):
            h.advance(200)
            await asyncio.sleep(0.008)
        assert hc.state is ClientState.LIVE and h.session_of("alpha1") is sess and hc.stats.sessions == 1
        assert hc.stats.hb_sent >= 29 and hc.stats.session_ends == []
        await hc.close()


async def test_nb_sdk_12_read_pause_15s_no_self_disconnect_keeps_sending_hb() -> None:
    clock = FakeClock()
    gate = Gate()
    seen: list[int] = []

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, event_queue_max=4, handlers=ClientHandlers(on_event=on_event))
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: gate.entered == 1)
        _events(conn, 2, 5)  # 4 queued = soft limit; nothing left in flight
        await wait_until(lambda: cli.queue_depth()[::2] == (4, True))
        hb0 = len(conn.received("hb"))
        await advance(clock, 15.0, pause=0.004)  # hb_timeout_ms is 10 s: the liveness timer is suspended
        assert cli.queue_depth()[2] is True and cli.state is ClientState.LIVE
        assert srv.connections == 1 and not conn.closed.is_set() and cli.stats.session_ends == []
        assert len(conn.received("hb")) - hb0 >= 14  # hb kept flowing while reading was paused
        gate.open()
        await wait_until(lambda: seen == [1, 2, 3, 4, 5] and not cli.queue_depth()[2])
        # The liveness timer restarted at resume: 5 s later (still no inbound frame) the session is up.
        await advance(clock, 5.0, pause=0.004)
        assert cli.state is ClientState.LIVE and srv.connections == 1
        await cli.close()


# ============================================================================================ 13 / 14


async def _pause_case(clock: FakeClock, total: int, blob: int, *, hbs: int = 0, **kw: Any) -> tuple[int, int]:
    """Blocked handler on event 1, then one burst (``hbs`` small ``hb`` frames and events ``2..total``): returns
    ``(items, bytes)`` of the queue while reading is paused; afterwards every event is delivered exactly once."""
    gate = Gate()
    seen: list[int] = []

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event), **kw)
        conn.event(STOCK, 1, pseq=0, blob=blob)
        await wait_until(lambda: gate.entered == 1)
        for _ in range(hbs):
            conn.hb({STOCK: 1})
        _events(conn, 2, total, blob=blob)  # one burst, far beyond the soft limit
        await wait_until(lambda: cli.queue_depth()[2])
        await asyncio.sleep(0.1)
        items, nbytes, paused = cli.queue_depth()
        assert paused and srv.connections == 1 and cli.stats.session_ends == [] and cli.stats.pauses >= 1
        gate.open()
        await wait_until(lambda: len(seen) == total)
        assert seen == list(range(1, total + 1))
        assert cli.state is ClientState.LIVE and srv.connections == 1 and cli.cursors[STOCK] == total
        await cli.close()
    return items, nbytes


async def test_nb_sdk_13_full_event_queue_pauses_reading_without_loss() -> None:
    clock = FakeClock()
    items, _ = await _pause_case(clock, 600, 0, event_queue_max=16)  # count bound
    assert items == 16
    _, nbytes = await _pause_case(clock, 120, 16 << 10, event_queue_max_bytes=128 << 10)  # byte bound
    assert 128 << 10 <= nbytes < (128 << 10) + (20 << 10)
    # Many tiny frames in one transport read (more than one 256-frame router turn): frames already handed over by
    # the transport wait as well once the soft limit is hit -- no client_overflow without an in-flight RPC.
    items, _ = await _pause_case(clock, 10, 0, hbs=2000, event_queue_max=300)
    assert items == 300


async def test_nb_sdk_14_blocked_quote_handler_no_order_update_delay_latest_only() -> None:
    clock = FakeClock()
    gate = Gate()
    quotes: list[tuple[str, int]] = []
    seen: list[int] = []

    async def on_quote(q: Any) -> None:
        quotes.append((q.symbol, q.last_e4))
        if len(quotes) == 1:
            await gate.wait()

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = _subscribe_ok
        cli, conn = await live(
            srv, clock, handlers=ClientHandlers(on_quote=on_quote, on_event=lambda e: seen.append(e.seq))
        )
        await cli.subscribe_quotes(["600000.SH", "000001.SZ"])
        conn.quote("600000.SH", 1)
        await wait_until(lambda: gate.entered == 1)
        for px in range(2, 51):
            conn.quote("600000.SH", px)
        conn.quote("000001.SZ", 7)
        conn.quote("000001.SZ", 8)
        conn.event(STOCK, 1, pseq=0)
        await wait_until(lambda: seen == [1])
        assert quotes == [("600000.SH", 1)]  # order_update delivered while the quote handler is still blocked
        gate.open()
        await wait_until(lambda: len(quotes) == 3)
        await asyncio.sleep(0.05)
        assert quotes == [("600000.SH", 1), ("600000.SH", 50), ("000001.SZ", 8)]  # only the latest per symbol
        await cli.close()


# ============================================================================================ 47 / 48


async def test_nb_sdk_47_rpc_from_handler_returns_with_queue_at_soft_limit() -> None:
    clock = FakeClock()
    gate = Gate()
    marks: dict[str, float] = {}
    results: list[Any] = []
    seen: list[int] = []
    holder: dict[str, Any] = {}

    def rpc(c: FakeConn, f: Frame) -> Any:
        if f.env is not None and f.env.m == "get_positions":
            marks["resp"] = time.perf_counter()
            return {"positions": []}
        return NO_REPLY

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()
            marks["paused_before_call"] = float(holder["cli"].queue_depth()[2])
            results.append(await holder["cli"].get_positions(account_id=STOCK))
            marks["ret"] = time.perf_counter()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = rpc
        cli, conn = await live(srv, clock, event_queue_max=4, handlers=ClientHandlers(on_event=on_event))
        holder["cli"] = cli
        _events(conn, 1, 7)
        await wait_until(lambda: cli.queue_depth()[2])  # soft limit reached, reading paused
        gate.open()
        await wait_until(lambda: "ret" in marks, timeout=3)
        assert marks["paused_before_call"] == 1.0
        assert marks["ret"] - marks["resp"] < 1.0 and results[0].positions == []
        await wait_until(lambda: seen == [1, 2, 3, 4, 5, 6, 7])
        assert srv.connections == 1 and cli.state is ClientState.LIVE
        await cli.close()


async def _flood(conn: FakeConn, first: int, last: int, blob: int, *, every: int = 32) -> None:
    for seq in range(first, last + 1):
        conn.event(STOCK, seq, pseq=seq - 1, blob=blob)
        if seq % every == 0:
            await asyncio.sleep(0.002)  # keep the fake server's HI queue below its 64 MiB limit


async def test_nb_sdk_48_byte_bound_pause_and_overflow_reconnect_without_loss() -> None:
    clock = FakeClock()
    blob = (64 << 10) - 640  # ~64 KiB event frames

    # (a) 1,000 x 64 KiB with a blocked handler: reading pauses at 32 MiB, the queue never nears the hard limit.
    gate = Gate()
    seen: list[int] = []

    async def on_event(ev: NbEvent) -> None:
        if ev.seq == 1:
            await gate.wait()
        seen.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event))
        peak = [0]
        stop = asyncio.Event()

        async def sample() -> None:
            while not stop.is_set():
                peak[0] = max(peak[0], cli.queue_depth()[1])
                await asyncio.sleep(0.001)

        sampler = asyncio.create_task(sample())
        await _flood(conn, 1, 1000, blob)
        await wait_until(lambda: cli.queue_depth()[2] and cli.queue_depth()[1] >= 32 * MiB, timeout=10)
        await asyncio.sleep(0.2)
        items, nbytes, paused = cli.queue_depth()
        stop.set()
        await sampler
        frame_len = len(conn.encode("order_update", acc=STOCK, seq=1000, pseq=999, own="alpha1", p=_payload(blob)))
        assert paused and 32 * MiB <= nbytes < 32 * MiB + frame_len and items < 1000
        assert peak[0] < 32 * MiB + frame_len < 64 * MiB
        assert srv.connections == 1 and cli.stats.session_ends == []
        gate.open()
        await wait_until(lambda: len(seen) == 1000, timeout=20)
        assert seen == list(range(1, 1001)) and cli.state is ClientState.LIVE and srv.connections == 1
        await cli.close()

    # (b) An in-flight RPC keeps reading on (no pause) up to the hard limit: client_overflow, the next hello carries
    # the unadvanced cursor and the replay delivers everything exactly once.
    gate2 = Gate()
    done: list[int] = []

    async def on_event2(ev: NbEvent) -> None:
        if ev.seq == 5 and gate2.entered == 0:
            await gate2.wait()
        done.append(ev.seq)

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = lambda c, f: NO_REPLY
        cli, conn = await live(srv, clock, event_queue_max_bytes=8 * MiB, handlers=ClientHandlers(on_event=on_event2))
        rpc = asyncio.create_task(cli.get_positions(account_id=STOCK))
        await conn.recv("rpc_req")
        await _flood(conn, 1, 1000, blob)
        await wait_until(lambda: cli.state is ClientState.BACKOFF, timeout=10)
        assert cli.state_detail == "client_overflow" and cli.stats.pauses == 0
        with pytest.raises(GatewayError) as ei:
            await rpc
        assert ei.value.code == E_SESSION_CLOSED and ei.value.data["outcome"] == "unknown"
        assert done == [1, 2, 3, 4]
        gate2.open()
        conn2, hello = await handshake(srv, 1, clock=clock)
        assert hello["last_seq_map"] == {STOCK: 4}
        await _flood(conn2, 5, 1000, blob)
        conn2.replay_done(STOCK, 1000, owner_head=1000)
        await asyncio.wait_for(cli.wait_ready(), 20)
        assert done == list(range(1, 1001)) and cli.cursors[STOCK] == 1000
        await cli.close()


def _payload(blob: int) -> OrderSnapshot:
    return sample_order(STOCK, uid=1000, blob=blob)


# ============================================================================================ 49 / 50


async def test_nb_sdk_49_gap_in_consumer_reconnects_without_self_join() -> None:
    clock = FakeClock()
    seen: list[int] = []
    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
        gen1 = cli._gen
        assert gen1 is not None
        tasks1 = list(gen1.tasks)
        consumer1 = next(t for t in tasks1 if t.get_name().endswith("-events"))
        conn.event(STOCK, 1, pseq=0)
        conn.event(STOCK, 3, pseq=2)  # chain break detected by the event consumer
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        assert cli.state_detail == f"gap:{STOCK}:3" and seen == [1]
        conn2, hello = await handshake(srv, 1, clock=clock)
        # The supervisor joined every task of generation 1 before starting generation 2.
        assert all(t.done() for t in tasks1) and consumer1.done() and not consumer1.cancelled()
        assert cli._gen is not gen1 and hello["last_seq_map"] == {STOCK: 1}
        conn2.event(STOCK, 2, pseq=1)
        conn2.event(STOCK, 3, pseq=2)
        conn2.replay_done(STOCK, 3, owner_head=3)
        await asyncio.wait_for(cli.wait_ready(), 5)

        # The same through an hb verdict (also produced inside the consumer).
        gen2 = cli._gen
        assert gen2 is not None
        tasks2 = list(gen2.tasks)
        conn2.hb({STOCK: 9})
        await wait_until(lambda: cli.state is ClientState.BACKOFF)
        assert cli.state_detail == f"gap:hb:{STOCK}"
        conn3, hello3 = await handshake(srv, 2, clock=clock)
        assert all(t.done() for t in tasks2) and hello3["last_seq_map"] == {STOCK: 3}
        conn3.replay_done(STOCK, 3, owner_head=3)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert seen == [1, 2, 3] and cli._supervisor is not None and not cli._supervisor.done()
        await asyncio.wait_for(cli.close(), 5)


async def test_nb_sdk_50_handler_rpc_during_replaying_and_usage_errors(tmp_path: Path) -> None:
    clock = FakeClock()
    store = tmp_path / "seq.json"
    write_store(store, store_doc({STOCK: (EPOCH_A, 5)}, latest=EPOCH_B))  # stale account epoch -> -2
    states: list[ClientState] = []
    results: list[Any] = []
    usage: list[tuple[str, type[BaseException], float]] = []
    holder: dict[str, Any] = {}

    async def on_resync(acc: str, nxt: int, why: str) -> None:
        cli = holder["cli"]
        states.append(cli.state)
        results.append(await cli.query_orders(account_id=STOCK))

    async def on_event(ev: NbEvent) -> None:
        cli = holder["cli"]
        for name in ("wait_ready", "close", "wait_closed"):
            t0 = time.perf_counter()
            try:
                await getattr(cli, name)()
            except BaseException as exc:  # noqa: BLE001 - recorded and asserted below
                usage.append((name, type(exc), time.perf_counter() - t0))

    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = lambda c, f: {"orders": []} if f.env is not None and f.env.m == "query_orders" else NO_REPLY
        cli = sdk_client(
            srv, clock=clock, seq_store_path=str(store), handlers=ClientHandlers(on_event=on_event, on_resync=on_resync)
        )
        holder["cli"] = cli
        await cli.start()
        conn, hello = await handshake(srv, 0, seq_epoch=EPOCH_B)
        assert hello["last_seq_map"] == {STOCK: -2}
        conn.resync(STOCK, 10)
        await wait_until(lambda: len(results) == 1)
        assert states == [ClientState.REPLAYING] and results[0].orders == []
        assert cli.state is ClientState.REPLAYING and [f.env.m for f in conn.received("rpc_req") if f.env] == [
            "query_orders"
        ]
        conn.event(STOCK, 10, pseq=9)
        await wait_until(lambda: len(usage) == 3)
        assert [(n, e) for n, e, _ in usage] == [
            ("wait_ready", SdkUsageError),
            ("close", SdkUsageError),
            ("wait_closed", SdkUsageError),
        ]
        assert all(dt < 0.1 for _, _, dt in usage)
        conn.replay_done(STOCK, 10, owner_head=10)
        await asyncio.wait_for(cli.wait_ready(), 5)
        assert cli.cursors == {STOCK: 10}
        await cli.close()


# ============================================================================================ 61


async def test_nb_sdk_61_large_frame_then_rpc_resp_and_small_frames_read_quantum() -> None:
    clock = FakeClock()
    seen: list[NbEvent] = []
    async with FakeNbServer("tcp") as srv:
        srv.rpc_handler = lambda c, f: NO_REPLY
        cli, conn = await live(
            srv,
            clock,
            max_frame_bytes=8 * MiB,
            ack={"max_frame_bytes": 8 * MiB},
            handlers=ClientHandlers(on_event=seen.append),
        )
        turns: list[list[tuple[str, int]]] = [[]]
        orig_route, orig_turn = cli._route, cli._next_turn

        def route(gen: Any, frame: bytes) -> None:
            t = "rpc_resp" if b"rpc_resp" in frame[:64] else ("big" if len(frame) > MiB else "small")
            turns[-1].append((t, len(frame)))
            orig_route(gen, frame)

        def next_turn(gen: Any) -> None:
            turns.append([])
            orig_turn(gen)

        cli._route = route  # type: ignore[method-assign]
        cli._next_turn = next_turn  # type: ignore[method-assign]
        rpc = asyncio.create_task(cli.get_positions(account_id=STOCK))
        req = await conn.recv("rpc_req")
        big = conn.event(STOCK, 1, pseq=0, blob=4 * MiB)
        assert 4 * MiB < len(big) < 8 * MiB
        conn.rpc_resp(req.id, {"positions": []})
        _events(conn, 2, 301)  # 300 small frames
        res = await asyncio.wait_for(rpc, 5)
        assert res.positions == []
        await wait_until(lambda: len(seen) == 301)
        payload = seen[0].payload
        assert isinstance(payload, OrderSnapshot) and payload.tags is not None
        assert len(payload.tags["blob"]) == 4 * MiB  # the large frame was delivered complete
        assert [e.seq for e in seen] == list(range(1, 302))
        groups = [g for g in turns if g]
        where = {t: i for i, g in enumerate(groups) for t, _ in g if t in ("big", "rpc_resp")}
        assert where["rpc_resp"] > where["big"]  # the response completes its waiter in a later turn
        for g in groups:
            assert len(g) <= 256 and sum(n for _, n in g[:-1]) < MiB  # >= 1 frame, then yield at 256 / 1 MiB
        assert sum(len(g) for g in groups) >= 302
        assert cli._book.stall.entries == {} and cli.stats.session_ends == [] and srv.connections == 1
        assert cli.state is ClientState.LIVE
        await cli.close()


# --- Merged from tests/component/test_nb_sdk_backoff.py ---

async def _first_hello(srv: FakeNbServer, clock: FakeClock, **kw: Any) -> tuple[GatewayClient, dict[str, Any]]:
    cli = sdk_client(srv, clock=clock, **kw)
    await cli.start()
    conn = await conn_at(srv, 0)
    return cli, await conn.expect_hello()


# ============================================================================================ 31 / 32


async def test_nb_sdk_31_default_live_sends_minus1(tmp_path: Path) -> None:
    async with FakeNbServer("tcp") as srv:
        cli, hello = await _first_hello(srv, FakeClock(), accounts=(STOCK, CREDIT))
        assert hello["last_seq_map"] == {STOCK: -1, CREDIT: -1} and "seq_epoch" not in hello
        await cli.close()

    async with NbHarness(tmp_path) as h:  # live only: history before the start is not replayed
        emit(h, STOCK, 3)
        seen: list[int] = []
        hc = hub_client(h, handlers=ClientHandlers(on_event=lambda e: seen.append(e.seq)))
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        assert hc.cursors == {STOCK: 3}
        emit(h, STOCK, 2)
        await wait_until(lambda: seen == [4, 5])
        await hc.close()


async def test_nb_sdk_32_earliest_omits_epoch_sends_zero_full_replay(tmp_path: Path) -> None:
    async with FakeNbServer("tcp") as srv:
        cli, hello = await _first_hello(srv, FakeClock(), accounts=(STOCK, CREDIT), initial_replay="earliest")
        assert hello["last_seq_map"] == {STOCK: 0, CREDIT: 0} and "seq_epoch" not in hello
        await cli.close()

    async with NbHarness(tmp_path) as h:
        emit(h, STOCK, 4)
        emit(h, CREDIT, 2)
        seen: list[tuple[str, int]] = []
        hc = hub_client(
            h,
            accounts=[STOCK, CREDIT],
            initial_replay="earliest",
            handlers=ClientHandlers(on_event=lambda e: seen.append((e.acc, e.seq))),
        )
        await hc.start()
        await asyncio.wait_for(hc.wait_ready(), 5)
        await wait_until(lambda: len(seen) == 6)
        assert sorted(seen) == [(CREDIT, 1), (CREDIT, 2), (STOCK, 1), (STOCK, 2), (STOCK, 3), (STOCK, 4)]
        assert hc.cursors == {STOCK: 4, CREDIT: 2}
        await hc.close()


# ============================================================================================ 33 / 34 / 35


async def test_nb_sdk_33_wrong_secret_at_most_two_attempts_per_60s_no_ban(tmp_path: Path) -> None:
    async with NbHarness(tmp_path) as h:
        attempts: list[float] = []

        def on_state(state: ClientState, detail: str | None) -> None:
            if state is ClientState.AUTHENTICATING:
                attempts.append(h.clock.mono())

        cli = GatewayClient(
            h.url(),
            "alpha1",
            secret_for("not-alpha1"),  # well-formed, wrong
            accounts=[STOCK],
            clock=h.clock,
            rng=random.Random(33),
            handlers=ClientHandlers(on_connection_state=on_state),
        )
        await cli.start()
        for _ in range(240):  # 240 s of FakeClock time with a hub tick every second
            h.advance(1000)
            await asyncio.sleep(0.008)
        assert len(attempts) >= 7
        for t0 in attempts:
            assert len([t for t in attempts if t0 <= t < t0 + 60.0]) <= 2
        ends = cli.stats.session_ends
        assert len(ends) >= len(attempts) - 1 and all(d == "auth_fail:E_AUTH_FAILED" for d in ends)
        assert all(30.0 <= d <= 32.0 for d in cli.stats.backoff_delays)
        for lim in h.hub.pools.values():  # every attempt reached the hub and was answered: never banned
            assert not lim._banned_until and lim.rejected_counts.get("banned", 0) == 0
        assert cli.state in (ClientState.BACKOFF, ClientState.CONNECTING, ClientState.AUTHENTICATING)
        await cli.close()


async def test_nb_sdk_34_quarantine_waits_retry_after_ms() -> None:
    for ms in (7000, 1000, 45000):
        clock = FakeClock()
        async with FakeNbServer("tcp", clock=clock) as srv:
            srv.auto_auth_fail = ("E_SESSION_QUARANTINED", ms)
            cli = sdk_client(srv, clock=clock, rng=random.Random(ms))
            await cli.start()
            await wait_until(lambda: len(cli.stats.backoff_delays) == 1)
            delay = cli.stats.backoff_delays[0]
            assert ms / 1000 <= delay <= ms / 1000 + 0.5
            assert cli.stats.session_ends == ["auth_fail:E_SESSION_QUARANTINED"]
            clock.advance(delay - 0.05)
            await asyncio.sleep(0.05)
            assert srv.connections == 1  # nothing before retry_after_ms
            clock.advance(0.1)
            await wait_until(lambda: srv.handshakes == 2)
            assert ms / 1000 <= srv.hello_times[1] - srv.hello_times[0] <= ms / 1000 + 0.6
            await cli.close()


async def _replaced_by_bye(reason: str) -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        cli, conn = await live(srv, clock)
        if reason == "replaced":
            conn.bye(E_SESSION_REPLACED, "replaced")
        else:
            conn.bye(E_SESSION_CLOSED, "superseded")
        await wait_until(lambda: cli.state is ClientState.REPLACED)
        assert cli.state_detail == reason
        with pytest.raises(GatewayError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.code == (E_SESSION_REPLACED if reason == "replaced" else E_SESSION_CLOSED)
        await advance(clock, 120.0, step=1.0)
        assert srv.connections == 1 and cli.state is ClientState.REPLACED  # never reconnects
        with pytest.raises(GatewayError) as ge:
            await cli.get_positions(account_id=STOCK)
        assert ge.value.data["outcome"] == "not_sent"
        await cli.close()


class _HoldUntilClose:
    """Client handler wrapper: every frame after the challenge is held and handed over together with the
    disconnect, as when ``hello_ack + bye + EOF`` arrive in one read before the SDK task resumes."""

    def __init__(self, inner: Any) -> None:
        self.inner = inner
        self.seen = 0
        self.held: list[bytes] = []

    def on_frame(self, frame: bytes) -> None:
        self.seen += 1
        if self.seen == 1:
            self.inner.on_frame(frame)
        else:
            self.held.append(frame)

    def on_disconnect(self, reason: str) -> None:
        for f in self.held:
            self.inner.on_frame(f)
        self.held.clear()
        self.inner.on_disconnect(reason)


async def _terminal_bye_coalesced_with_hello_ack() -> None:
    """``hello_ack`` + ``bye{replaced|event_too_large}`` + EOF delivered before the client processed the ack: the
    verified session's trailing bye still decides the terminal state (no reconnect loop)."""
    for code, reason, state in (
        (E_SESSION_REPLACED, "replaced", ClientState.REPLACED),
        (E_PAYLOAD_TOO_LARGE, "event_too_large", ClientState.FAILED),
    ):
        clock = FakeClock()

        def factory(url: str, opts: TransportOptions, handler: ClientHandler) -> ClientTransport:
            return registry.create_client(url, opts, _HoldUntilClose(handler), allowed_schemes=NB_SCHEMES)

        async with FakeNbServer("tcp") as srv:
            data = {"acc": STOCK, "seq": 1} if reason == "event_too_large" else None
            srv.on_hello = lambda c: (c.ack(seq_epoch=EPOCH_A), c.bye(code, reason, data))  # noqa: B023
            cli = sdk_client(srv, clock=clock, hooks=ClientHooks(transport_factory=factory))
            await cli.start()
            await wait_until(lambda: cli.state is state)  # noqa: B023
            assert cli.state_detail == reason and cli.stats.session_ends == [f"bye:{reason}"]
            await advance(clock, 60.0, step=1.0)
            assert srv.connections == 1 and cli.state is state  # never reconnects
            await cli.close()


async def _terminal_bye_while_reading_paused(scheme: str) -> None:
    """The SDK paused reading (slow handler, queue at its soft limit) when the server sent events, then
    ``bye{replaced}`` and closed: the bye already decoded by the transport is still delivered before the
    disconnect and the client stops as REPLACED."""
    clock = FakeClock()
    gate = Gate()

    async def on_event(ev: Any) -> None:
        await gate.wait()

    async with FakeNbServer(scheme) as srv:
        cli, conn = await live(srv, clock, handlers=ClientHandlers(on_event=on_event), event_queue_max=2)
        frames = [
            conn.encode(
                "order_update",
                acc=STOCK,
                seq=n,
                pseq=n - 1,
                own="alpha1",
                p=sample_payload("order_update", STOCK, uid=n),
            )
            for n in (1, 2, 3)
        ]
        bye = conn.encode("bye", p={"code": E_SESSION_REPLACED, "reason": "replaced"})
        for f in frames:
            conn.send_raw(f)
        conn.peer.close("bye", terminal=bye)
        await wait_until(lambda: gate.entered == 1)
        await tick_until(clock, lambda: cli.state is ClientState.REPLACED, step=0.5, timeout=10)
        assert cli.state_detail == "replaced" and cli.stats.pauses >= 1
        gate.open()
        await advance(clock, 30.0, step=1.0)
        assert srv.connections == 1 and cli.state is ClientState.REPLACED
        await cli.close()


async def test_nb_sdk_35_replaced_stops_reconnecting(tmp_path: Path) -> None:
    await _replaced_by_bye("replaced")
    await _replaced_by_bye("superseded")
    await _terminal_bye_coalesced_with_hello_ack()
    for scheme in ("tcp", "ws"):
        await _terminal_bye_while_reading_paused(scheme)

    # Before server_proof is verified a bye is unauthenticated: only revoked (auth backoff) and server_stop (normal
    # backoff) are honoured; replaced/superseded/event_too_large are protocol errors -- never terminal.
    clock = FakeClock()
    pre_auth: list[tuple[str, str, dict[str, Any] | None]] = [
        (E_SESSION_REPLACED, "replaced", None),
        (E_SESSION_CLOSED, "superseded", None),
        (E_PAYLOAD_TOO_LARGE, "event_too_large", {"acc": STOCK, "seq": 1}),
        (E_SESSION_CLOSED, "revoked", None),
        (E_SESSION_CLOSED, "server_stop", None),
    ]
    async with FakeNbServer("tcp") as srv:
        srv.on_hello = lambda c: c.bye(*pre_auth[c.index - 1]) if c.index <= len(pre_auth) else c.ack(seq_epoch=EPOCH_A)
        srv.on_established = lambda c: c.replay_done_all()
        cli = sdk_client(srv, clock=clock, rng=random.Random(35))
        await cli.start()
        await tick_until(clock, lambda: cli.state is ClientState.LIVE, step=0.5, timeout=15)
        assert cli.failure is None and srv.connections == len(pre_auth) + 1
        assert cli.stats.session_ends == [
            "protocol:unauthenticated bye replaced",
            "protocol:unauthenticated bye superseded",
            "protocol:unauthenticated bye event_too_large",
            "bye:revoked",
            "bye:server_stop",
        ]
        d = cli.stats.backoff_delays
        assert all(x <= 5.0 for x in d[:3] + d[4:]) and 30.0 <= d[3] <= 32.0
        await cli.close()

    # The real hub: a second instance of a duplicate_session=replace strategy takes over; the first one stops.
    async with NbHarness(tmp_path, strategies={"alpha1": {"duplicate_session": "replace"}}) as h:
        a = hub_client(h)
        await a.start()
        await asyncio.wait_for(a.wait_ready(), 5)
        b = hub_client(h)
        await b.start()
        await asyncio.wait_for(b.wait_ready(), 5)
        await wait_until(lambda: a.state is ClientState.REPLACED)
        with pytest.raises(GatewayError) as ei:
            await asyncio.wait_for(a.wait_closed(), 5)
        assert ei.value.code == E_SESSION_REPLACED
        for _ in range(60):
            h.advance(1000)
            await asyncio.sleep(0.005)
        assert a.stats.connect_attempts == 1 and b.state is ClientState.LIVE and b.stats.sessions == 1
        await a.close()
        await b.close()


# ============================================================================================ 56


def _auth_fail_frame(data: Any) -> bytes:
    e: dict[str, Any] = {"code": "E_SESSION_QUARANTINED", "msg": "quarantined"}
    if data is not ...:
        e["data"] = data
    return msgspec.json.encode({"v": 1, "t": "auth_fail", "ts_us": 1, "e": e})


async def test_nb_sdk_56_quarantine_before_server_proof_capped_and_strictly_decoded() -> None:
    clock = FakeClock()
    async with FakeNbServer("tcp", clock=clock) as srv:
        srv.auto_auth_fail = ("E_SESSION_QUARANTINED", 86_400_000)  # one day, unauthenticated hint
        cli = sdk_client(srv, clock=clock, rng=random.Random(56))
        await cli.start()
        await wait_until(lambda: len(cli.stats.backoff_delays) == 1)
        delay = cli.stats.backoff_delays[0]
        assert 120.0 <= delay <= 120.5
        clock.advance(delay - 0.05)
        await asyncio.sleep(0.05)
        assert srv.connections == 1
        clock.advance(0.1)
        await wait_until(lambda: srv.handshakes == 2)
        assert srv.hello_times[1] - srv.hello_times[0] <= 120.6
        await cli.close()

    # Non-integer or out-of-range retry_after_ms (and a malformed data object): protocol error, ordinary backoff.
    bad: list[Any] = ["5000", 5000.5, -1, 2**31, True, None, ..., {"retry_after_ms": 5000, "x": 1}]
    clock = FakeClock()
    async with FakeNbServer("tcp", clock=clock) as srv:

        def on_hello(c: FakeConn) -> None:
            if c.index <= len(bad):
                v = bad[c.index - 1]
                data = v if v is ... or isinstance(v, dict) else {"retry_after_ms": v}
                c.auth_fail("E_SESSION_QUARANTINED", raw=_auth_fail_frame(data))
            else:
                c.ack(seq_epoch=EPOCH_A)

        srv.on_hello = on_hello
        srv.on_established = lambda c: c.replay_done_all()
        cli = sdk_client(srv, clock=clock, rng=random.Random(560))
        await cli.start()
        await tick_until(clock, lambda: cli.state is ClientState.LIVE, step=0.5, timeout=15)
        ends = cli.stats.session_ends
        assert len(ends) == len(bad) and all(d.startswith("protocol:auth_fail") for d in ends), ends
        assert all(d <= 5.0 for d in cli.stats.backoff_delays)
        await cli.close()


# ============================================================================================ 57


async def _no_progress_case(scheme: str, inject: Callable[[FakeConn, int], None], expect_end: str) -> None:
    clock = FakeClock()
    async with FakeNbServer(scheme) as srv:
        cli = sdk_client(srv, clock=clock, initial_replay="earliest", rng=random.Random(57))
        await cli.start()
        for i in range(3):
            n = cli.stats.sessions
            conn, _ = await handshake(srv, i, clock=clock)
            await wait_until(lambda: cli.stats.sessions == n + 1 and cli.state is ClientState.REPLAYING)
            inject(conn, i)  # injected only after REPLAYING (never in the same read as hello_ack)
            await wait_until(lambda: len(cli.stats.session_ends) == i + 1)
            assert cli.stats.session_ends[i].startswith(expect_end), cli.stats.session_ends
            if i < 2:
                assert cli.failure is None and cli._book.stall.count(EPOCH_A, STOCK) == i + 1
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "no_progress" and ei.value.detail == STOCK
        assert cli.state is ClientState.FAILED and cli.state_detail == "no_progress"
        await advance(clock, 30.0, step=1.0)
        assert srv.connections == 3  # stopped reconnecting
        await cli.close()


async def test_nb_sdk_57_three_deterministic_failures_at_same_cursor_fail() -> None:
    # Length prefix beyond hello.max_frame_bytes (client parser).
    await _no_progress_case("tcp", lambda c, i: c.oversize_prefix(64 * MiB), "transport:bad_frame")
    # WebSocket: an oversized frame header (client parser) and server closes with 1002/1009.
    ws_faults: list[Callable[[FakeConn], None]] = [
        lambda c: c.oversize_prefix(64 * MiB),
        lambda c: c.ws_close(1009),
        lambda c: c.ws_close(1002),
    ]
    await _no_progress_case("ws", lambda c, i: ws_faults[i](c), "transport:")
    # gap at the same seq.
    await _no_progress_case("tcp", lambda c, i: c.event(STOCK, 2, pseq=1), f"gap:{STOCK}:2")

    # bye{event_too_large} of an authenticated session: FAILED at once.
    clock = FakeClock()
    async with FakeNbServer("tcp") as srv:
        cli = sdk_client(srv, clock=clock, initial_replay="earliest")
        await cli.start()
        conn, _ = await handshake(srv, 0)
        await wait_until(lambda: cli.state is ClientState.REPLAYING)
        conn.bye(E_PAYLOAD_TOO_LARGE, "event_too_large", {"acc": STOCK, "seq": 1})
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(cli.wait_closed(), 5)
        assert ei.value.reason == "event_too_large" and cli.state is ClientState.FAILED
        await advance(clock, 30.0, step=1.0)
        assert srv.connections == 1
        await cli.close()


# ============================================================================================ 60


class _Stall:
    """One client on a cursor store (each account at ``seq=100`` of EPOCH_A unless ``store=False``) and helpers to
    open sessions and end them with deterministic evidence (``gap``) or an ordinary reset (``abort``)."""

    def __init__(self, srv: FakeNbServer, clock: FakeClock, cli: GatewayClient) -> None:
        self.srv, self.clock, self.cli = srv, clock, cli
        self.i = 0

    @classmethod
    async def start(
        cls, srv: FakeNbServer, clock: FakeClock, path: Path, accounts: tuple[str, ...] = (STOCK,), store: bool = True
    ) -> _Stall:
        if store:
            write_store(path, store_doc({acc: (EPOCH_A, 100) for acc in accounts}))
        cli = sdk_client(
            srv, clock=clock, accounts=accounts, seq_store_path=str(path) if store else None, rng=random.Random(60)
        )
        await cli.start()
        return cls(srv, clock, cli)

    async def open(self, **ack: Any) -> FakeConn:
        n = self.cli.stats.sessions
        conn, _ = await handshake(self.srv, self.i, clock=self.clock, **ack)
        self.i += 1
        await wait_until(lambda: self.cli.stats.sessions == n + 1)
        return conn

    def count(self, acc: str = STOCK, epoch: str = EPOCH_A) -> int:
        return self.cli._book.stall.count(epoch, acc)

    async def gap(self, acc: str = STOCK, **ack: Any) -> None:
        conn = await self.open(**ack)
        conn.event(acc, 102, pseq=101)  # first event of the session: pseq above the base -> gap at cursor 100
        await wait_until(lambda: self.cli._gen is None or self.cli._gen.ended)

    async def reset(self, *, live: bool = False, **ack: Any) -> None:
        conn = await self.open(**ack)
        if live:
            conn.replay_done_all({acc: (100, 100) for acc in self.cli.accounts})
            await wait_until(lambda: self.cli.state is ClientState.LIVE)
        conn.abort()
        await wait_until(lambda: self.cli._gen is None or self.cli._gen.ended)

    async def go_live(self, **ack: Any) -> None:
        conn = await self.open(**ack)
        conn.replay_done_all({acc: (100, 100) for acc in self.cli.accounts})
        await asyncio.wait_for(self.cli.wait_ready(), 5)

    async def settle(self) -> None:
        """Wait until the supervisor finished the ended session (teardown and no-progress accounting)."""
        await wait_until(lambda: self.cli.state in (ClientState.BACKOFF, ClientState.FAILED))


async def test_nb_sdk_60_ordinary_disconnects_never_count_no_progress_exact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = FakeClock()

    # (a) cursor 100, no new events: 5x LIVE then network loss -> back to LIVE every time. The diagnostics lists
    # stay bounded in such reconnect loops (STATS_HISTORY, lowered here).
    with monkeypatch.context() as m:
        m.setattr(sdk_client_mod, "STATS_HISTORY", 3)
        async with FakeNbServer("tcp") as srv:
            st = await _Stall.start(srv, clock, tmp_path / "a.json")
            for _ in range(5):
                await st.reset(live=True)
                await st.settle()
                assert st.cli._book.stall.entries == {} and st.cli.failure is None
            await st.go_live()
            assert srv.connections == 6 and st.cli.stats.sessions == 6
            assert len(st.cli.stats.session_ends) == 3 and len(st.cli.stats.backoff_delays) == 3
            await st.cli.close()

    # (b) cursor 100, head 100: 5x TCP reset after hello_ack and before replay_done -> ordinary backoff, then LIVE.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "b.json")
        for _ in range(5):
            await st.reset()
            await st.settle()
            assert st.cli._book.stall.entries == {} and st.cli.failure is None
        assert all(d <= 5.0 for d in st.cli.stats.backoff_delays)
        await st.go_live()
        await st.cli.close()

    # (c) deterministic, ordinary, deterministic, ordinary, deterministic -> FAILED at the third deterministic one.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "c.json")
        for k, step in enumerate(("gap", "reset", "gap", "reset")):
            await (st.gap() if step == "gap" else st.reset())
            await st.settle()
            assert st.count() == (1, 1, 2, 2)[k] and st.cli.failure is None
        await st.gap()
        with pytest.raises(ClientFailedError) as ei:
            await asyncio.wait_for(st.cli.wait_closed(), 5)
        assert ei.value.reason == "no_progress"
        await st.cli.close()

    # (d) account A fails twice, passes replay_done, fails twice again -> not FAILED.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "d.json")
        for _ in range(2):
            await st.gap()
            await st.settle()
        assert st.count() == 2
        await st.reset(live=True)
        await st.settle()
        assert st.count() == 0
        for _ in range(2):
            await st.gap()
            await st.settle()
        assert st.count() == 2 and st.cli.failure is None
        await st.go_live()
        await st.cli.close()

    # (e1) accounts A and B fail twice each: counted per account, not merged.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "e1.json", accounts=(STOCK, CREDIT))
        for acc in (STOCK, STOCK, CREDIT, CREDIT):
            await st.gap(acc)
            await st.settle()
        assert st.count(STOCK) == 2 and st.count(CREDIT) == 2 and st.cli.failure is None
        await st.go_live()
        assert st.cli._book.stall.entries == {}
        await st.cli.close()

    # (e2) twice before and twice after an epoch switch at the same cursor value: not merged.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "e2.json")
        for _ in range(2):
            await st.gap()
            await st.settle()
        for k in range(2):
            conn = await st.open(seq_epoch=EPOCH_B)
            if k == 0:
                conn.resync(STOCK, 101)  # new epoch, cursor S - 1 = 100 again
            conn.event(STOCK, 102, pseq=101)
            await st.settle()
        assert st.count(epoch=EPOCH_A) == 2 and st.count(epoch=EPOCH_B) == 2 and st.cli.failure is None
        await st.go_live(seq_epoch=EPOCH_B)
        await st.cli.close()

    # (f) N=-1 accounts: disconnects (before or after replay_done) never count.
    async with FakeNbServer("tcp") as srv:
        st = await _Stall.start(srv, clock, tmp_path / "f.json", store=False)
        for k in range(10):
            await st.reset(live=k >= 5)
            await st.settle()
            assert st.cli._book.stall.entries == {} and st.cli.failure is None
        await st.go_live()
        await st.cli.close()
