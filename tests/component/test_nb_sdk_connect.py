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
