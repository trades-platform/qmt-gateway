"""Trusted same-host proxy pipeline on ``ws://`` listeners (design D8, D6 pools): T-NB-PXY-09..16."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import logging
import os
import socket
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

import pytest

import qmt_gateway.transport.ws as ws_mod
from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import NB_WS_SUBPROTOCOL
from qmt_gateway.transport.limits import ConnectionLimiter
from qmt_gateway.transport.proxy import ProxySettings, secret_matches
from qmt_gateway.transport.spi import Endpoint, PeerSession, Prio, TransportOptions
from qmt_gateway.transport.tcp import TcpClientTransport, TcpServerTransport
from qmt_gateway.transport.tls import CB_TYPE_CERT_SHA256, TlsClientSettings, TlsServerSettings
from qmt_gateway.transport.ws import WsServerTransport, http_error_response, ws_accept
from tests.helpers.pki import PkiMaterial
from tests.helpers.transport_kit import RecordingClientHandler, RecordingServerHandler, port_of, wait_until

SECRET = "qgwPrxSecret_Q1w2E3r4T5y6U7i8O9p0A1s2D3f4G5h6J7"
WRONG = "qgwBadSecret_Z9x8C7v6B5n4M3l2K1j0H9g8F7d6S5a4P3"
TRUSTED = ("127.0.0.1/32", "::1/128")
NB_OPTS: dict[str, Any] = dict(
    auth_timeout_ms=5000,
    inbound_frames_per_turn=256,
    inbound_bytes_per_turn=1 << 20,
    close_flush_timeout_ms=1000,
)
VISITOR = "203.0.113.7"
OTHER = "198.51.100.9"


def _remote_limiter(clock: FakeClock, **overrides: Any) -> ConnectionLimiter:
    """North ``remote`` pool shape (D8): per-source reason, IPv6 /64 buckets and a per-listener preauth cap."""
    kw: dict[str, Any] = dict(
        max_total=256,
        max_preauth=32,
        max_per_ip=8,
        max_preauth_per_listener=16,
        ipv6_prefix_bucket=True,
        per_source_reason="max_per_source",
        clock=clock,
    )
    kw.update(overrides)
    return ConnectionLimiter(**kw)


def _proxy_server(
    handler: RecordingServerHandler,
    lim: ConnectionLimiter,
    clock: FakeClock,
    *,
    cert_files: Sequence[str] = (),
) -> WsServerTransport:
    opts = TransportOptions(
        **NB_OPTS,
        exposure="wan",
        proxy=ProxySettings(trusted=TRUSTED, secret=SECRET, cert_files=tuple(cert_files)),
    )
    return WsServerTransport(Endpoint.parse("ws://127.0.0.1:0/qgw"), opts, handler, limiter=lim, clock=clock)


@dataclass
class _Upgrade:
    status: int
    head: bytes
    key: str
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter

    async def assert_rejected(self, status: int) -> None:
        """Fixed-shape HTTP error (never echoes a request header), then the server closes; no 101 was sent."""
        assert self.status == status, self.head
        assert self.head == http_error_response(status)
        rest = await asyncio.wait_for(self.reader.read(), 5.0)
        assert rest == b""

    def assert_switched(self) -> None:
        assert self.status == 101, self.head
        assert f"Sec-WebSocket-Accept: {ws_accept(self.key)}".encode() in self.head

    async def close(self) -> None:
        self.writer.close()
        with contextlib.suppress(ConnectionError, OSError):
            await self.writer.wait_closed()


async def _upgrade(
    port: int,
    *,
    xff: Sequence[str] = (VISITOR,),
    secret: str | None = SECRET,
    local: str = "127.0.0.1",
) -> _Upgrade:
    reader, writer = await asyncio.open_connection("127.0.0.1", port, local_addr=(local, 0))
    key = base64.b64encode(os.urandom(16)).decode("ascii")
    lines = [
        "GET /qgw HTTP/1.1",
        f"Host: 127.0.0.1:{port}",
        "Upgrade: websocket",
        "Connection: Upgrade",
        f"Sec-WebSocket-Key: {key}",
        "Sec-WebSocket-Version: 13",
        f"Sec-WebSocket-Protocol: {NB_WS_SUBPROTOCOL}",
    ]
    if secret is not None:
        lines.append(f"X-QGW-Proxy-Secret: {secret}")
    lines += [f"X-Forwarded-For: {v}" for v in xff]
    writer.write(("\r\n".join(lines) + "\r\n\r\n").encode("ascii"))
    head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5.0)
    return _Upgrade(int(head.split(b" ", 2)[1]), head, key, reader, writer)


def _session_for(h: RecordingServerHandler, eff: str) -> PeerSession:
    found = [s for s in h.connected if s.security().effective_ip == eff]
    assert len(found) == 1, [s.security().effective_ip for s in h.connected]
    return found[0]


def _proxy_rejects(srv: WsServerTransport) -> dict[str, int]:
    prefix = "nb_proxy_reject_total{reason="
    return {k[len(prefix) : -1]: v for k, v in srv.metrics.items() if k.startswith(prefix)}


async def test_nb_pxy_09_untrusted_peer_403_without_parsing_xff(monkeypatch: pytest.MonkeyPatch) -> None:
    probe = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        probe.bind(("127.0.0.2", 0))
    except OSError as exc:
        pytest.skip(f"127.0.0.2 not bindable on this host: {exc}")
    finally:
        probe.close()
    real = ws_mod.effective_client_ip
    calls: list[list[str]] = []

    def spy(headers: Sequence[str], trusted: Any) -> str:
        calls.append(list(headers))
        return real(headers, trusted)

    monkeypatch.setattr(ws_mod, "effective_client_ip", spy)
    clock = FakeClock()
    lim = _remote_limiter(clock)
    h = RecordingServerHandler()
    srv = _proxy_server(h, lim, clock)
    alerts: list[tuple[Any, ...]] = []
    srv.alert_fn = lambda *a: alerts.append(a)
    await srv.start()
    port = port_of(srv.bound_address)
    try:
        attempts = [(("10.0.0.9",), SECRET), (("not-an-ip",), SECRET), (("203.0.113.7:443", ""), None)]
        for xff, secret in attempts:
            up = await _upgrade(port, xff=xff, secret=secret, local="127.0.0.2")
            await up.assert_rejected(403)
            await up.close()
        assert calls == []  # forwarding headers were never parsed
        assert _proxy_rejects(srv) == {"untrusted_peer": 3}
        assert alerts == [] and h.connected == []
        # Control: the same malformed chain from the trusted peer does reach the XFF parser (-> 400).
        up = await _upgrade(port, xff=("not-an-ip",), local="127.0.0.1")
        await up.assert_rejected(400)
        await up.close()
        assert calls == [["not-an-ip"]]
        await wait_until(lambda: lim.total_connections == 0)
        assert lim.tracked_failures == 0 and not lim.is_banned("127.0.0.2")
    finally:
        await srv.stop(0.2)


async def test_nb_pxy_10_secret_missing_or_wrong_403_alert_throttled(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG)
    assert secret_matches(SECRET, SECRET)
    for provided in (None, "", WRONG, SECRET[:-1], SECRET + "x", SECRET.upper()):
        assert not secret_matches(provided, SECRET), provided
    clock = FakeClock()
    lim = _remote_limiter(clock)
    h = RecordingServerHandler()
    srv = _proxy_server(h, lim, clock)
    alerts: list[tuple[Any, ...]] = []
    srv.alert_fn = lambda *a: alerts.append(a)
    await srv.start()
    port = port_of(srv.bound_address)
    responses: list[bytes] = []

    async def rejected(secret: str | None, xff: Sequence[str] = (VISITOR,)) -> None:
        up = await _upgrade(port, xff=xff, secret=secret)
        responses.append(up.head)
        await up.assert_rejected(403)
        await up.close()

    try:
        await rejected(WRONG)
        assert [a[0] for a in alerts] == ["NB_PROXY_SECRET_MISMATCH"] and alerts[0][1] == "ERROR"
        await rejected(None)
        await rejected(WRONG, xff=("not-an-ip",))  # secret is checked before XFF (403, not 400)
        clock.advance(30.0)
        await rejected("")
        clock.advance(29.9)
        await rejected(WRONG)
        assert len(alerts) == 1  # at most one alert per 60 s
        clock.advance(0.2)
        await rejected(None)
        assert [a[0] for a in alerts] == ["NB_PROXY_SECRET_MISMATCH"] * 2
        assert _proxy_rejects(srv) == {"secret": 6}
        assert h.connected == [] and lim.tracked_failures == 0
        await wait_until(lambda: lim.total_connections == 0)
        # The correct secret still upgrades (control).
        ok = await _upgrade(port)
        ok.assert_switched()
        await ok.close()
    finally:
        await srv.stop(0.2)
    assert any("secret mismatch" in r.getMessage() for r in caplog.records)
    haystacks = [caplog.text, repr(alerts), repr(srv.metrics), *(r.getMessage() for r in caplog.records)]
    haystacks += [repr(r.args) for r in caplog.records] + [r.decode("ascii") for r in responses]
    for text in haystacks:
        assert SECRET not in text and WRONG not in text


async def test_nb_pxy_11_valid_chain_yields_effective_ip() -> None:
    clock = FakeClock()
    lim = _remote_limiter(clock)
    h = RecordingServerHandler()
    srv = _proxy_server(h, lim, clock)
    await srv.start()
    port = port_of(srv.bound_address)
    opened: list[_Upgrade] = []
    try:
        up = await _upgrade(port, xff=("1.2.3.4, 203.0.113.7, 127.0.0.1",))
        opened.append(up)
        up.assert_switched()
        await wait_until(lambda: len(h.connected) == 1)
        s = h.connected[0]
        assert s.security().effective_ip == VISITOR and s.security().proxied is True
        assert s.limiter_key == VISITOR == s.security().limiter_key
        assert lim.source_count(VISITOR) == 1 and lim.source_count("127.0.0.1") == 0
        # Normalized forms (mapped IPv4, uppercase IPv6) and multiple headers in arrival order.
        for xff, eff in (
            (("::FFFF:198.51.100.20",), "198.51.100.20"),
            (("2001:DB8::1",), "2001:db8::1"),
            (("192.0.2.1", "198.51.100.30, ::1"), "198.51.100.30"),
        ):
            up = await _upgrade(port, xff=xff)
            opened.append(up)
            up.assert_switched()
            await wait_until(lambda: len(h.connected) == len(opened))
            assert h.connected[-1].security().effective_ip == eff
        # Never fall back to the direct peer: missing / all-trusted / malformed chains are 400 before 101.
        for xff, reason in (
            ((), "xff_missing"),
            (("127.0.0.1, ::1",), "xff_all_trusted"),
            (("203.0.113.7:443",), "xff_invalid"),
            (("[2001:db8::1]",), "xff_invalid"),
            ((", ".join(f"192.0.2.{i}" for i in range(1, 18)),), "xff_too_many"),
        ):
            bad = await _upgrade(port, xff=xff)
            await bad.assert_rejected(400)
            await bad.close()
            assert srv.metrics.get(f"nb_proxy_reject_total{{reason={reason}}}", 0) >= 1, reason
        assert _proxy_rejects(srv) == {"xff_missing": 1, "xff_all_trusted": 1, "xff_invalid": 2, "xff_too_many": 1}
        assert len(h.connected) == 4 and lim.tracked_failures == 0
    finally:
        for up in opened:
            await up.close()
        await srv.stop(0.2)
    await wait_until(lambda: lim.total_connections == 0)


async def test_nb_pxy_12_banned_effective_ip_gets_403_not_101() -> None:
    clock = FakeClock()
    lim = _remote_limiter(clock)
    for _ in range(5):
        lim.record_auth_failure(VISITOR)
    assert lim.is_banned(VISITOR)
    h = RecordingServerHandler()
    srv = _proxy_server(h, lim, clock)
    await srv.start()
    port = port_of(srv.bound_address)
    try:
        up = await _upgrade(port, xff=("10.9.9.9, 203.0.113.7, 127.0.0.1",))
        await up.assert_rejected(403)
        await up.close()
        assert _proxy_rejects(srv) == {"banned": 1}
        assert h.connected == []
        await wait_until(lambda: lim.total_connections == 0)
        assert lim.source_count(VISITOR) == 0 and lim.source_count("127.0.0.1") == 0
        assert lim.tracked_failures == 0 and not lim.is_banned("127.0.0.1")  # the proxy itself is never banned
    finally:
        await srv.stop(0.2)


async def test_nb_pxy_13_effective_ip_over_per_source_cap_gets_503() -> None:
    clock = FakeClock()
    lim = _remote_limiter(clock, max_per_ip=2)
    h = RecordingServerHandler()
    srv = _proxy_server(h, lim, clock)
    await srv.start()
    port = port_of(srv.bound_address)
    opened: list[_Upgrade] = []
    try:
        for xff in ((VISITOR,), (VISITOR,), ("2001:db8::1",), ("2001:db8::2",)):
            up = await _upgrade(port, xff=xff)
            opened.append(up)
            up.assert_switched()
        await wait_until(lambda: len(h.connected) == 4)
        for xff in ((VISITOR,), ("2001:db8::ffff",)):  # the IPv6 cap applies to the /64 bucket
            up = await _upgrade(port, xff=xff)
            await up.assert_rejected(503)
            await up.close()
        assert _proxy_rejects(srv) == {"max_per_source": 2}
        await wait_until(lambda: lim.total_connections == 4)
        # Rejected rebinds never decrement the effective IP or the proxy address.
        assert lim.source_count(VISITOR) == 2 and lim.source_count("2001:db8::/64") == 2
        assert lim.source_count("127.0.0.1") == 0
        assert len(h.connected) == 4 and lim.tracked_failures == 0
        ok = await _upgrade(port, xff=(OTHER,))  # other visitors are unaffected
        opened.append(ok)
        ok.assert_switched()
    finally:
        for up in opened:
            await up.close()
        await srv.stop(0.2)
    await wait_until(lambda: lim.total_connections == 0)
    assert lim.source_count(VISITOR) == 0


async def test_nb_pxy_14_proxied_security_context_and_cb_candidates(pki: PkiMaterial) -> None:
    clock = FakeClock()
    lim = _remote_limiter(clock)
    h_cb = RecordingServerHandler()
    h_plain = RecordingServerHandler()
    certs = (str(pki.server_a_cert), str(pki.server_b_cert))
    srv_cb = _proxy_server(h_cb, lim, clock, cert_files=certs)
    srv_plain = _proxy_server(h_plain, lim, clock)
    await srv_cb.start()
    await srv_plain.start()
    opened: list[_Upgrade] = []
    try:
        for srv in (srv_cb, srv_plain):
            for xff in ((VISITOR,), ("2001:DB8::1",)):
                up = await _upgrade(port_of(srv.bound_address), xff=xff)
                opened.append(up)
                up.assert_switched()
        await wait_until(lambda: len(h_cb.connected) == 2 and len(h_plain.connected) == 2)
        expected = (
            bytes.fromhex(pki.fingerprint(pki.server_a_cert)),
            bytes.fromhex(pki.fingerprint(pki.server_b_cert)),
        )
        assert all(len(fp) == 32 for fp in expected) and expected[0] != expected[1]
        for h, cb_type, cands in ((h_cb, CB_TYPE_CERT_SHA256, expected), (h_plain, "none", ())):
            v4 = _session_for(h, VISITOR)
            sec = v4.security()
            assert sec.transport == "ws" and sec.proxied is True and sec.client_cert_sha256 is None
            assert sec.encrypted is False and sec.local_ipc is False and sec.loopback is False
            assert sec.tls_version is None and sec.unix_uid is None
            assert sec.cb_type == cb_type and sec.cb_candidates == cands
            assert sec.effective_ip == VISITOR and sec.limiter_key == VISITOR == v4.limiter_key
            v6 = _session_for(h, "2001:db8::1").security()
            assert v6.proxied is True and v6.cb_type == cb_type and v6.cb_candidates == cands
            assert v6.limiter_key == "2001:db8::/64"  # admission bucket, distinct from the effective IP
        assert CB_TYPE_CERT_SHA256 == "qgw-cert-sha256"
    finally:
        for up in opened:
            await up.close()
        await srv_cb.stop(0.2)
        await srv_plain.stop(0.2)


async def test_nb_pxy_15_ban_isolated_per_visitor_behind_same_proxy() -> None:
    clock = FakeClock()
    lim = _remote_limiter(clock)
    h = RecordingServerHandler()

    def on_connect(s: PeerSession) -> None:
        if s.security().effective_ip == VISITOR:  # visitor A fails authentication every time
            s.record_auth_failure("auth")  # type: ignore[attr-defined]
            s.close("auth_fail")
        else:
            s.mark_authenticated()

    h.on_connect_hook = on_connect
    srv = _proxy_server(h, lim, clock)
    alerts: list[tuple[Any, ...]] = []
    srv.alert_fn = lambda *a: alerts.append(a)
    await srv.start()
    port = port_of(srv.bound_address)
    try:
        for _ in range(5):
            up = await _upgrade(port, xff=(VISITOR,))
            up.assert_switched()
            assert await asyncio.wait_for(up.reader.read(), 5.0) != b""  # Close frame, then EOF
            await up.close()
        assert lim.is_banned(VISITOR)
        assert [a[0] for a in alerts] == ["AUTH_FAIL_BAN"]
        assert not lim.is_banned("127.0.0.1") and not lim.is_banned(OTHER)
        blocked = await _upgrade(port, xff=(VISITOR,))
        await blocked.assert_rejected(403)
        await blocked.close()
        ok = await _upgrade(port, xff=(OTHER,))
        ok.assert_switched()
        await wait_until(lambda: len(h.connected) == 6)
        b = _session_for(h, OTHER)
        assert b.limiter_key == OTHER and not b.closed
        await wait_until(lambda: lim.preauth_connections == 0 and lim.total_connections == 1)
        b.send(b"still-served", Prio.HI)
        frame = await asyncio.wait_for(ok.reader.readexactly(2 + len(b"still-served")), 5.0)
        assert frame == bytes([0x82, len(b"still-served")]) + b"still-served"
        await ok.close()
    finally:
        await srv.stop(0.2)
    await wait_until(lambda: lim.total_connections == 0)


async def test_nb_pxy_16_proxy_slow_upgrades_cannot_starve_direct_mtls(pki: PkiMaterial) -> None:
    clock = FakeClock()
    lim = _remote_limiter(clock, max_preauth=32, max_preauth_per_listener=16)
    h_proxy = RecordingServerHandler()
    proxy = _proxy_server(h_proxy, lim, clock)
    h_tls = RecordingServerHandler(echo=True, authenticate=True)
    tls_opts = TransportOptions(
        **NB_OPTS,
        exposure="wan",
        tls=TlsServerSettings(
            cert_file=str(pki.server_a_cert),
            key_file=str(pki.server_a_key),
            client_auth="required",
            client_ca_file=str(pki.ca_cert),
        ),
    )
    tls_srv = TcpServerTransport(Endpoint.parse("tls://127.0.0.1:0"), tls_opts, h_tls, limiter=lim, clock=clock)
    await proxy.start()
    await tls_srv.start()
    slow: list[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = []
    ch = RecordingClientHandler()
    cli = TcpClientTransport(
        Endpoint.parse(tls_srv.bound_address),
        TransportOptions(
            tls_client=TlsClientSettings(
                ca_file=str(pki.ca_cert), cert_file=str(pki.client_ok_cert), key_file=str(pki.client_ok_key)
            )
        ),
        ch,
    )
    try:
        pport = port_of(proxy.bound_address)
        for _ in range(32):  # request line only: every connection stays in UPGRADING
            r, w = await asyncio.open_connection("127.0.0.1", pport)
            w.write(b"GET /qgw HTTP/1.1\r\n")
            slow.append((r, w))
        await wait_until(lambda: lim.rejected_counts.get("max_preauth_listener", 0) == 16)
        assert proxy.session_count == 16 and lim.preauth_for_listener(proxy.listener_id) == 16
        assert lim.preauth_connections == 16 and "max_preauth" not in lim.rejected_counts
        # Rejected ones are closed (FIN, or RST if the request line was still unread).
        await wait_until(lambda: sum(r.at_eof() or r.exception() is not None for r, _ in slow) == 16)
        await cli.connect(5.0)
        await wait_until(lambda: len(h_tls.connected) == 1)
        s = h_tls.connected[0]
        assert s.security().client_cert_sha256 == pki.fingerprint(pki.client_ok_cert)
        assert lim.preauth_for_listener(tls_srv.listener_id) == 0  # authenticated
        assert lim.total_connections == 17 and lim.preauth_connections == 16
        cli.send(b"mtls-ok", Prio.HI)
        await wait_until(lambda: ch.frames == [b"mtls-ok"])
        assert h_proxy.connected == [] and lim.tracked_failures == 0
    finally:
        cli.close("done")
        for _, w in slow:
            w.close()
        await proxy.stop(0.2)
        await tls_srv.stop(0.2)
    await wait_until(lambda: lim.total_connections == 0)
