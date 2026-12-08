"""Admission tickets, pools, buckets and bounded ban state (T-NB-LIM-01..11)."""

from __future__ import annotations

import asyncio
import socket
import time
from typing import Any

from qmt_gateway.clock import FakeClock
from qmt_gateway.transport.limits import AdmissionTicket, ConnectionLimiter
from qmt_gateway.transport.proxy import ProxySettings, ip_in_cidrs, parse_cidrs
from qmt_gateway.transport.spi import Endpoint, PeerSession, TransportOptions
from qmt_gateway.transport.tcp import TcpServerTransport
from qmt_gateway.transport.ws import WsServerTransport

SECRET = "proxy_secret_" + "x" * 40


def _ticket(res: AdmissionTicket | str) -> AdmissionTicket:
    assert isinstance(res, AdmissionTicket), res
    return res


def _ban(lim: ConnectionLimiter, key: str) -> None:
    for _ in range(lim.ban_max_failures):
        lim.record_auth_failure(key)
    assert lim.is_banned(key)


class _Handler:
    def __init__(self) -> None:
        self.sessions: list[PeerSession] = []

    def on_connect(self, s: PeerSession) -> None:
        self.sessions.append(s)

    def on_frame(self, s: PeerSession, frame: bytes) -> None:
        return None

    def on_disconnect(self, s: PeerSession, reason: str) -> None:
        return None


async def _wait_until(pred: Any, timeout: float = 5.0) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition not met")


def test_nb_lim_01_exempt_ticket_counts_only_total_and_preauth() -> None:
    lim = ConnectionLimiter(max_per_ip=1, clock=FakeClock())
    _ban(lim, "127.0.0.1")
    t1 = _ticket(lim.admit("127.0.0.1", exempt=True, listener="ws-proxy"))
    t2 = _ticket(lim.admit("127.0.0.1", exempt=True, listener="ws-proxy"))
    assert t1.counted_key is None and t2.counted_key is None
    assert lim.total_connections == 2 and lim.preauth_connections == 2
    assert lim.preauth_for_listener("ws-proxy") == 2
    assert lim.source_count("127.0.0.1") == 0
    # The same (banned) key without exemption is still rejected.
    assert lim.admit("127.0.0.1") == "banned"
    lim.release(t1)
    lim.release(t2)
    assert (lim.total_connections, lim.preauth_connections, lim.preauth_for_listener("ws-proxy")) == (0, 0, 0)


def test_nb_lim_02_rebind_checks_new_key_before_counting() -> None:
    lim = ConnectionLimiter(max_per_ip=1, clock=FakeClock())
    _ban(lim, "203.0.113.7")
    t = _ticket(lim.admit("127.0.0.1", exempt=True))
    assert lim.rebind(t, "203.0.113.7") == "banned"
    assert t.counted_key is None and lim.source_count("203.0.113.7") == 0
    other = _ticket(lim.admit("198.51.100.9"))
    assert lim.rebind(t, "198.51.100.9") == "max_per_ip"
    assert t.counted_key is None and lim.source_count("198.51.100.9") == 1
    assert lim.rebind(t, "192.0.2.10") is None
    assert t.counted_key == "192.0.2.10" and lim.source_count("192.0.2.10") == 1
    assert lim.rebind(t, "192.0.2.10") is None and lim.source_count("192.0.2.10") == 1  # idempotent
    lim.release(t)
    lim.release(other)
    assert lim.total_connections == 0 and lim.source_count("192.0.2.10") == 0


def test_nb_lim_03_release_exactly_once_and_only_counted_key() -> None:
    lim = ConnectionLimiter(max_per_ip=4, clock=FakeClock())
    peer = _ticket(lim.admit("127.0.0.1"))  # an unrelated direct connection from the proxy address
    proxied = _ticket(lim.admit("127.0.0.1", exempt=True))
    assert lim.rebind(proxied, "203.0.113.7") is None
    lim.mark_authenticated(proxied)
    lim.mark_authenticated(proxied)  # idempotent
    assert lim.preauth_connections == 1
    for _ in range(3):
        lim.release(proxied)
    assert proxied.released
    assert lim.total_connections == 1 and lim.preauth_connections == 1
    assert lim.source_count("203.0.113.7") == 0 and lim.source_count("127.0.0.1") == 1
    lim.mark_authenticated(proxied)  # after release: no effect
    assert lim.preauth_connections == 1
    lim.release(peer)
    lim.release(peer)
    assert (lim.total_connections, lim.preauth_connections, lim.source_count("127.0.0.1")) == (0, 0, 0)


async def test_nb_lim_04_no_global_exemption_across_listeners() -> None:
    lim = ConnectionLimiter(max_per_ip=2, clock=FakeClock())
    # Pure API: exemption is a per-admit decision of the connection's own listener.
    a = [_ticket(lim.admit("127.0.0.1", exempt=True, listener="proxy")) for _ in range(5)]
    b = [_ticket(lim.admit("127.0.0.1", listener="direct")) for _ in range(2)]
    assert lim.admit("127.0.0.1", listener="direct") == "max_per_ip"
    for t in a + b:
        lim.release(t)
    # Transports: a loopback ws proxy listener (trusted 127.0.0.1/32) and a direct tcp listener share the pool.
    shared = ConnectionLimiter(max_per_ip=2, max_preauth=64, max_total=64)
    proxy_opts = TransportOptions(proxy=ProxySettings(trusted=("127.0.0.1/32",), secret=SECRET))
    h = _Handler()
    proxy = WsServerTransport(Endpoint.parse("ws://127.0.0.1:0/qgw"), proxy_opts, h, limiter=shared)
    direct = TcpServerTransport(Endpoint.parse("tcp://127.0.0.1:0"), TransportOptions(), h, limiter=shared)
    await proxy.start()
    await direct.start()
    socks: list[socket.socket] = []
    try:
        pport = int(proxy.bound_address.rsplit(":", 1)[1].split("/")[0])
        dport = int(direct.bound_address.rsplit(":", 1)[1])
        for _ in range(4):
            socks.append(socket.create_connection(("127.0.0.1", pport)))
        await _wait_until(lambda: proxy.session_count == 4)
        for _ in range(3):
            socks.append(socket.create_connection(("127.0.0.1", dport)))
        await _wait_until(lambda: shared.rejected_counts.get("max_per_ip", 0) == 1)
        assert direct.session_count == 2 and proxy.session_count == 4
        assert shared.source_count("127.0.0.1") == 2
    finally:
        for s in socks:
            s.close()
        await proxy.stop(0.2)
        await direct.stop(0.2)
    await _wait_until(lambda: shared.total_connections == 0)


def test_nb_lim_05_ipv6_slash64_buckets_without_touching_exact_matching() -> None:
    lim = ConnectionLimiter(max_per_ip=8, ipv6_prefix_bucket=True, clock=FakeClock())
    tickets = [_ticket(lim.admit(f"2001:db8:1:2::{i + 1:x}")) for i in range(8)]
    assert {t.counted_key for t in tickets} == {"2001:db8:1:2::/64"}
    assert lim.admit("2001:db8:1:2:ffff::9") == "max_per_ip"
    assert isinstance(lim.admit("2001:db8:1:3::1"), AdmissionTicket)  # another /64
    assert lim.bucket("::ffff:203.0.113.7") == "203.0.113.7"
    assert lim.bucket("::1") == "::1"
    assert lim.bucket("unix:pid=42") == "unix:pid=42"
    assert lim.bucket(lim.bucket("2001:db8::5")) == "2001:db8::/64"  # idempotent
    # Bans are per bucket.
    _ban(lim, "2001:db8:9::1")
    assert lim.is_banned("2001:db8:9::ffff")
    # allowed_ips-style matching still sees the full 128-bit address.
    exact = parse_cidrs(["2001:db8:1:2::5/128"])
    assert ip_in_cidrs("2001:db8:1:2::5", exact) and not ip_in_cidrs("2001:db8:1:2::6", exact)
    plain = ConnectionLimiter(clock=FakeClock())
    assert plain.bucket("2001:db8:1:2::5") == "2001:db8:1:2::5"


def test_nb_lim_06_state_tables_bounded_under_forged_sources() -> None:
    clock = FakeClock()
    lim = ConnectionLimiter(clock=clock, max_tracked_sources=16384)
    for i in range(100_000):
        lim.record_auth_failure(f"10.{i >> 16 & 255}.{i >> 8 & 255}.{i & 255}")
    assert lim.tracked_failures <= 16384
    banning = ConnectionLimiter(clock=clock, ban_max_failures=1, max_tracked_sources=16384)
    for i in range(100_000):
        assert banning.record_auth_failure(f"2001:db8::{i:x}") is True
    assert banning.tracked_bans <= 16384 and banning.tracked_failures <= 16384
    assert banning.is_banned("2001:db8::1869f")  # most recent ban kept


def test_nb_lim_07_ban_window_and_expiry() -> None:
    clock = FakeClock()
    lim = ConnectionLimiter(clock=clock, ban_max_failures=5, ban_window_s=60.0, ban_duration_s=300.0)
    for _ in range(4):
        assert lim.record_auth_failure("198.51.100.1") is False
        clock.advance(20.0)  # failures spread beyond the 60 s window never accumulate to 5
    assert not lim.is_banned("198.51.100.1")
    for _ in range(4):
        assert lim.record_auth_failure("198.51.100.2") is False
    assert lim.record_auth_failure("198.51.100.2") is True
    assert lim.admit("198.51.100.2") == "banned"
    clock.advance(299.0)
    assert lim.admit("198.51.100.2") == "banned"
    clock.advance(1.0)
    assert isinstance(lim.admit("198.51.100.2"), AdmissionTicket)


def test_nb_lim_08_legacy_api_matches_trn_07() -> None:
    clock = FakeClock()
    lim = ConnectionLimiter(max_total=3, max_preauth=2, max_per_ip=2, ban_max_failures=2, clock=clock)
    assert lim.try_accept("10.0.0.1") == (True, "")
    assert lim.try_accept("10.0.0.1") == (True, "")
    assert lim.try_accept("10.0.0.2") == (False, "max_preauth")
    lim.mark_authenticated()
    assert lim.try_accept("10.0.0.1") == (False, "max_per_ip")
    assert lim.try_accept("10.0.0.2") == (True, "")
    assert lim.try_accept("10.0.0.3") == (False, "max_total")
    lim.release("10.0.0.1", was_authenticated=True)
    lim.release("10.0.0.2", was_authenticated=False)
    assert (lim.total_connections, lim.preauth_connections) == (1, 1)
    lim.record_auth_failure("10.0.0.9")
    assert lim.record_auth_failure("10.0.0.9") is True
    assert lim.try_accept("10.0.0.9") == (False, "banned")
    assert lim.rejected_counts == {"max_preauth": 1, "max_per_ip": 1, "max_total": 1, "banned": 1}


def test_nb_lim_09_admission_switch() -> None:
    lim = ConnectionLimiter(clock=FakeClock())
    lim.admission_open = False
    assert lim.admit("127.0.0.1") == "admission_closed"
    assert lim.admit("127.0.0.1", exempt=True, listener="l") == "admission_closed"
    assert lim.try_accept("127.0.0.1") == (False, "admission_closed")
    assert lim.rejected_counts == {"admission_closed": 3}
    assert lim.total_connections == 0 and lim.tracked_failures == 0 and not lim.is_banned("127.0.0.1")
    lim.admission_open = True
    assert isinstance(lim.admit("127.0.0.1"), AdmissionTicket)


def test_nb_lim_10_per_listener_preauth_cap() -> None:
    lim = ConnectionLimiter(
        max_total=256, max_preauth=32, max_per_ip=256, max_preauth_per_listener=16, clock=FakeClock()
    )
    a = [_ticket(lim.admit(f"10.0.0.{i}", listener="proxy")) for i in range(16)]
    assert lim.admit("10.0.1.1", listener="proxy") == "max_preauth_listener"
    b = [_ticket(lim.admit(f"10.0.2.{i}", listener="tls")) for i in range(16)]
    assert lim.admit("10.0.3.1", listener="other") == "max_preauth"  # pool cap independent of listener cap
    lim.mark_authenticated(a[0])
    assert lim.preauth_for_listener("proxy") == 15
    assert isinstance(lim.admit("10.0.1.1", listener="proxy"), AdmissionTicket)
    lim.release(b[0])
    assert lim.preauth_for_listener("tls") == 15
    assert lim.rejected_counts == {"max_preauth_listener": 1, "max_preauth": 1}


def test_nb_lim_11_insert_cleanup_work_is_bounded() -> None:
    clock = FakeClock()
    lim = ConnectionLimiter(clock=clock, ban_max_failures=5, ban_window_s=60.0, max_tracked_sources=16384)
    for i in range(16384):
        lim.record_auth_failure(f"10.{i >> 16 & 255}.{i >> 8 & 255}.{i & 255}")
    assert lim.tracked_failures == 16384 and lim.purged_total == 0
    clock.advance(61.0)  # every tracked failure is now expired
    before = lim.purged_total
    lim.record_auth_failure("192.0.2.1")
    assert lim.purged_total - before == 64
    assert lim.tracked_failures == 16384 - 64 + 1
    before = lim.purged_total
    assert lim.tick() == 1024
    assert lim.tick() == 0  # at most once per second
    clock.advance(1.0)
    assert lim.tick() == 1024
    assert lim.purged_total - before == 2048
