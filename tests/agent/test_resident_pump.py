# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for resident-mode building blocks (Issue #4 + #5, dispatch_mode="resident").

Covers the generation lease, FrameDecoder, the non-blocking TCP transport and resident config validation.
"""

import socket
import sys
import unittest

from qmt_agent.codec import encode_envelope
from qmt_agent.compat import mono, now_us
from qmt_agent.config import AgentConfig, AgentConfigError, REMOVED_IGNORED_KEYS
from qmt_agent.constants import PROTOCOL_VERSION
from qmt_agent.framing import FrameDecoder, FrameError, TransportClosed, encode_frame
from qmt_agent.lease import claim_lease, lease_state, revoke_lease

TOKEN = "resident_pump_secret_token_at_least_32_chars"
ACCOUNTS = [
    {"broker_account_id": "8880001", "account_type": "STOCK"},
    {"broker_account_id": "8880002", "account_type": "CREDIT"},
]
LINK_EPOCH = 7


def _cfg(agent_id, gateway_url="tcp://127.0.0.1:9", **overrides):
    base = {
        "agent_id": agent_id,
        "provider": "htsc",
        "gateway_url": gateway_url,
        "auth_token": TOKEN,
        "accounts": [dict(a) for a in ACCOUNTS],
        "codecs": ["json"],
        "dispatch_mode": "resident",
        "resident_blocking": False,
        "trade_callback_mode": "hybrid",
        "io_timeout_s": 0.5,
        "log_console_level": "OFF",
        "quote_poll_interval_s": 0.01,
        "reconnect": {"base_s": 0.05, "cap_s": 0.2, "stable_reset_s": 2.0},
    }
    base.update(overrides)
    return base


def _rpc_env(req_id, method, params=None, sid=LINK_EPOCH):
    return {
        "v": PROTOCOL_VERSION,
        "t": "rpc_req",
        "id": req_id,
        "sid": sid,
        "m": method,
        "ts_us": now_us(),
        "p": params if params is not None else {},
    }


class _Listener(object):
    """Loopback TCP listener for transport tests."""

    def __init__(self):
        self.srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if sys.platform != "win32":
            self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("127.0.0.1", 0))
        self.srv.listen(8)
        self.port = self.srv.getsockname()[1]
        self.conn = None

    def accept(self, timeout_s=2.0):
        self.srv.settimeout(timeout_s)
        self.conn, _addr = self.srv.accept()
        return self.conn

    def close(self):
        for s in (self.conn, self.srv):
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass


class TestResidentPump(unittest.TestCase):
    # ---- Generation lease ----

    def test_revoke_lease_is_monotonic(self):
        g1 = claim_lease("res-mono")
        revoke_lease("res-mono")
        g2 = claim_lease("res-mono")
        self.assertEqual(g2, g1 + 1)
        revoke_lease("res-mono", up_to_gen=g1)
        self.assertEqual(lease_state("res-mono"), (g2, g1))

    # ---- FrameDecoder & non-blocking transport ----

    def test_frame_decoder_partial_header_body_and_limits(self):
        payload = encode_envelope(_rpc_env(1, "sys.ping"))
        framed = encode_frame(payload)
        dec = FrameDecoder(1024)
        for i in range(3):
            dec.feed(framed[i:i + 1])
            self.assertIsNone(dec.pop_frame())
            self.assertTrue(dec.has_partial())
        dec.feed(framed[3:10])
        self.assertIsNone(dec.pop_frame())
        dec.feed(framed[10:] + framed)
        self.assertEqual(dec.pop_frame(), payload)
        self.assertEqual(dec.pop_frame(), payload)
        self.assertIsNone(dec.pop_frame())
        self.assertFalse(dec.has_partial())
        self.assertIsNone(dec.partial_since)

        big = b"{" + b" " * 2000 + b"}"
        dec2 = FrameDecoder(64)
        dec2.feed(encode_frame(b"{}") + encode_frame(big))
        self.assertEqual(dec2.pop_frame(), b"{}")
        dec2.set_max_frame_bytes(4096)
        self.assertEqual(dec2.pop_frame(), big)
        dec3 = FrameDecoder(16)
        dec3.feed(b"\x00\x00\x00\x00")
        with self.assertRaises(FrameError):
            dec3.pop_frame()
        dec4 = FrameDecoder(16)
        dec4.feed(b"\x00\x00\x01\x00")
        with self.assertRaises(FrameError):
            dec4.pop_frame()

    def test_transport_recv_some_and_send_nonblocking_on_real_socket(self):
        from qmt_agent.transport_tcp import SyncTcpTransport

        gw = _Listener()
        self.addCleanup(gw.close)
        tr = SyncTcpTransport("127.0.0.1", gw.port, io_timeout_s=0.5)
        tr.connect(timeout_s=1.0)
        try:
            peer = gw.accept()
            peer.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
            t0 = mono()
            self.assertIsNone(tr.recv_some(0.05))
            self.assertGreaterEqual(mono() - t0, 0.04)
            self.assertIsNone(tr.recv_some(0.0))
            peer.sendall(b"abc")
            deadline = mono() + 1.0
            got = None
            while got is None and mono() < deadline:
                got = tr.recv_some(0.05)
            self.assertEqual(got, b"abc")
            # Kernel send buffer full (peer never reads): send_nonblocking returns 0 instead of raising
            chunk = b"x" * 65536
            zero_seen = False
            for _i in range(4096):
                if tr.send_nonblocking(chunk) == 0:
                    zero_seen = True
                    break
            self.assertTrue(zero_seen)
            peer.close()
            gw.conn = None
            with self.assertRaises(TransportClosed):
                deadline = mono() + 2.0
                while mono() < deadline:
                    tr.recv_some(0.05)
        finally:
            tr.close("test_done")
        with self.assertRaises(TransportClosed):
            tr.recv_some(0.0)
        with self.assertRaises(TransportClosed):
            tr.send_nonblocking(b"x")

    def test_winsock_raw_errno_is_transient(self):
        from qmt_agent.transport_tcp import SyncTcpTransport

        class _RawErrSock(object):
            def __init__(self, exc):
                self.exc = exc

            def settimeout(self, t):
                pass

            def recv(self, n):
                raise self.exc

            def send(self, data):
                raise self.exc

            def shutdown(self, how):
                pass

            def close(self):
                pass

        wsa = OSError(0, "WSAEWOULDBLOCK")
        wsa.winerror = 10035
        for exc in (OSError(10035, "WSAEWOULDBLOCK"), OSError(10004, "WSAEINTR"), wsa):
            tr = SyncTcpTransport("127.0.0.1", 1)
            tr._sock = _RawErrSock(exc)
            self.assertIsNone(tr.recv_some(0.0))
            self.assertEqual(tr.send_nonblocking(b"x"), 0)
            tr.close("done")
        tr = SyncTcpTransport("127.0.0.1", 1)
        tr._sock = _RawErrSock(OSError(10054, "WSAECONNRESET"))
        with self.assertRaises(TransportClosed):
            tr.recv_some(0.0)
        tr.close("done")

    # ---- Config ----

    def test_config_resident_defaults_and_validation(self):
        from collections import UserString
        import qmt_agent
        from qmt_agent.backend import RealQmtBackend
        from qmt_agent.resolver import ApiResolver

        base = _cfg("res-cfg")
        for k in ("dispatch_mode", "resident_blocking", "trade_callback_mode"):
            base.pop(k)
        cfg = AgentConfig(base)
        self.assertEqual(cfg.dispatch_mode, "resident")
        self.assertTrue(cfg.resident_blocking)
        self.assertEqual(cfg.trade_callback_mode, "hybrid")
        self.assertEqual(cfg.ignored_keys, ())

        # Explicit "resident" stays accepted for existing templates/configs.
        self.assertEqual(AgentConfig(dict(base, dispatch_mode="resident")).dispatch_mode, "resident")

        # Legacy dispatch modes fail closed with migration message.
        for legacy in ("bridge", "direct"):
            with self.assertRaisesRegex(AgentConfigError, "removed"):
                AgentConfig(dict(base, dispatch_mode=legacy))
        for bad in (None, 123, "threaded", UserString("resident"), UserString("bridge")):
            with self.assertRaisesRegex(AgentConfigError, "must be 'resident'"):
                AgentConfig(dict(base, dispatch_mode=bad))

        # Removed keys are accepted without value validation and recorded in ignored_keys.
        dl_cfg = AgentConfig(dict(base, download_thread="worker"))
        self.assertIn("download_thread", dl_cfg.ignored_keys)

        legacy_keys = {
            "subscribe_thread": "any",
            "gil_switch_interval_s": 0.0005,
            "bridge_timer_period": "1nSecond",
            "bridge_drain_budget_ms": 20,
            "bridge_pump_symbols": ["600000.SH"],
            "download_thread": "worker",
            "dispatch_hang_ms": 10000,
        }
        full_cfg = AgentConfig(dict(base, resident_blocking=False, trade_pull_mode="off", **legacy_keys))
        self.assertEqual(full_cfg.ignored_keys, REMOVED_IGNORED_KEYS)

        class _NoopCtx(object):
            def set_account(self, _a):
                pass

            def set_auto_trade_callback(self, _e):
                pass

        ctx = _NoopCtx()
        rt = qmt_agent.AgentRuntime(full_cfg, RealQmtBackend(ctx, ApiResolver(ctx, {}), {}, full_cfg))
        rt.start()
        try:
            recs, _nxt, _drp = rt.snapshot_logs(since_seq=0, min_level="WARNING", limit=50)
            warn_lines = [r[4] for r in recs if r[2] == "WARNING" and "ignored removed config keys" in r[4]]
            self.assertEqual(len(warn_lines), 1)
            for key in REMOVED_IGNORED_KEYS:
                self.assertIn(key, warn_lines[0])
        finally:
            rt.stop_sync()

        with self.assertRaisesRegex(AgentConfigError, "removed"):
            AgentConfig(dict(base, gateway_url="zmq+tcp://127.0.0.1:7101"))
        with self.assertRaises(AgentConfigError):
            AgentConfig(dict(base, pump_interval_s=0))


if __name__ == "__main__":
    unittest.main()
