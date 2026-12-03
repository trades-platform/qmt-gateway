# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for the npipe:// agent transport and gateway_fallback_urls failover (T-NP-*).

Linux runs every state machine against tests/agent/fake_npfs.py (CPython 3.6 _winapi quirks, UAF / handle-leak
sentinels, fault injection); Windows additionally drives the real ``_winapi`` backend against a kernel pipe.
"""

import gc
import os
import socket
import sys
import threading
import time
import unittest
from unittest import mock

import qmt_agent
from qmt_agent import link as qmt_link
from qmt_agent import transport_npipe
from qmt_agent.codec import decode_envelope, encode_envelope
from qmt_agent.compat import mono, now_us, parse_gateway_endpoint, parse_gateway_url
from qmt_agent.config import AgentConfig, AgentConfigError
from qmt_agent.constants import E_AUTH_FAILED, PROTOCOL_VERSION
from qmt_agent.framing import ConnectError, FrameDecoder, TransportClosed, encode_frame
from qmt_agent.link import Conn, GatewayFailover
from qmt_agent.mock_backend import MockQmtBackend
from qmt_agent.transport_npipe import SyncNamedPipeTransport, set_default_pipe_io
from tests.agent.fake_npfs import FakeAgentPipeIo, FakeNpfs, FakePipeServer
from tests.agent.npipe_cases import NPIPE_URI_ACCEPT, NPIPE_URI_REJECT

TOKEN = "npipe_agent_secret_token_at_least_32_chars"
ACCOUNTS = [{"broker_account_id": "8880001", "account_type": "STOCK"}]


def _cfg(agent_id, url, **overrides):
    base = {
        "agent_id": agent_id,
        "provider": "htsc",
        "gateway_url": url,
        "auth_token": TOKEN,
        "accounts": [dict(a) for a in ACCOUNTS],
        "codecs": ["json"],
        "dispatch_mode": "resident",
        "resident_blocking": False,
        "io_timeout_s": 0.5,
        "log_console_level": "OFF",
        "reconnect": {"base_s": 0.02, "cap_s": 0.1, "stable_reset_s": 2.0},
    }
    base.update(overrides)
    return base


def _ack_env():
    return {
        "v": PROTOCOL_VERSION,
        "t": "register_ack",
        "id": 1,
        "ts_us": now_us(),
        "p": {
            "session_id": "s-np",
            "link_epoch": 3,
            "instance_gen": 1,
            "codec": "json",
            "last_aseq": 0,
            "hb_interval_ms": 1000,
            "hb_timeout_ms": 5000,
            "max_frame_bytes": 33554432,
            "server_us": now_us(),
            "node_id": "1",
        },
    }


def _auth_fail_env(code=E_AUTH_FAILED):
    return {"v": PROTOCOL_VERSION, "t": "auth_fail", "ts_us": now_us(), "e": {"code": code, "msg": "nope"}}


def _dead_tcp_url():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return "tcp://127.0.0.1:%d" % port


def _unique(prefix):
    return "%s-%d-%d" % (prefix, os.getpid(), int(time.time() * 1000000) % 1000000000)


def _probe_source():
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    with open(os.path.join(repo_root, "tools", "qmt_probe", "probe_resident_init.py"), "r", encoding="utf-8") as fh:
        return fh.read()


class _NpipeTestBase(unittest.TestCase):
    def setUp(self):
        self.npfs = FakeNpfs(buffer_bytes=65536)
        self._servers = []
        self._transports = []
        self._prev_factory = set_default_pipe_io(None)
        self._graveyard_len = len(transport_npipe._GRAVEYARD)

    def tearDown(self):
        reg = getattr(sys, "_qgw_agents", None)
        if isinstance(reg, dict):
            for aid in list(reg.keys()):
                rt = reg.pop(aid, None)
                if rt is not None:
                    rt.stop_sync("test_cleanup", timeout_s=2.0)
        for t in self._transports:
            t.close("teardown")
        for srv in self._servers:
            srv.close()
        set_default_pipe_io(self._prev_factory)
        gc.collect()
        self.npfs.assert_clean()
        self.assertEqual(len(transport_npipe._GRAVEYARD), self._graveyard_len)

    def server(self, name, **kw):
        srv = FakePipeServer(self.npfs, name, **kw)
        self._servers.append(srv)
        return srv

    def client(self, name, pid=1234, **kw):
        kw.setdefault("io_timeout_s", 1.0)
        t = SyncNamedPipeTransport(name, pipe_io=FakeAgentPipeIo(self.npfs, pid=pid), **kw)
        self._transports.append(t)
        return t


class TestNpipeUriAndConfig(unittest.TestCase):
    def test_np01_uri_accept_reject_table(self):
        for url, name in NPIPE_URI_ACCEPT:
            self.assertEqual(parse_gateway_endpoint(url), ("npipe", ".", 0, name), url)
            self.assertEqual(parse_gateway_url(url), ("npipe", ".", 0), url)
        for url in NPIPE_URI_REJECT:
            with self.assertRaises(ValueError, msg=url):
                parse_gateway_endpoint(url)
        self.assertEqual(parse_gateway_endpoint("tcp://127.0.0.1:7101"), ("tcp", "127.0.0.1", 7101, None))

    def test_config_npipe_resident_and_fallback_validation(self):
        cfg = AgentConfig(_cfg("np-cfg", "npipe://./pipe/qgw"))
        self.assertEqual((cfg.scheme, cfg.pipe_name, cfg.gateway_fallback_urls), ("npipe", "qgw", []))
        cfg2 = AgentConfig(
            _cfg("np-cfg2", "tcp://127.0.0.1:7101", gateway_fallback_urls=[" npipe://./pipe/qgw ", "tcp://10.0.0.2:7101"])
        )
        self.assertEqual(cfg2.gateway_fallback_urls, ["npipe://./pipe/qgw", "tcp://10.0.0.2:7101"])
        self.assertEqual([c[1] for c in cfg2.gateway_candidates], ["tcp", "npipe", "tcp"])
        self.assertEqual(cfg2.gateway_candidates[1][4], "qgw")
        bad = (
            {"gateway_fallback_urls": "npipe://./pipe/qgw"},
            {"gateway_fallback_urls": [""]},
            {"gateway_fallback_urls": [123]},
            {"gateway_fallback_urls": ["npipe://host/pipe/qgw"]},
            {"gateway_fallback_urls": ["tcp://127.0.0.1:7101"]},
            {"gateway_fallback_urls": ["npipe://./pipe/a", "npipe://./pipe/a"]},
            {"gateway_fallback_urls": ["npipe://./pipe/Qgw", "npipe://./pipe/qGW"]},
            {"gateway_fallback_urls": ["TCP://127.0.0.1:7101"]},
            {"gateway_fallback_urls": ["tcp://LOCALHOST:7102", "tcp://localhost:7102"]},
            {"gateway_fallback_urls": ["npipe://./pipe/x%d" % i for i in range(9)]},
            {"gateway_fallback_urls": ["zmq+tcp://127.0.0.1:7111"]},
        )
        for ov in bad:
            with self.assertRaises(AgentConfigError, msg=repr(ov)):
                AgentConfig(_cfg("np-bad", "tcp://127.0.0.1:7101", **ov))
        with self.assertRaises(AgentConfigError):
            AgentConfig(_cfg("np-bad2", "npipe://./pipe/qgw/x"))
        # Pipe names are case-insensitive in the Windows namespace: QGW and qgw are the same endpoint.
        with self.assertRaises(AgentConfigError):
            AgentConfig(_cfg("np-bad3", "npipe://./pipe/QGW", gateway_fallback_urls=["npipe://./pipe/qgw"]))

    def test_gateway_failover_state_machine(self):
        cands = [("tcp://a:1", "tcp", "a", 1, None), ("npipe://./pipe/q", "npipe", ".", 0, "q")]
        single = GatewayFailover(cands[:1])
        for _ in range(10):
            self.assertIsNone(single.on_failure("x"))
        fo = GatewayFailover(cands)
        self.assertIsNone(fo.on_failure("c1"))
        self.assertIsNone(fo.on_failure("c2"))
        fo.on_reachable()
        self.assertIsNone(fo.on_failure("c1"))
        self.assertIsNone(fo.on_failure("c2"))
        self.assertFalse(fo.fresh_switch())
        self.assertEqual(fo.on_failure("c3"), ("tcp://a:1", "npipe://./pipe/q"))
        self.assertEqual((fo.current_url(), fo.failovers), ("npipe://./pipe/q", 1))
        self.assertTrue(fo.fresh_switch())
        for i in range(2):
            self.assertIsNone(fo.on_failure("n%d" % i))
        self.assertEqual(fo.on_failure("n2"), ("npipe://./pipe/q", "tcp://a:1"))
        # Wrapped around: every candidate failed during this outage, so the switch is no longer "fresh".
        self.assertFalse(fo.fresh_switch())
        fo.on_reachable()
        for i in range(3):
            fo.on_failure("r%d" % i)
        self.assertTrue(fo.fresh_switch())


class TestSyncNamedPipeTransport(_NpipeTestBase):
    def test_np02_resident_roundtrip_with_forced_pending(self):
        name = _unique("np02")
        srv = self.server(name)
        self.npfs.force_pending = True
        t = self.client(name)
        t.connect(1.0)
        conn = srv.accept()
        framed = encode_frame(b"register")
        sent = 0
        deadline = mono() + 2.0
        while sent < len(framed) and mono() < deadline:
            sent += t.send_nonblocking(memoryview(framed)[sent:])
        self.assertEqual(conn.recv_frame(), b"register")
        conn.send_frame(b"register_ack")
        dec = FrameDecoder(1 << 20)
        got = None
        while got is None and mono() < deadline:
            chunk = t.recv_some(0.05, 65536)
            if chunk:
                dec.feed(chunk)
            got = dec.pop_frame()
        self.assertEqual(got, b"register_ack")
        # A poll with nothing to read leaves exactly one read pending; the next wait reuses it (I4).
        self.assertIsNone(t.recv_some(0.0))
        self.assertIsNotNone(t._rx_op)
        conn.send_frame(b"next")
        chunk = t.recv_some(1.0)
        self.assertEqual(chunk, encode_frame(b"next"))

    def test_np03_half_packets_and_32mib_frames_both_directions(self):
        name = _unique("np03")
        self.npfs = FakeNpfs(buffer_bytes=4096)
        srv = self.server(name)
        self.npfs.force_pending = True
        self.npfs.max_read_chunk = 7
        t = self.client(name, max_frame_bytes=40 << 20, io_timeout_s=5.0)
        t.connect(1.0)
        conn = srv.accept()
        for i in range(20):
            conn.send_frame(b"frame-%03d" % i)
            self.assertEqual(t.recv_frame(), b"frame-%03d" % i)
        self.npfs.max_read_chunk = None
        big = os.urandom(1 << 16) * 512  # 32 MiB
        errs = []

        def _writer():
            try:
                t.send_frame(big)
            except Exception as exc:
                errs.append(exc)

        th = threading.Thread(target=_writer, name="np03-writer")
        th.start()
        got = conn.recv_frame(timeout_s=60.0)
        th.join(10.0)
        self.assertEqual(errs, [])
        self.assertTrue(got == big)
        out = {}

        def _reader():
            out["f"] = t.recv_frame()

        th2 = threading.Thread(target=_reader, name="np03-reader")
        th2.start()
        conn.send_frame(big, timeout_s=60.0)
        th2.join(30.0)
        self.assertTrue(out.get("f") == big)

    def test_np04_pipe_busy_sixteen_concurrent_connects_backlog_one(self):
        name = _unique("np04")
        srv = self.server(name, backlog=1)
        results = []
        lock = threading.Lock()

        def _connect(i):
            t = SyncNamedPipeTransport(name, io_timeout_s=1.0, pipe_io=FakeAgentPipeIo(self.npfs, pid=100 + i))
            with lock:
                self._transports.append(t)
            try:
                t.connect(3.0)
                res = "ok"
            except ConnectError as exc:
                res = str(exc)
            with lock:
                results.append(res)

        threads = [threading.Thread(target=_connect, args=(i,), name="np04-%d" % i) for i in range(16)]
        t0 = mono()
        for th in threads:
            th.start()
        conns = [srv.accept(timeout_s=3.0) for _ in range(16)]
        for th in threads:
            th.join(5.0)
        self.assertEqual(results, ["ok"] * 16)
        self.assertLess(mono() - t0, 3.0)
        self.assertEqual(len(conns), 16)

    def test_np05_cross_thread_close_unblocks_pending_recv(self):
        name = _unique("np05")
        srv = self.server(name)
        t = self.client(name)
        t.connect(1.0)
        srv.accept()
        res = {}

        def _reader():
            try:
                while True:
                    t.recv_some(10.0)
            except TransportClosed as exc:
                res["exc"] = str(exc)
                res["at"] = mono()

        th = threading.Thread(target=_reader, name="np05-reader")
        th.start()
        time.sleep(0.05)
        self.assertIsNotNone(t._rx_op)
        t0 = mono()
        t.close("pump_stop")
        th.join(2.0)
        self.assertFalse(th.is_alive())
        self.assertEqual(res["exc"], "pump_stop")
        # Typically well under 1ms; generous bound against loaded CI schedulers.
        self.assertLess(res["at"] - t0, 0.25)
        self.assertIsNone(t._h)
        self.assertEqual(self.npfs.open_handles(owner="agent"), [])

    def test_close_with_pending_write_and_send_timeout(self):
        name = _unique("np-tx")
        self.npfs = FakeNpfs(buffer_bytes=4096)
        srv = self.server(name)
        t = self.client(name, io_timeout_s=0.2)
        t.connect(1.0)
        srv.accept()
        payload = memoryview(b"x" * 65536)
        self.assertEqual(t.send_nonblocking(payload), 65536)
        self.assertIsNotNone(t._tx_op)
        self.assertEqual(t.send_nonblocking(payload), 0)
        deadline = mono() + 2.0
        with self.assertRaises(TransportClosed) as ctx:
            while mono() < deadline:
                t.send_nonblocking(payload)
                time.sleep(0.01)
        self.assertEqual(str(ctx.exception), "send_timeout")
        self.assertTrue(t.is_closed())
        self.assertEqual(self.npfs.open_handles(owner="agent"), [])

    def test_send_frame_returns_only_after_last_chunk_so_close_cannot_truncate(self):
        name = _unique("np-sendall")
        self.npfs = FakeNpfs(buffer_bytes=4096)
        srv = self.server(name)
        t = self.client(name, io_timeout_s=2.0)
        t.connect(1.0)
        conn = srv.accept()
        payload = os.urandom(8192)
        got = {}

        def _slow_reader():
            time.sleep(0.1)
            got["frame"] = conn.recv_frame(timeout_s=3.0)

        th = threading.Thread(target=_slow_reader, name="np-sendall-reader")
        th.start()
        t.send_frame(payload)
        self.assertIsNone(t._tx_op)
        t.close("bye")
        th.join(5.0)
        self.assertEqual(got.get("frame"), payload)

    def test_send_frame_to_stalled_peer_raises_send_timeout(self):
        name = _unique("np-stall")
        self.npfs = FakeNpfs(buffer_bytes=4096)
        srv = self.server(name)
        t = self.client(name, io_timeout_s=0.2)
        t.connect(1.0)
        srv.accept()
        t0 = mono()
        with self.assertRaises(TransportClosed) as ctx:
            t.send_frame(b"x" * 10000)
        self.assertEqual(str(ctx.exception), "send_timeout")
        self.assertLess(mono() - t0, 2.0)
        self.assertTrue(t.is_closed())

    def test_recv_some_never_exceeds_max_bytes_of_reused_pending_read(self):
        name = _unique("np-maxb")
        srv = self.server(name)
        t = self.client(name)
        t.connect(1.0)
        conn = srv.accept()
        self.assertIsNone(t.recv_some(0.0, 65536))
        self.assertIsNotNone(t._rx_op)
        data = bytes(bytearray(range(100)))
        conn.send(data)
        self.assertEqual(t.recv_some(1.0, 16), data[:16])
        self.assertEqual(t.recv_some(0.0, 30), data[16:46])
        self.assertIsNone(t._rx_op)
        self.assertEqual(t.recv_some(0.0, 65536), data[46:])

    def test_graveyard_parks_op_whose_cancel_never_completes(self):
        name = _unique("np-grave")
        srv = self.server(name)
        io = FakeAgentPipeIo(self.npfs)
        t = SyncNamedPipeTransport(name, io_timeout_s=1.0, pipe_io=io)
        t.connect(1.0)
        srv.accept()
        self.assertIsNone(t.recv_some(0.0))
        h = t._h
        self.npfs.cancel_stuck = True
        with mock.patch.object(transport_npipe, "REAP_WAIT_MS", 30):
            t.close("stop")
        self.assertEqual(len(transport_npipe._GRAVEYARD), self._graveyard_len + 1)
        op, parked_h = transport_npipe._GRAVEYARD[-1]
        self.assertEqual(parked_h, h)
        gc.collect()
        self.assertEqual(self.npfs.violations, [])
        self.assertEqual(len(self.npfs.open_handles(owner="agent")), 1)
        # Clean up the deliberately leaked pair so the shared teardown checks stay strict.
        self.assertEqual(self.npfs.release_stuck(), 1)
        self.assertTrue(io.wait(op, 100))
        io.result(op)
        io.close(parked_h)
        del transport_npipe._GRAVEYARD[-1]

    def test_np06_broken_pipe_mid_frame_is_eof(self):
        name = _unique("np06")
        srv = self.server(name)
        t = self.client(name)
        t.connect(1.0)
        conn = srv.accept()
        conn.send(encode_frame(b"0123456789")[:7])
        conn.close()
        with self.assertRaises(TransportClosed) as ctx:
            t.recv_frame()
        self.assertEqual(str(ctx.exception), "eof")
        self.assertTrue(t.is_closed())

    def test_server_disconnect_is_eof_for_send_and_recv(self):
        name = _unique("np-disc")
        srv = self.server(name)
        t = self.client(name)
        t.connect(1.0)
        conn = srv.accept()
        conn.send_frame(b"lost")
        conn.disconnect()
        with self.assertRaises(TransportClosed) as ctx:
            t.recv_some(0.5)
        self.assertEqual(str(ctx.exception), "eof")

    def test_np13_spurious_abort_reissues_read(self):
        name = _unique("np13")
        srv = self.server(name)
        t = self.client(name)
        t.connect(1.0)
        conn = srv.accept()
        self.npfs.spurious_abort = 1
        self.assertIsNone(t.recv_some(0.2))
        self.assertFalse(t.is_closed())
        conn.send_frame(b"after-abort")
        self.assertEqual(t.recv_frame(), b"after-abort")

    def test_delayed_completions_keep_stream_order(self):
        name = _unique("np-delay")
        srv = self.server(name)
        self.npfs.delay_completion_ms = 15
        t = self.client(name)
        t.connect(1.0)
        conn = srv.accept()
        for i in range(5):
            t.send_frame(b"d%d" % i)
        for i in range(5):
            self.assertEqual(conn.recv_frame(), b"d%d" % i)
            conn.send_frame(b"r%d" % i)
        for i in range(5):
            self.assertEqual(t.recv_frame(), b"r%d" % i)

    def test_np18_bridge_reader_writer_concurrent_with_close(self):
        name = _unique("np18")
        srv = self.server(name)
        t = self.client(name, max_frame_bytes=1 << 20)
        t.connect(1.0)
        conn = srv.accept()
        errors = []
        counts = {"rx": 0, "tx": 0}

        def _reader():
            try:
                while True:
                    t.recv_frame()
                    counts["rx"] += 1
            except TransportClosed:
                pass
            except Exception as exc:
                errors.append(exc)

        def _writer():
            try:
                while True:
                    t.send_frame(b"w" * 32768)
                    counts["tx"] += 1
            except TransportClosed:
                pass
            except Exception as exc:
                errors.append(exc)

        rd = threading.Thread(target=_reader, name="np18-reader")
        wr = threading.Thread(target=_writer, name="np18-writer")
        rd.start()
        wr.start()
        for i in range(20):
            conn.send_frame(b"r" * 1000)
            conn.recv_frame(timeout_s=2.0)
        t.close("link_lost")
        rd.join(3.0)
        wr.join(3.0)
        self.assertFalse(rd.is_alive() or wr.is_alive())
        self.assertEqual(errors, [])
        self.assertGreater(counts["tx"], 0)
        self.assertIsNone(t._h)

    def test_connect_errors_and_one_shot(self):
        t = self.client("np-missing-%d" % os.getpid())
        with self.assertRaises(ConnectError) as ctx:
            t.connect(0.2)
        self.assertIn("not listening", str(ctx.exception))
        with self.assertRaises(ConnectError):
            t.connect(0.2)
        name = _unique("np-acl")
        self.server(name)
        self.npfs.deny_access = True
        t2 = self.client(name)
        with self.assertRaises(ConnectError) as ctx2:
            t2.connect(0.2)
        self.assertIn("access denied", str(ctx2.exception))
        self.npfs.deny_access = False
        self.npfs.busy = 10 ** 9
        t3 = self.client(name)
        with self.assertRaises(ConnectError) as ctx3:
            t3.connect(0.15)
        self.assertIn("busy", str(ctx3.exception))
        self.npfs.busy = 0

    @unittest.skipIf(sys.platform == "win32", "default _winapi backend exists on Windows")
    def test_default_backend_requires_windows(self):
        t = SyncNamedPipeTransport("qgw")
        with self.assertRaises(ConnectError) as ctx:
            t.connect(0.1)
        self.assertIn("require Windows", str(ctx.exception))
        self.assertTrue(t.is_closed())


class _ResidentHarness(_NpipeTestBase):
    def setUp(self):
        _NpipeTestBase.setUp(self)
        npfs = self.npfs
        set_default_pipe_io(lambda: FakeAgentPipeIo(npfs, pid=777))
        self._bes = []

    def tearDown(self):
        try:
            _NpipeTestBase.tearDown(self)
        finally:
            for be in self._bes:
                be.stop()

    def boot(self, agent_id, url, **ov):
        be = MockQmtBackend(accounts=[dict(a) for a in ACCOUNTS])
        self._bes.append(be)
        return qmt_agent.boot(None, AgentConfig(_cfg(agent_id, url, **ov)), backend=be)

    def pump_until(self, rt, pred, timeout_s=5.0):
        deadline = mono() + timeout_s
        while mono() < deadline:
            rt.pump_once(0.005)
            if pred():
                return True
        return False


class _EnvReader(object):
    """Non-blocking envelope reader over a FakeServerConn with a persistent frame decoder."""

    def __init__(self, conn):
        self.conn = conn
        self.dec = FrameDecoder(1 << 26)
        self.envs = []

    def poll(self):
        while True:
            chunk = self.conn.recv(1 << 20, 0.005)
            if not chunk:
                break
            self.dec.feed(chunk)
        while True:
            payload = self.dec.pop_frame()
            if payload is None:
                break
            self.envs.append(decode_envelope(payload)[0])
        return self.envs

    def has(self, pred):
        return any(pred(e) for e in self.poll())


def _try_accept(srv, box):
    if not any(op is None or op.st.done for _h, op in srv.listeners):
        return False
    box.append(srv.accept(timeout_s=0.0))
    return True


class TestFailoverResident(_ResidentHarness):
    def test_failover_tcp_to_npipe_after_three_connect_failures(self):
        name = _unique("np-fo")
        srv = self.server(name)
        url = "npipe://./pipe/%s" % name
        rt = self.boot("np-fo", _dead_tcp_url(), gateway_fallback_urls=[url])
        box = []
        self.assertTrue(self.pump_until(rt, lambda: _try_accept(srv, box), timeout_s=15.0))
        conn = box[0]
        self.assertEqual(rt.link.failover.failovers, 1)
        self.assertEqual(rt.link.failover.current_url(), url)
        rd = _EnvReader(conn)
        self.assertTrue(self.pump_until(rt, lambda: rd.has(lambda e: e.get("t") == "register")))
        conn.send(encode_frame(encode_envelope(_ack_env())))
        self.assertTrue(self.pump_until(rt, lambda: rt.link.current is not None and rt.link.current.live))
        is_alert = lambda e: e.get("t") == "alert" and e["p"].get("code") == "TRANSPORT_FAILOVER"  # noqa: E731
        self.assertTrue(self.pump_until(rt, lambda: rd.has(is_alert)))
        alert = [e for e in rd.envs if is_alert(e)][-1]["p"]
        self.assertEqual(alert["level"], "INFO")
        self.assertEqual(alert["data"]["to"], url)
        info = rt.sys_info()
        self.assertEqual((info["gateway_url_active"], info["transport_failovers"]), (url, 1))

    def test_preauth_disconnects_trigger_failover_but_auth_fail_does_not(self):
        name = _unique("np-auth")
        alt = _unique("np-alt")
        srv = self.server(name, backlog=2)
        alt_srv = self.server(alt)
        rt = self.boot("np-auth", "npipe://./pipe/%s" % name, gateway_fallback_urls=["npipe://./pipe/%s" % alt])
        for _ in range(4):
            box = []
            self.assertTrue(self.pump_until(rt, lambda: _try_accept(srv, box)))
            conn = box[0]
            rd = _EnvReader(conn)
            self.assertTrue(self.pump_until(rt, lambda: rd.has(lambda e: e.get("t") == "register")))
            conn.send(encode_frame(encode_envelope(_auth_fail_env())))
            self.assertTrue(self.pump_until(rt, lambda: rt.pump.last_disconnect_reason == "auth_fail"))
            rt.pump.last_disconnect_reason = None
            rt.pump.backoff_until = 0.0
            conn.close()
        self.assertEqual(rt.link.failover.failovers, 0)
        for _ in range(3):
            box = []
            self.assertTrue(self.pump_until(rt, lambda: _try_accept(srv, box)))
            box[0].close()
            self.assertTrue(self.pump_until(rt, lambda: rt.pump.conn is None))
        self.assertTrue(self.pump_until(rt, lambda: rt.link.failover.failovers == 1))
        box = []
        self.assertTrue(self.pump_until(rt, lambda: _try_accept(alt_srv, box)))
        self.assertEqual(rt.link.failover.current_url(), "npipe://./pipe/%s" % alt)


class TestFailoverOutage(_ResidentHarness):
    def test_full_outage_keeps_backoff_growing_and_merges_failover_alerts(self):
        primary = _dead_tcp_url()
        missing = "npipe://./pipe/%s" % _unique("np-gone")
        rt = self.boot("np-outage", primary, gateway_fallback_urls=[missing])
        fo = rt.link.failover
        self.assertTrue(self.pump_until(rt, lambda: fo.failovers >= 4, timeout_s=15.0))
        # Only the first switch (to the untried npipe) resets the backoff; after wrapping around it keeps growing
        # towards reconnect.cap_s instead of cycling attempt 0..2 at the 50ms floor.
        self.assertGreaterEqual(rt.link._backoff.attempt, 6)
        pending = [a for a in rt._pending_alerts if a[0] == "TRANSPORT_FAILOVER"]
        self.assertEqual(len(pending), 1)
        _code, msg, level, data = pending[0]
        self.assertEqual(level, "INFO")
        self.assertEqual((data["initial_from"], data["to"]), (primary, fo.current_url()))
        self.assertEqual(data["switches"], fo.failovers)
        self.assertIn("%d switches while offline" % fo.failovers, msg)

    def test_register_ack_hi_overflow_still_marks_endpoint_reachable(self):
        rt = self.boot("np-ackovf", _dead_tcp_url(), gateway_fallback_urls=["npipe://./pipe/%s" % _unique("np-x")])
        link = rt.link
        link.failover.streak = 2
        closed = []

        class _Transport(object):
            def set_max_frame_bytes(self, n):
                pass

            def close(self, reason):
                closed.append(reason)

        class _FullSched(object):
            def push_hi(self, item, size):
                return False

        conn = Conn(99, _Transport(), _FullSched(), 65536)
        with link.emit_lock:
            link.retx.append((1, "order_update", {}))
        link._handle_register_ack(conn, _ack_env())
        self.assertEqual(closed, ["hi_overflow"])
        self.assertFalse(conn.live)
        # A local RetxBuffer replay overflow is not a transport failure: the ack proved the endpoint reachable.
        self.assertTrue(conn.acked)
        self.assertEqual(link.failover.streak, 0)


class TestFailoverThreaded(_ResidentHarness):
    def _direct_rt(self, agent_id, url, **ov):
        be = MockQmtBackend(accounts=[dict(a) for a in ACCOUNTS])
        self._bes.append(be)
        ov.setdefault("gil_switch_interval_s", None)
        cfg = AgentConfig(_cfg(agent_id, url, dispatch_mode="direct", subscribe_thread="any", **ov))
        rt = qmt_agent.AgentRuntime(cfg, be)
        be.attach_runtime(rt)
        return rt

    def test_direct_mode_handshake_timeout_fails_over_from_silent_gateway(self):
        silent = _unique("np-silent")
        alt = _unique("np-alt")
        self.server(silent, backlog=3)  # accepts at the pipe level but never answers register
        alt_srv = self.server(alt)
        alt_url = "npipe://./pipe/%s" % alt
        rt = self._direct_rt("np-hs", "npipe://./pipe/%s" % silent, gateway_fallback_urls=[alt_url])
        with mock.patch.object(qmt_link, "HANDSHAKE_TIMEOUT_S", 0.2):
            rt.start()
            try:
                conn = alt_srv.accept(timeout_s=20.0)
                self.assertEqual(decode_envelope(conn.recv_frame(timeout_s=3.0))[0]["t"], "register")
                conn.send_frame(encode_envelope(_ack_env()))
                deadline = mono() + 5.0
                while mono() < deadline and not (rt.link.current is not None and rt.link.current.live):
                    time.sleep(0.01)
                self.assertTrue(rt.link.current is not None and rt.link.current.live)
                self.assertEqual((rt.link.failover.current_url(), rt.link.failover.failovers), (alt_url, 1))
            finally:
                rt.stop_sync("test_done", timeout_s=3.0)

    def test_direct_mode_local_stop_during_connect_is_not_a_transport_failure(self):
        name = _unique("np-stopc")
        self.server(name, backlog=1)
        occupant = self.client(name)
        occupant.connect(1.0)  # the only instance is taken: the agent's connect() spins on PIPE_BUSY
        rt = self._direct_rt(
            "np-stopc", "npipe://./pipe/%s" % name, io_timeout_s=3.0, gateway_fallback_urls=[_dead_tcp_url()]
        )
        rt.start()
        try:
            deadline = mono() + 2.0
            while rt.link._active_transport is None and mono() < deadline:
                time.sleep(0.005)
            self.assertIsNotNone(rt.link._active_transport)
            time.sleep(0.1)
        finally:
            rt.stop_sync("test_done", timeout_s=3.0)
        rt.link.link_thread.join(3.0)
        self.assertFalse(rt.link.link_thread.is_alive())
        self.assertEqual(rt.link.failover.streak, 0)
        self.assertEqual([a for a in rt._pending_alerts if a[0] == "TRANSPORT_FAILOVER"], [])

    def test_direct_mode_link_loop_failover_to_npipe(self):
        name = _unique("np-direct")
        srv = self.server(name)
        url = "npipe://./pipe/%s" % name
        be = MockQmtBackend(accounts=[dict(a) for a in ACCOUNTS])
        self._bes.append(be)
        cfg = AgentConfig(_cfg("np-direct", _dead_tcp_url(), dispatch_mode="direct", subscribe_thread="any",
                               gil_switch_interval_s=None, gateway_fallback_urls=[url]))
        rt = qmt_agent.AgentRuntime(cfg, be)
        be.attach_runtime(rt)
        rt.start()
        try:
            conn = srv.accept(timeout_s=15.0)
            frame = decode_envelope(conn.recv_frame(timeout_s=3.0))[0]
            self.assertEqual(frame["t"], "register")
            conn.send_frame(encode_envelope(_ack_env()))
            deadline = mono() + 5.0
            while mono() < deadline and not (rt.link.current is not None and rt.link.current.live):
                time.sleep(0.01)
            self.assertTrue(rt.link.current is not None and rt.link.current.live)
            self.assertEqual(rt.link.failover.failovers, 1)
            seen = []
            while mono() < deadline and not seen:
                env = decode_envelope(conn.recv_frame(timeout_s=3.0))[0]
                if env.get("t") == "alert" and env["p"].get("code") == "TRANSPORT_FAILOVER":
                    seen.append(env)
            self.assertTrue(seen)
        finally:
            rt.stop_sync("test_done", timeout_s=3.0)


class _FakeProbeOv(object):
    def __init__(self, calls):
        self.calls = calls
        self.event = 11

    def cancel(self):
        self.calls.append("cancel")

    def GetOverlappedResult(self, wait):
        self.calls.append("result")
        return 0, 995


class _FakeProbeWinapi(object):
    """Records the (h) probe's _winapi calls; the client open always fails (e.g. QMT blocks local pipes)."""

    PIPE_ACCESS_DUPLEX = 3
    FILE_FLAG_OVERLAPPED = 0x40000000
    NULL = 0

    def __init__(self, settle_rc):
        self.calls = []
        self.settle_rc = settle_rc

    def CreateNamedPipe(self, *args):
        self.calls.append("create")
        return 77

    def ConnectNamedPipe(self, h, overlapped=True):
        self.calls.append("connect")
        return _FakeProbeOv(self.calls)

    def CreateFile(self, *args):
        self.calls.append("open")
        raise OSError(5, "access denied")

    def WaitForSingleObject(self, event, ms):
        self.calls.append("wait")
        return self.settle_rc

    def CloseHandle(self, h):
        self.calls.append(("close", h))


class TestProbeNpipeSelftestW6(unittest.TestCase):
    def _run(self, settle_rc):
        import io

        ns = {"__name__": "__probe_w6__"}
        exec(compile(_probe_source(), "probe_resident_init.py", "exec"), ns)
        fake = _FakeProbeWinapi(settle_rc)
        prev = set_default_pipe_io(None)
        try:
            with mock.patch.dict(sys.modules, {"_winapi": fake}), mock.patch.object(sys, "platform", "win32"):
                with mock.patch("sys.stdout", io.StringIO()):
                    res = ns["_npipe_selftest"]({"gen": 1})
        finally:
            set_default_pipe_io(prev)
        return ns, fake.calls, res

    def test_failed_client_open_cancels_pending_connect_before_closing_server_handle(self):
        ns, calls, res = self._run(0)
        self.assertTrue(res["result"].startswith("FAIL("), res)
        close = ("close", 77)
        self.assertIn(close, calls)
        # W6: cancel -> wait for the event -> GetOverlappedResult, only then CloseHandle (never the reverse).
        self.assertLess(calls.index("cancel"), calls.index("wait"))
        self.assertLess(calls.index("wait"), calls.index("result"))
        self.assertLess(calls.index("result"), calls.index(close))
        self.assertEqual(ns["_PROBE_PARKED"], [])

    def test_unconfirmed_cancel_parks_op_and_keeps_its_handle_open(self):
        ns, calls, res = self._run(0x102)
        self.assertIn("cancel", calls)
        self.assertNotIn(("close", 77), calls)
        self.assertEqual(res["parked_ops"], 1)
        self.assertEqual(ns["_PROBE_PARKED"][0][1], 77)


def _real_finish(winapi, op, err, ms=2000):
    """Bounded completion of a real _winapi op: GetOverlappedResult only once the kernel signalled it."""
    if err == 997 and winapi.WaitForSingleObject(op.event, ms) != 0:
        _real_settle(winapi, op)
        raise AssertionError("overlapped op timed out after %dms" % ms)
    return op.GetOverlappedResult(False)


def _real_settle(winapi, op):
    """W6 before CloseHandle: cancel -> wait -> GetOverlappedResult; False if the op had to be leaked."""
    try:
        op.cancel()
    except OSError:
        pass
    if winapi.WaitForSingleObject(op.event, 2000) != 0:
        transport_npipe._GRAVEYARD.append((op, None))
        return False
    try:
        op.GetOverlappedResult(False)
    except OSError:
        pass
    return True


@unittest.skipUnless(sys.platform == "win32", "real Windows named pipes")
class TestRealWinapiPipe(unittest.TestCase):
    def test_real_pipe_roundtrip_and_cross_thread_close(self):
        import _winapi

        name = _unique("qgw-ut")
        path = "\\\\.\\pipe\\" + name
        h = _winapi.CreateNamedPipe(
            path,
            _winapi.PIPE_ACCESS_DUPLEX | _winapi.FILE_FLAG_OVERLAPPED | 0x00080000,
            0x8,
            1,
            65536,
            65536,
            50,
            _winapi.NULL,
        )
        ov = None
        ov_done = False
        t = None
        try:
            ov = _winapi.ConnectNamedPipe(h, overlapped=True)
            t = SyncNamedPipeTransport(name, max_frame_bytes=1 << 20, io_timeout_s=2.0)
            t.connect(1.0)
            self.assertEqual(_winapi.WaitForSingleObject(ov.event, 2000), 0)
            ov.GetOverlappedResult(False)
            ov_done = True
            t.send_frame(b"ping")
            buf = b""
            while len(buf) < 8:
                rov, err = _winapi.ReadFile(h, 8 - len(buf), overlapped=True)
                nbytes, err = _real_finish(_winapi, rov, err)
                self.assertTrue(err == 0 and nbytes > 0, (nbytes, err))
                buf += rov.getbuffer()
            self.assertEqual(buf, encode_frame(b"ping"))
            wov, err = _winapi.WriteFile(h, encode_frame(b"pong"), overlapped=True)
            self.assertEqual(_real_finish(_winapi, wov, err), (8, 0))
            self.assertEqual(t.recv_frame(), b"pong")
            res = {}

            def _reader():
                try:
                    t.recv_frame()
                except TransportClosed as exc:
                    res["exc"] = str(exc)

            th = threading.Thread(target=_reader, name="np-real-reader")
            th.start()
            time.sleep(0.1)
            t.close("stop")
            th.join(2.0)
            self.assertEqual(res.get("exc"), "stop")
            self.assertIsNone(t._h)
            self.assertEqual(transport_npipe._GRAVEYARD, [])
        finally:
            if t is not None:
                t.close("teardown")
            # W6: a ConnectNamedPipe still pending (e.g. connect() failed) is settled before CloseHandle(h).
            if ov is None or ov_done or _real_settle(_winapi, ov):
                _winapi.CloseHandle(h)


if __name__ == "__main__":
    unittest.main()
