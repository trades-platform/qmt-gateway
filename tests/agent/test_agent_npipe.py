# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for the npipe:// agent transport and gateway_fallback_urls failover (T-NP-*).

Linux runs every state machine against tests/agent/fake_npfs.py (CPython 3.6 _winapi quirks, UAF / handle-leak
sentinels, fault injection); Windows additionally drives the real ``_winapi`` backend against a kernel pipe.
"""

import gc
import os
import sys
import threading
import time
import unittest

from qmt_agent import transport_npipe
from qmt_agent.compat import mono, parse_gateway_endpoint, parse_gateway_url
from qmt_agent.config import AgentConfig, AgentConfigError
from qmt_agent.framing import ConnectError, FrameDecoder, TransportClosed, encode_frame
from qmt_agent.link import GatewayFailover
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


def _unique(prefix):
    return "%s-%d-%d" % (prefix, os.getpid(), int(time.time() * 1000000) % 1000000000)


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
        with self.assertRaisesRegex(ValueError, "removed"):
            parse_gateway_endpoint("zmq+tcp://127.0.0.1:7111")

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
        )
        for ov in bad:
            with self.assertRaises(AgentConfigError, msg=repr(ov)):
                AgentConfig(_cfg("np-bad", "tcp://127.0.0.1:7101", **ov))
        with self.assertRaisesRegex(AgentConfigError, "gateway_fallback_urls: .*removed"):
            AgentConfig(_cfg("np-bad", "tcp://127.0.0.1:7101", gateway_fallback_urls=["zmq+tcp://127.0.0.1:7111"]))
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

    def test_np18_concurrent_reader_writer_with_cross_thread_close(self):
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
