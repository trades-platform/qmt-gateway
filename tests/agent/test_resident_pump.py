# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for the single-thread resident pump (Issue #4 + #5, dispatch_mode="resident").

The fake gateway below is driven from the test thread (no helper threads) so the zero-thread guarantee can be
asserted end-to-end while the agent connects, registers, serves RPCs, drains caches, polls quotes and logs.
"""

import os
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

import qmt_agent
from qmt_agent.codec import decode_envelope, encode_envelope
from qmt_agent.compat import mono, now_us
from qmt_agent.config import AgentConfig, AgentConfigError
from qmt_agent.constants import E_DUPLICATE_AGENT_INSTANCE, MSG_HB, PROTOCOL_VERSION
from qmt_agent.framing import FrameDecoder, FrameError, TransportClosed, encode_frame
from qmt_agent.lease import claim_lease, is_lease_active, lease_state, revoke_lease
from qmt_agent.link import Conn
from qmt_agent.mock_backend import MockQmtBackend, _Obj
from qmt_agent.mock_host import MockQmtHost
from qmt_agent.sched import OutboundBuffer
from tests.agent.host_harness import load_entry_strategy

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


def _ack_env(hb_interval_ms=1000, hb_timeout_ms=5000, max_frame_bytes=33554432):
    return {
        "v": PROTOCOL_VERSION,
        "t": "register_ack",
        "id": 1,
        "ts_us": now_us(),
        "p": {
            "session_id": "s-resident",
            "link_epoch": LINK_EPOCH,
            "instance_gen": 1,
            "codec": "json",
            "last_aseq": 0,
            "hb_interval_ms": hb_interval_ms,
            "hb_timeout_ms": hb_timeout_ms,
            "max_frame_bytes": max_frame_bytes,
            "server_us": now_us(),
            "node_id": "1",
        },
    }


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


def _hb_env(ack_aseq=0):
    return {"v": PROTOCOL_VERSION, "t": "hb", "ts_us": now_us(), "p": {"ack_aseq": ack_aseq}}


def _frame(env):
    return encode_frame(encode_envelope(env))


def _place_params(tag, **ov):
    p = {
        "broker_account_id": "8880001",
        "account_type": "STOCK",
        "op_type": 23,
        "order_type": 1101,
        "symbol": "600000.SH",
        "pr_type": 11,
        "price": 10.0,
        "volume": 100,
        "strategy_name": "QGW",
        "broker_tag": tag,
        "quick_trade": 2,
        "ttl_ms": 5000,
    }
    p.update(ov)
    return p


def _cancel_params(sysid, cancel_key):
    return {"broker_account_id": "8880001", "account_type": "STOCK", "broker_order_id": sysid, "cancel_key": cancel_key}


class _StepGateway(object):
    """Single-threaded loopback gateway stub driven step-by-step from the test thread (zero helper threads)."""

    def __init__(self):
        self.srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if sys.platform != "win32":
            self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("127.0.0.1", 0))
        self.srv.listen(8)
        self.port = self.srv.getsockname()[1]
        self.conn = None
        self.decoder = None
        self.inbox = []
        self.eof = False

    @property
    def url(self):
        return "tcp://127.0.0.1:%d" % self.port

    def accept(self, timeout_s=2.0):
        self.srv.settimeout(timeout_s)
        c, _addr = self.srv.accept()
        if self.conn is not None:
            self.close_conn()
        self.conn = c
        self.decoder = FrameDecoder(1 << 26)
        self.eof = False
        return c

    def poll(self):
        if self.conn is None:
            return []
        out = []
        self.conn.settimeout(0.0)
        while True:
            try:
                data = self.conn.recv(1 << 20)
            except (BlockingIOError, InterruptedError, socket.timeout):
                break
            except OSError:
                self.eof = True
                break
            if not data:
                self.eof = True
                break
            self.decoder.feed(data)
        while True:
            payload = self.decoder.pop_frame()
            if payload is None:
                break
            env, _codec = decode_envelope(payload)
            out.append(env)
        self.inbox.extend(out)
        return out

    def send_raw(self, data):
        self.conn.settimeout(2.0)
        self.conn.sendall(data)

    def send(self, env):
        self.send_raw(_frame(env))

    def find(self, pred):
        return [e for e in self.inbox if pred(e)]

    def resp(self, req_id):
        hits = self.find(lambda e: e.get("t") == "rpc_resp" and e.get("id") == req_id)
        return hits[0] if hits else None

    def close_conn(self):
        if self.conn is not None:
            try:
                self.conn.close()
            except OSError:
                pass
            self.conn = None

    def close(self):
        self.close_conn()
        try:
            self.srv.close()
        except OSError:
            pass


def _drive(rt, gw, pred, timeout_s=3.0, step_s=0.005):
    deadline = mono() + timeout_s
    while mono() < deadline:
        rt.pump_once(step_s)
        if gw is not None:
            gw.poll()
        if pred():
            return True
    return False


def _accept_live(gw, timeout_s=3.0):
    """Accept connections until one delivers a register frame without EOF (skips sockets killed by crashes)."""
    deadline = mono() + timeout_s
    while mono() < deadline:
        gw.inbox = []
        gw.accept(timeout_s=max(0.05, deadline - mono()))
        while mono() < deadline:
            gw.poll()
            if gw.find(lambda e: e.get("t") == "register") and not gw.eof:
                return True
            if gw.eof:
                break
            time.sleep(0.005)
    return False


def _connect(test, rt, gw, **ack_kw):
    """Pump until the agent connects, then complete the register handshake."""
    rt.pump_once(0.0)
    gw.accept()
    test.assertTrue(_drive(rt, gw, lambda: bool(gw.find(lambda e: e.get("t") == "register"))))
    gw.send(_ack_env(**ack_kw))
    test.assertTrue(_drive(rt, None, lambda: rt.link.current is not None and rt.link.current.live))


def _rpc(test, rt, gw, req_id, method, params=None, timeout_s=3.0):
    gw.send(_rpc_env(req_id, method, params))
    test.assertTrue(_drive(rt, gw, lambda: gw.resp(req_id) is not None, timeout_s=timeout_s), method)
    return gw.resp(req_id)


def _events(rt, etype):
    with rt.link.emit_lock:
        return [p for _s, t, p in rt.link.retx if t == etype]


def _order_obj(sysid, status, remark="", baid="8880001", atype=2, exch="SH", traded=0, total=100):
    return _Obj(
        m_strAccountID=baid,
        m_nAccountType=atype,
        m_strOrderSysID=sysid,
        m_strExchangeID=exch,
        m_strInstrumentID="600000",
        m_nOrderStatus=status,
        m_nVolumeTotalOriginal=total,
        m_nVolumeTraded=traded,
        m_nVolumeTotal=total - traded,
        m_nOpType=23,
        m_strRemark=remark,
    )


def _deal_obj(trade_id, sysid="S1", baid="8880001", price=10.0, vol=100, ttime="093005"):
    return _Obj(
        m_strAccountID=baid,
        m_nAccountType=2,
        m_strTradeID=trade_id,
        m_strOrderSysID=sysid,
        m_strExchangeID="SH",
        m_strInstrumentID="600000",
        m_dPrice=price,
        m_nVolume=vol,
        m_dTradeAmount=price * vol,
        m_nOpType=23,
        m_strRemark="",
        m_strTradeTime=ttime,
    )


def _err_obj(remark="", baid="8880001", vol=100):
    return _Obj(
        accountID=baid, accountType=2, orderCode="600000.SH", userOrderId=remark, opType=23, volume=vol, price=10.0
    )


class _ResidentTestBase(unittest.TestCase):
    """Shared fixtures (no tests): fake gateways, mock backends, temp dirs and process-state cleanup."""

    def setUp(self):
        self._gws = []
        self._bes = []
        self._tmp = []
        self._cleanup_state()

    def tearDown(self):
        self._cleanup_state()
        for gw in self._gws:
            gw.close()
        for be in self._bes:
            be.stop()
        for d in self._tmp:
            shutil.rmtree(d, ignore_errors=True)

    def _cleanup_state(self):
        reg = getattr(sys, "_qgw_agents", None)
        if isinstance(reg, dict):
            for aid in list(reg.keys()):
                rt = reg.pop(aid, None)
                if rt is not None:
                    rt.stop_sync("test_cleanup", timeout_s=2.0)
        ledger = getattr(sys, "_qgw_orphan_subs", None)
        if isinstance(ledger, dict):
            ledger.clear()

    def _gw(self):
        gw = _StepGateway()
        self._gws.append(gw)
        return gw

    def _be(self, **kw):
        be = MockQmtBackend(accounts=[dict(a) for a in ACCOUNTS], **kw)
        self._bes.append(be)
        return be

    def _boot(self, agent_id, gw=None, be=None, **ov):
        url = gw.url if gw is not None else "tcp://127.0.0.1:9"
        be = be if be is not None else self._be()
        rt = qmt_agent.boot(None, AgentConfig(_cfg(agent_id, url, **ov)), backend=be)
        return rt, be


class TestResidentPump(_ResidentTestBase):
    # ---- 1) Zero-thread guarantee ----

    def test_zero_thread_guarantee_end_to_end(self):
        started = []
        orig_start = threading.Thread.start

        def _forbid(thread_self):
            started.append(thread_self.name)
            raise AssertionError("resident mode started a thread: %s" % thread_self.name)

        log_dir = tempfile.mkdtemp(prefix="qgw_res_log_")
        self._tmp.append(log_dir)
        blocker = os.path.join(log_dir, "blocker_file")
        with open(blocker, "w") as fh:
            fh.write("x")
        gw = self._gw()
        with mock.patch.object(threading.Thread, "start", _forbid):
            be = self._be()
            be.set_price("600000.SH", 10.0, bid=9.99, ask=10.01)
            ext_sysid = be.inject_external_order("8880001", "STOCK", "600000.SH", 100, 9.0, remark="EXT")
            rt, _ = self._boot("res-zero", gw, be, log_dir=log_dir, log_level="INFO")
            rt2, _ = self._boot("res-zero-mem", None, self._be(), log_dir=os.path.join(blocker, "sub"))
            self.assertEqual(rt2._log_mode, "memory")
            self.assertTrue(any(a[0] == "SANDBOX_FILEIO_DISABLED" for a in rt2._deferred_alerts))

            _connect(self, rt, gw, hb_interval_ms=100)
            self.assertTrue(_rpc(self, rt, gw, 11, "sys.ping")["p"]["pong"])
            r_place = _rpc(self, rt, gw, 12, "place_order", _place_params("Q11Y7000ZT1"))
            self.assertTrue(r_place["p"]["dispatched"])
            self.assertEqual(be.passorder_calls[-1]["thread_id"], threading.get_ident())
            r_cancel = _rpc(self, rt, gw, 13, "cancel_order", _cancel_params(ext_sysid, "K1"))
            self.assertTrue(r_cancel["p"]["accepted"])
            r_acct = _rpc(self, rt, gw, 14, "query_account", {"broker_account_id": "8880001", "account_type": "STOCK"})
            self.assertEqual(r_acct["p"]["account"]["broker_account_id"], "8880001")
            r_pos = _rpc(self, rt, gw, 15, "query_positions", {"broker_account_id": "8880001", "account_type": "STOCK"})
            self.assertIn("positions", r_pos["p"])
            r_sub = _rpc(self, rt, gw, 16, "subscribe_quote", {"symbols": ["600000.SH"]})
            self.assertIn("600000.SH", r_sub["p"]["subscribed"])
            # Hooks never fire here (no engine thread): get_full_tick polling fallback must deliver the quote
            self.assertTrue(
                _drive(rt, gw, lambda: bool(gw.find(lambda e: e.get("t") == "quote"))),
                "quote polling fallback did not deliver a tick",
            )
            r_dl = _rpc(
                self,
                rt,
                gw,
                17,
                "download_history_data",
                {"symbols": ["600000.SH", "000001.SZ"], "period": "1d", "start_date": "20260101"},
            )
            job_id = r_dl["p"]["job_id"]
            self.assertTrue(
                _drive(rt, gw, lambda: rt.downloader.status(job_id)["state"] == "SUCCEEDED", timeout_s=3.0)
            )
            # Heartbeats carry pump jitter in gil_lag_p99_ms (HbAgentDTO compatible) + resident mode
            self.assertTrue(_drive(rt, gw, lambda: bool(gw.find(lambda e: e.get("t") == MSG_HB))))
            hb = gw.find(lambda e: e.get("t") == MSG_HB)[-1]["p"]
            self.assertEqual(hb["mode"], "resident")
            self.assertIn("gil_lag_p99_ms", hb)
            self.assertEqual(hb["gil_lag_p99_ms"], hb["pump_jitter_p99_ms"])

            # Logs: ring written inline (redacted); the file sink is buffered and written by the pump (no disk
            # I/O on the hot path); then a runtime file failure degrades to memory without recursion.
            log_path = os.path.join(log_dir, "agent_res-zero.log")
            rt.log.info("resident log line token=%s", TOKEN)
            recs, _nxt, _drp = rt.snapshot_logs(since_seq=0, min_level="INFO", limit=500)
            self.assertTrue(any("resident log line token=***" in r[4] for r in recs))
            self.assertGreaterEqual(rt._log_handler.pending_file_records(), 1)
            with open(log_path, "r", encoding="utf-8") as fh_r:
                self.assertNotIn("resident log line", fh_r.read())
            self.assertTrue(_drive(rt, gw, lambda: rt._log_handler.pending_file_records() == 0))
            rt._log_file_handler.flush()
            with open(log_path, "r", encoding="utf-8") as fh_r:
                content = fh_r.read()
            self.assertIn("resident log line token=***", content)
            self.assertNotIn(TOKEN, content)
            fh = rt._log_file_handler
            self.assertIsNotNone(fh)
            fh._fail(PermissionError("disk gone"))
            self.assertEqual(rt._log_mode, "memory")
            self.assertTrue(
                _drive(
                    rt,
                    gw,
                    lambda: bool(
                        gw.find(lambda e: e.get("t") == "alert" and e["p"].get("code") == "SANDBOX_FILEIO_DISABLED")
                    ),
                )
            )
            rt.log.warning("after file failure still logs to memory")

            qmt_agent.shutdown("res-zero", "test_done", rt=rt)
            qmt_agent.shutdown("res-zero-mem", "test_done", rt=rt2)
            self.assertFalse(rt.pump_once(0.0))
        self.assertIs(threading.Thread.start, orig_start)
        self.assertEqual(started, [])
        self.assertNotIn("res-zero", getattr(sys, "_qgw_agents", {}))

    # ---- 2) Generation lease fencing & reload survival ----

    def test_lease_fencing_blocks_old_pump_before_duplicate_probe(self):
        gw = self._gw()
        rt1, _be1 = self._boot("res-lease", gw)
        _connect(self, rt1, gw)
        gen1 = rt1.lease_gen
        self.assertTrue(is_lease_active("res-lease", gen1, rt1))
        # A newer generation claims the lease (e.g. rerun on another engine thread) before rt1 notices
        claim_lease("res-lease")
        self.assertFalse(is_lease_active("res-lease", gen1, rt1))
        gw.send(_rpc_env(901, "sys.ping"))
        time.sleep(0.02)
        self.assertFalse(rt1.pump_once(0.01))
        gw.poll()
        self.assertIsNone(gw.resp(901), "superseded pump answered the gateway duplicate probe")
        self.assertEqual(rt1.pump.exit_reason, "superseded")

    def test_rerun_supersedes_old_generation_and_registry_cas(self):
        gw = self._gw()
        be = self._be()
        rt1, _ = self._boot("res-rerun", gw, be)
        _connect(self, rt1, gw)
        gen1 = rt1.lease_gen
        old_conn = gw.conn
        rt2, _ = self._boot("res-rerun", gw, be)
        self.assertGreater(rt2.lease_gen, gen1)
        self.assertTrue(rt2._replaced_local_predecessor)
        self.assertTrue(rt1._stopping)
        # Old socket closed synchronously by the new boot -> gateway sees EOF before the new register
        gw.conn = old_conn
        deadline = mono() + 1.0
        while not gw.eof and mono() < deadline:
            gw.poll()
            time.sleep(0.005)
        self.assertTrue(gw.eof)
        gw.close_conn()
        gw.inbox = []
        self.assertFalse(rt1.pump_once(0.0))
        rt1.pump.finalize()
        reg = getattr(sys, "_qgw_agents")
        self.assertIs(reg["res-rerun"], rt2)
        # A stale stop() from the previous strategy generation must not kill the new one
        qmt_agent.shutdown("res-rerun", "stale_stop", rt=rt1)
        self.assertIs(reg["res-rerun"], rt2)
        self.assertFalse(rt2._stopping)
        _connect(self, rt2, gw)
        self.assertTrue(_rpc(self, rt2, gw, 21, "sys.ping")["p"]["pong"])

    def test_lease_survives_bundle_module_reload(self):
        rt1, _ = self._boot("res-reload")
        gen1, _stop = lease_state("res-reload")
        saved = dict((k, v) for k, v in sys.modules.items() if k == "qmt_agent" or k.startswith("qmt_agent."))
        try:
            for k in list(saved):
                sys.modules.pop(k, None)
            import importlib

            fresh = importlib.import_module("qmt_agent")
            self.assertIsNot(fresh, qmt_agent)
            fresh_cfg = importlib.import_module("qmt_agent.config").AgentConfig(_cfg("res-reload"))
            fresh_be = importlib.import_module("qmt_agent.mock_backend").MockQmtBackend(accounts=ACCOUNTS)
            self._bes.append(fresh_be)
            rt2 = fresh.boot(None, fresh_cfg, backend=fresh_be)
            try:
                self.assertEqual(rt2.lease_gen, gen1 + 1)
                self.assertFalse(rt1.pump_once(0.0))
                self.assertIs(getattr(sys, "_qgw_agents")["res-reload"], rt2)
                self.assertTrue(rt2.pump_once(0.0))
            finally:
                rt2.stop_sync("done", timeout_s=1.0)
        finally:
            for k in [k for k in list(sys.modules) if k == "qmt_agent" or k.startswith("qmt_agent.")]:
                sys.modules.pop(k, None)
            sys.modules.update(saved)

    def test_revoke_lease_is_monotonic(self):
        g1 = claim_lease("res-mono")
        revoke_lease("res-mono")
        g2 = claim_lease("res-mono")
        self.assertEqual(g2, g1 + 1)
        revoke_lease("res-mono", up_to_gen=g1)
        self.assertEqual(lease_state("res-mono"), (g2, g1))

    # ---- 3) FrameDecoder & OutboundBuffer ----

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

    def test_pump_reassembles_split_frames_across_ticks(self):
        gw = self._gw()
        rt, _ = self._boot("res-split", gw)
        _connect(self, rt, gw)
        framed = _frame(_rpc_env(31, "sys.ping"))
        pieces = [framed[0:1], framed[1:2], framed[2:3], framed[3:8], framed[8:len(framed) - 1], framed[-1:]]
        for piece in pieces[:-1]:
            gw.send_raw(piece)
            time.sleep(0.005)
            self.assertTrue(rt.pump_once(0.0))
            gw.poll()
            self.assertIsNone(gw.resp(31))
        gw.send_raw(pieces[-1])
        self.assertTrue(_drive(rt, gw, lambda: gw.resp(31) is not None))
        self.assertTrue(rt.link.current.live)

    def test_register_ack_coalesced_with_large_post_auth_frame(self):
        gw = self._gw()
        rt, _ = self._boot("res-coalesce", gw)
        rt.pump_once(0.0)
        gw.accept()
        self.assertTrue(_drive(rt, gw, lambda: bool(gw.find(lambda e: e.get("t") == "register"))))
        big = _rpc_env(41, "sys.ping")
        big["pad"] = "x" * (80 << 10)
        blob = _frame(_ack_env()) + _frame(big)
        self.assertGreater(len(blob), 64 << 10)
        gw.send_raw(blob)
        self.assertTrue(_drive(rt, gw, lambda: gw.resp(41) is not None))
        self.assertTrue(gw.resp(41)["p"]["pong"])
        self.assertIsNone(rt.pump.last_disconnect_reason)

    def test_partial_frame_stall_disconnects(self):
        gw = self._gw()
        rt, _ = self._boot("res-stall", gw, io_timeout_s=0.2)
        _connect(self, rt, gw)
        framed = _frame(_rpc_env(51, "sys.ping"))
        gw.send_raw(framed[:6])
        self.assertTrue(_drive(rt, gw, lambda: rt.pump.last_disconnect_reason is not None, timeout_s=2.0))
        self.assertEqual(rt.pump.last_disconnect_reason, "partial_frame_timeout")
        self.assertIsNone(rt.link.current)

    def test_transport_recv_some_and_send_nonblocking_on_real_socket(self):
        from qmt_agent.transport_tcp import SyncTcpTransport

        gw = self._gw()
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

    def test_outbound_buffer_short_writes_preserve_exact_bytes(self):
        rt = qmt_agent.AgentRuntime(AgentConfig(_cfg("res-outbuf")), self._be())

        class _ChokedTransport(object):
            def __init__(self):
                self.data = bytearray()
                self.calls = 0
                self.blocked = False

            def send_nonblocking(self, view):
                self.calls += 1
                if self.blocked or self.calls % 3 == 0:
                    return 0
                n = min(5, len(view))
                self.data += bytes(view[:n])
                return n

        buf = OutboundBuffer(hi_max_bytes=1 << 20)
        conn = Conn(1, None, buf, 1 << 20)
        hi_frames = [encode_envelope({"v": 1, "t": "x", "ts_us": i, "p": {"i": i}}) for i in range(5)]
        for f in hi_frames:
            self.assertTrue(buf.push_hi(("bytes", f), len(f)))
        buf.push_lo("q:600000.SH", ("quote", ["600000.SH", 1] + [None] * 12))
        tr = _ChokedTransport()
        rounds = 0
        while buf.has_pending() and rounds < 10000:
            buf.flush_nonblocking(tr, rt.link, conn, mono(), 5.0, max_bytes=7)
            rounds += 1
        self.assertFalse(buf.has_pending())
        dec = FrameDecoder(1 << 20)
        dec.feed(bytes(tr.data))
        got = []
        while True:
            p = dec.pop_frame()
            if p is None:
                break
            got.append(p)
        self.assertEqual(got[:5], hi_frames)
        env, _ = decode_envelope(got[5])
        self.assertEqual(env["t"], "quote")
        self.assertEqual(env["p"]["rows"][0][0], "600000.SH")
        # Zero progress for >= stall timeout raises send_timeout
        buf.push_hi(("bytes", hi_frames[0]), len(hi_frames[0]))
        tr.blocked = True
        t0 = mono()
        buf.flush_nonblocking(tr, rt.link, conn, t0, 0.5)
        with self.assertRaises(TransportClosed):
            buf.flush_nonblocking(tr, rt.link, conn, t0 + 0.6, 0.5)
        # HI overflow contract identical to ThreadedDualPriorityScheduler
        small = OutboundBuffer(hi_max_bytes=10)
        self.assertTrue(small.push_hi(("bytes", b"12345"), 5))
        self.assertFalse(small.push_hi(("bytes", b"123456"), 6))

    # ---- 4) Dual-path trade callbacks & cross-source dedup (#5) ----

    def test_cache_only_delivery_within_one_tick(self):
        rt, be = self._boot("res-cache")
        self.assertTrue(be._auto_trade_callback)
        with be._lock:
            be._cb_caches["order"].append(_order_obj("C100", 50, remark="Q11Y70000C1"))
            be._cb_caches["deal"].append(_deal_obj("T900", sysid="C100"))
            be._cb_caches["ordererror"].append((_err_obj(remark="Q11Y70000C2"), "funds insufficient"))
        rt.pump_once(0.0)
        self.assertEqual([p["order_sys_id"] for p in _events(rt, "order_update")], ["C100"])
        self.assertEqual([p["trade_id"] for p in _events(rt, "trade")], ["T900"])
        errs = _events(rt, "order_error")
        self.assertEqual(len(errs), 1)
        self.assertEqual(errs[0]["err_msg"], "funds insufficient")
        self.assertTrue(rt.has_warm_orders())
        self.assertIn(("8880001", "STOCK", "R:Q11Y70000C1"), rt._hot_orders)

    def test_hook_plus_cache_dual_delivery_emits_exactly_once(self):
        rt, be = self._boot("res-dual")
        order = _order_obj("D100", 50, remark="Q11Y70000D1")
        deal = _deal_obj("T901", sysid="D100")
        synth = _deal_obj("", sysid="D100")
        err_strong = _err_obj(remark="Q11Y70000D2")
        err_weak = _err_obj(remark="")
        # Hooks may fire from a foreign engine thread: they only normalize + append to the lock-free inbox
        hook_thread = threading.Thread(
            target=lambda: (
                rt.on_order(None, order),
                rt.on_deal(None, deal),
                rt.on_deal(None, synth),
                rt.on_order_error(None, err_strong, "rejected A"),
                rt.on_order_error(None, err_weak, "rejected B"),
            )
        )
        hook_thread.start()
        hook_thread.join(2.0)
        self.assertEqual(len(rt._hook_inbox), 5)
        self.assertEqual(rt.link.aseq_head(), 0)
        with be._lock:
            be._cb_caches["order"].append(order)
            be._cb_caches["deal"].extend([deal, synth])
            be._cb_caches["ordererror"].extend([(err_strong, "rejected A"), (err_weak, "rejected B")])
        rt.pump_once(0.0)
        rt.pump_once(0.0)
        self.assertEqual(len(_events(rt, "order_update")), 1)
        self.assertEqual(len(_events(rt, "trade")), 2)
        self.assertEqual(len(_events(rt, "order_error")), 2)

    def test_identical_synth_fills_and_remarkless_rejects_are_never_swallowed(self):
        rt, be = self._boot("res-weak")
        with be._lock:
            be._cb_caches["deal"].extend([_deal_obj("", sysid="W1"), _deal_obj("", sysid="W1")])
            be._cb_caches["ordererror"].extend([(_err_obj(), "no money"), (_err_obj(), "no money")])
        rt.pump_once(0.0)
        trades = _events(rt, "trade")
        self.assertEqual(len(trades), 2)
        self.assertTrue(all(t["trade_id"].startswith("SYNTH:") for t in trades))
        self.assertEqual(len(_events(rt, "order_error")), 2)
        # A late hook copy of one fill is cancelled 1-for-1 by the cache credit (no third trade)
        rt.on_deal(None, _deal_obj("", sysid="W1"))
        rt.pump_once(0.0)
        self.assertEqual(len(_events(rt, "trade")), 2)
        # ...and a further hook copy beyond the credits is a genuinely new fill
        rt.on_deal(None, _deal_obj("", sysid="W1"))
        rt.on_deal(None, _deal_obj("", sysid="W1"))
        rt.pump_once(0.0)
        self.assertEqual(len(_events(rt, "trade")), 3)

    def test_same_sysid_across_accounts_and_exchanges_never_collides(self):
        rt, be = self._boot("res-same", trade_callback_mode="cache_poll")
        with be._lock:
            be._cb_caches["order"].extend(
                [
                    _order_obj("SAME8888", 50, baid="8880001", atype=2, exch="SH"),
                    _order_obj("SAME8888", 50, baid="8880001", atype=2, exch="SZ"),
                    _order_obj("SAME8888", 50, baid="8880002", atype=3, exch="SH"),
                    _order_obj("SAME8888", 50, baid="8880002", atype=3, exch="SH"),
                ]
            )
        rt.pump_once(0.0)
        ups = _events(rt, "order_update")
        self.assertEqual(len(ups), 3)
        self.assertEqual(len(set((u["broker_account_id"], u["account_type"], u["exchange"]) for u in ups)), 3)
        # cache_poll: trade hooks only wake the pump; the cache stays the single authoritative source
        rt.on_order(None, _order_obj("HOOKONLY", 50, remark="Q11Y70000H1"))
        rt.pump_once(0.0)
        self.assertFalse(any(u["order_sys_id"] == "HOOKONLY" for u in _events(rt, "order_update")))
        # Terminal status clears the warm tracking entry
        with be._lock:
            be._cb_caches["order"].append(_order_obj("SAME8888", 56, baid="8880001", atype=2, exch="SH", traded=100))
        rt.pump_once(0.0)
        self.assertNotIn(("8880001", "STOCK", "S:SAME8888"), rt._hot_orders)

    # ---- 5) Dual-path quotes (hook fast path + get_full_tick fallback) ----

    def test_quote_poll_fallback_hook_suppression_and_reconnect_reemit(self):
        gw = self._gw()
        be = self._be()
        be.set_price("600000.SH", 10.0, bid=9.99, ask=10.01)
        be.set_price("000001.SZ", 12.0, bid=11.99, ask=12.01)
        be.freeze_full_tick_time(1764639000000)
        polled = []
        orig_full_tick = be.get_full_tick

        def _spy_full_tick(symbols):
            polled.append(list(symbols))
            return orig_full_tick(symbols)

        be.get_full_tick = _spy_full_tick
        rt, _ = self._boot("res-quote", gw, be)
        _connect(self, rt, gw)
        _rpc(self, rt, gw, 61, "subscribe_quote", {"symbols": ["600000.SH", "000001.SZ"]})

        def _quote_rows(sym):
            rows = []
            for e in gw.find(lambda x: x.get("t") == "quote"):
                rows.extend(r for r in e["p"]["rows"] if r[0] == sym)
            return rows

        self.assertTrue(_drive(rt, gw, lambda: _quote_rows("600000.SH") and _quote_rows("000001.SZ")))
        _drive(rt, gw, lambda: False, timeout_s=0.1)
        self.assertEqual(len(_quote_rows("600000.SH")), 1, "unchanged tick must be suppressed")
        be.set_price("600000.SH", 10.05, bid=10.04, ask=10.06)
        self.assertTrue(_drive(rt, gw, lambda: len(_quote_rows("600000.SH")) == 2))

        # Hook fast path for 600000.SH -> polling skips it inside the suppression window
        with be._lock:
            cb = [c for _sid, (s, c) in be._quote_subs.items() if s == "600000.SH"][0]
        tick = orig_full_tick(["600000.SH"])["600000.SH"]
        tick["lastPrice"] = 10.10
        cb({"600000.SH": tick})
        self.assertTrue(_drive(rt, gw, lambda: any(r[2] == 10.10 for r in _quote_rows("600000.SH"))))
        del polled[:]
        _drive(rt, gw, lambda: False, timeout_s=0.1)
        self.assertTrue(polled)
        self.assertTrue(all("600000.SH" not in b for b in polled))
        self.assertTrue(any("000001.SZ" in b for b in polled))

        # Reconnect: fingerprints reset so the fresh session receives the current snapshot again
        n_sz = len(_quote_rows("000001.SZ"))
        gw.close_conn()
        gw.inbox = []
        self.assertTrue(_drive(rt, None, lambda: rt.link.current is None, timeout_s=2.0))
        self.assertTrue(_drive(rt, None, lambda: rt.pump.conn is not None, timeout_s=2.0))
        gw.accept()
        self.assertTrue(_drive(rt, gw, lambda: bool(gw.find(lambda e: e.get("t") == "register"))))
        gw.send(_ack_env())
        self.assertTrue(_drive(rt, gw, lambda: len(_quote_rows("000001.SZ")) >= 1))
        self.assertGreaterEqual(n_sz, 1)

    # ---- 6) Scheduling, liveness, auth fail, run_forever ----

    def test_priority_order_cancel_before_query_before_market_data(self):
        gw = self._gw()
        rt, be = self._boot("res-prio", gw)
        _connect(self, rt, gw)
        sysid = be.inject_external_order("8880001", "STOCK", "600000.SH", 100, 9.0, remark="EXT")
        blob = (
            _frame(_rpc_env(71, "get_market_data", {"symbols": ["600000.SH"], "period": "1d", "count": 2}))
            + _frame(_rpc_env(72, "query_account", {"broker_account_id": "8880001", "account_type": "STOCK"}))
            + _frame(_rpc_env(73, "cancel_order", _cancel_params(sysid, "K9")))
        )
        gw.send_raw(blob)
        self.assertTrue(_drive(rt, gw, lambda: all(gw.resp(i) is not None for i in (71, 72, 73))))
        order = [e["id"] for e in gw.inbox if e.get("t") == "rpc_resp"]
        self.assertEqual(order, [73, 72, 71])

    def test_slow_host_call_does_not_cause_false_hb_timeout(self):
        gw = self._gw()
        rt, be = self._boot("res-slowhb", gw)
        _connect(self, rt, gw, hb_interval_ms=100, hb_timeout_ms=500)
        orig_gmd = be.get_market_data

        def _slow_gmd(*args):
            # Gateway heartbeat lands in the kernel buffer while the pump is busy inside the host call
            gw.send(_hb_env())
            time.sleep(0.7)
            return orig_gmd(*args)

        be.get_market_data = _slow_gmd
        resp = _rpc(self, rt, gw, 81, "get_market_data", {"symbols": ["600000.SH"], "period": "1d", "count": 1})
        self.assertNotIn("e", resp)
        _drive(rt, gw, lambda: False, timeout_s=0.05)
        self.assertIsNone(rt.pump.last_disconnect_reason)
        self.assertTrue(rt.link.current is not None and rt.link.current.live)
        self.assertTrue(gw.find(lambda e: e.get("t") == "alert" and e["p"].get("code") == "DISPATCH_SLOW"))

    def test_duplicate_auth_fail_fast_retry_once_after_local_supersede(self):
        gw = self._gw()
        be = self._be()
        rt_old, _ = self._boot("res-dup", None, be)
        rt, _ = self._boot("res-dup", gw, be)
        self.assertTrue(rt._replaced_local_predecessor)
        self.assertTrue(rt_old._stopping)
        rt.pump_once(0.0)
        gw.accept()
        self.assertTrue(_drive(rt, gw, lambda: bool(gw.find(lambda e: e.get("t") == "register"))))
        fail = {"v": 1, "t": "auth_fail", "ts_us": now_us(), "e": {"code": E_DUPLICATE_AGENT_INSTANCE, "msg": "dup"}}
        gw.send(fail)
        t0 = mono()
        self.assertTrue(_drive(rt, None, lambda: rt.pump.last_disconnect_reason == "auth_fail", timeout_s=1.0))
        self.assertLess(rt.pump.backoff_until - t0, 1.0)
        self.assertTrue(_drive(rt, None, lambda: rt.pump.conn is not None, timeout_s=2.0))
        gw.accept()
        self.assertTrue(_drive(rt, gw, lambda: len(gw.find(lambda e: e.get("t") == "register")) >= 2))
        gw.send(fail)
        t1 = mono()
        self.assertTrue(_drive(rt, None, lambda: rt.pump.disconnects >= 2, timeout_s=1.0))
        self.assertGreater(rt.pump.backoff_until - t1, 20.0)

    def test_run_forever_stop_from_other_thread_and_crash_self_heal(self):
        gw = self._gw()
        rt, _ = self._boot("res-forever", gw, pump_interval_s=0.05)
        crashes = [0]
        orig_run = rt.pump._run_rpcs

        def _flaky():
            if crashes[0] < 3:
                crashes[0] += 1
                raise RuntimeError("injected tick failure")
            return orig_run()

        rt.pump._run_rpcs = _flaky
        result = {}
        worker = threading.Thread(target=lambda: result.setdefault("reason", rt.run_forever()), name="qgw-test-pump")
        worker.start()
        try:
            deadline = mono() + 3.0
            while crashes[0] < 3 and mono() < deadline:
                time.sleep(0.005)
            self.assertEqual(crashes[0], 3)
            # Each crash poisons the connection (frame boundary unknown); a fresh one is established afterwards
            self.assertTrue(_accept_live(gw))
            gw.send(_ack_env())
            gw.send(_rpc_env(91, "sys.ping"))
            deadline = mono() + 3.0
            while gw.resp(91) is None and mono() < deadline:
                gw.poll()
                time.sleep(0.005)
            self.assertIsNotNone(gw.resp(91))
            self.assertEqual(crashes[0], 3)
            self.assertTrue(rt.pump.running)
            qmt_agent.shutdown("res-forever", "qmt_stop", rt=rt)
            worker.join(3.0)
            self.assertFalse(worker.is_alive())
            self.assertEqual(result.get("reason"), "stopped")
            self.assertFalse(rt.pump.running)
            self.assertNotIn("res-forever", getattr(sys, "_qgw_agents", {}))
        finally:
            rt.stop_sync("cleanup", timeout_s=2.0)
            worker.join(2.0)

    def test_run_forever_never_swallows_base_exception(self):
        rt, _ = self._boot("res-base")

        def _interrupt(timeout_s=None):
            raise KeyboardInterrupt()

        rt.pump.pump_once = _interrupt
        with self.assertRaises(KeyboardInterrupt):
            rt.run_forever()
        self.assertTrue(rt.pump.finalized)
        self.assertTrue(rt._stopping)
        self.assertFalse(rt.pump.running)

    # ---- 7) Config & MockQmtHost resident init ----

    def test_config_resident_defaults_and_validation(self):
        base = _cfg("res-cfg")
        for k in ("dispatch_mode", "resident_blocking", "trade_callback_mode"):
            base.pop(k)
        cfg = AgentConfig(base)
        self.assertEqual(cfg.dispatch_mode, "resident")
        self.assertTrue(cfg.resident_blocking)
        self.assertEqual(cfg.trade_callback_mode, "hybrid")
        self.assertEqual(cfg.download_thread, "main")
        self.assertEqual(AgentConfig(dict(base, download_thread="worker")).download_thread, "main")
        self.assertEqual(AgentConfig(dict(base, dispatch_mode="direct")).trade_callback_mode, "hooks")
        with self.assertRaises(AgentConfigError):
            AgentConfig(dict(base, gateway_url="zmq+tcp://127.0.0.1:7101"))
        with self.assertRaises(AgentConfigError):
            AgentConfig(dict(base, pump_interval_s=0))
        with self.assertRaises(AgentConfigError):
            AgentConfig(dict(base, dispatch_mode="threaded"))

    def test_mock_host_resident_init_blocks_until_stop_from_ui_thread(self):
        cfg = _cfg("res-host")
        cfg.pop("resident_blocking")
        eng = MockQmtBackend(accounts=cfg["accounts"], pybind_objects=True)
        self._bes.append(eng)
        host = MockQmtHost(eng)
        load_entry_strategy(host, cfg)
        host.run_init(timeout_s=3.0)
        rt = getattr(sys, "_qgw_agents")["res-host"]
        self.assertTrue(host.resident_init_running())
        self.assertTrue(rt.pump.running)
        self.assertEqual(eng.registered_timers, [])
        self.assertTrue(eng._auto_trade_callback)
        self.assertEqual(rt.main_thread_ident, eng.main_thread_id)
        with eng._lock:
            eng._cb_caches["order"].append(_order_obj("HOST1", 50, remark="Q11Y70000X1"))
        deadline = mono() + 2.0
        while not _events(rt, "order_update") and mono() < deadline:
            time.sleep(0.01)
        self.assertEqual([p["order_sys_id"] for p in _events(rt, "order_update")], ["HOST1"])
        host.run_stop(timeout_s=3.0)
        self.assertFalse(host.resident_init_running())
        self.assertFalse(rt.pump.running)
        self.assertNotIn("res-host", getattr(sys, "_qgw_agents", {}))


class _FakeClock(object):
    def __init__(self, t0=1000.0):
        self.t = t0

    def __call__(self):
        return self.t


def _probe_source():
    repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
    with open(os.path.join(repo_root, "tools", "qmt_probe", "probe_resident_init.py"), "r", encoding="utf-8") as fh:
        return fh.read()


class TestResidentReviewRegressions(_ResidentTestBase):
    """Regression tests for the qg-neon / qg-carbon review findings (P0/P1/P2)."""

    # ---- revisitable order states & per-credit TTL ----

    def test_rejected_cancel_state_revisit_is_never_swallowed(self):
        rt, be = self._boot("res-revisit")
        seq = [
            _order_obj("R100", 50, remark="Q11Y70000R1"),
            _order_obj("R100", 51, remark="Q11Y70000R1"),
            _order_obj("R100", 50, remark="Q11Y70000R1"),
            _order_obj("R200", 55, remark="Q11Y70000R2", traded=40),
            _order_obj("R200", 52, remark="Q11Y70000R2", traded=40),
            _order_obj("R200", 55, remark="Q11Y70000R2", traded=40),
        ]
        with be._lock:
            be._cb_caches["order"].extend(seq)
        rt.pump_once(0.0)
        self.assertEqual([u["status"] for u in _events(rt, "order_update")], [50, 51, 50, 55, 52, 55])
        # Same-source consecutive repeat of the exact snapshot is still dropped
        with be._lock:
            be._cb_caches["order"].append(_order_obj("R100", 50, remark="Q11Y70000R1"))
        rt.pump_once(0.0)
        self.assertEqual(len(_events(rt, "order_update")), 6)

    def test_rejected_cancel_revisit_with_hook_and_cache_emits_each_transition_once(self):
        rt, be = self._boot("res-revisit-dual")
        states = [50, 51, 50]
        for st in states:
            rt.on_order(None, _order_obj("R300", st, remark="Q11Y70000R3"))
        with be._lock:
            be._cb_caches["order"].extend([_order_obj("R300", st, remark="Q11Y70000R3") for st in states])
        rt.pump_once(0.0)
        rt.pump_once(0.0)
        self.assertEqual([u["status"] for u in _events(rt, "order_update")], states)
        # cancel_info is part of the state: a changed cancel reason is a new transition
        changed = _order_obj("R300", 50, remark="Q11Y70000R3")
        changed.m_strCancelInfo = "exchange rejected cancel"
        with be._lock:
            be._cb_caches["order"].append(changed)
        rt.pump_once(0.0)
        self.assertEqual(len(_events(rt, "order_update")), 4)

    def test_weak_credits_expire_individually_for_periodic_single_source(self):
        rt, _be = self._boot("res-ttl")
        clock = _FakeClock()
        norm = {
            "broker_account_id": "8880001",
            "account_type": "STOCK",
            "symbol": "600000.SH",
            "remark": "",
            "op_type": 23,
            "volume": 100,
            "price": 10.0,
            "err_msg": "no money",
        }
        with mock.patch("qmt_agent.mono", clock):
            self.assertTrue(rt._emit_order_error_norm(dict(norm), "cache"))  # credit expires at t0+15
            clock.t += 10.0
            self.assertTrue(rt._emit_order_error_norm(dict(norm), "cache"))  # credit expires at t0+25
            clock.t += 10.0
            # t0+20: the t0 credit is gone, the t0+10 credit cancels this hook copy
            self.assertFalse(rt._emit_order_error_norm(dict(norm), "hook"))
            clock.t += 1.0
            # A shared TTL would have renewed the t0 credit and swallowed this genuinely new hook event
            self.assertTrue(rt._emit_order_error_norm(dict(norm), "hook"))
            clock.t += 100.0
            rt._purge_dedup_tables(1000)
        self.assertEqual(len(_events(rt, "order_error")), 3)
        self.assertEqual(len(rt._weak_credits), 0)

    def test_hot_orders_terminal_clears_remark_and_sysid_keys(self):
        rt, be = self._boot("res-hot")
        with be._lock:
            be._cb_caches["order"].append(_order_obj("0", 48, remark="Q11Y70000H2"))
        rt.pump_once(0.0)
        self.assertTrue(rt.has_warm_orders())
        with be._lock:
            be._cb_caches["order"].append(_order_obj("H500", 56, remark="Q11Y70000H2", traded=100))
        rt.pump_once(0.0)
        self.assertFalse(rt.has_warm_orders())
        self.assertEqual(len(rt._hot_orders), 0)

    # ---- cross-thread close / stop / stop-then-paste ----

    def test_outbound_buffer_close_from_foreign_thread_mid_flush_is_safe(self):
        rt = qmt_agent.AgentRuntime(AgentConfig(_cfg("res-close")), self._be())
        buf = OutboundBuffer(hi_max_bytes=1 << 20)
        conn = Conn(1, None, buf, 1 << 20)
        for i in range(4):
            f = encode_envelope({"v": 1, "t": "x", "ts_us": i, "p": {}})
            buf.push_hi(("bytes", f), len(f))
        buf.push_lo("q:600000.SH", ("quote", ["600000.SH", 1] + [None] * 12))

        class _ClosingTransport(object):
            calls = 0

            def send_nonblocking(self, view):
                self.calls += 1
                if self.calls == 2:
                    buf.close()  # stop()/boot() on another thread closes while we are inside send()
                return min(3, len(view))

        tr = _ClosingTransport()
        buf.flush_nonblocking(tr, rt.link, conn, mono(), 5.0)
        self.assertTrue(buf.closed)
        self.assertEqual(buf.flush_nonblocking(tr, rt.link, conn, mono(), 5.0), 0)
        self.assertFalse(buf.has_pending())
        self.assertTrue(buf.push_hi(("bytes", b"{}"), 2))
        buf.push_lo("q:000001.SZ", ("quote", ["000001.SZ"]))
        self.assertEqual(buf.drop_lo(["q:600000.SH"]), 1)
        buf.reset_owner()
        self.assertEqual(len(buf.hi), 0)
        self.assertEqual(len(buf.lo), 0)
        self.assertFalse(buf.has_pending_bytes())

    def test_foreign_thread_stop_releases_quote_subscriptions_on_m_thread(self):
        gw = self._gw()
        be = self._be()
        unsub_threads = []
        orig_unsub = be.unsubscribe_quote

        def _spy_unsub(sub_id):
            unsub_threads.append(threading.get_ident())
            return orig_unsub(sub_id)

        be.unsubscribe_quote = _spy_unsub
        rt, _ = self._boot("res-unsub", gw, be, pump_interval_s=0.05)
        worker = threading.Thread(target=rt.run_forever, name="qgw-test-unsub")
        worker.start()
        try:
            self.assertTrue(_accept_live(gw))
            gw.send(_ack_env())
            gw.send(_rpc_env(101, "subscribe_quote", {"symbols": ["600000.SH", "000001.SZ"]}))
            deadline = mono() + 3.0
            while gw.resp(101) is None and mono() < deadline:
                gw.poll()
                time.sleep(0.005)
            self.assertIsNotNone(gw.resp(101))
            self.assertEqual(len(be._quote_subs), 2)
            qmt_agent.shutdown("res-unsub", "qmt_stop", rt=rt)  # UI thread
            worker.join(3.0)
            self.assertFalse(worker.is_alive())
        finally:
            rt.stop_sync("cleanup", timeout_s=2.0)
            worker.join(2.0)
        self.assertEqual(be._quote_subs, {})
        self.assertEqual(len(unsub_threads), 2)
        self.assertTrue(all(t == rt.main_thread_ident for t in unsub_threads))
        self.assertNotIn("res-unsub", getattr(sys, "_qgw_orphan_subs", {}) or {})

    def test_stop_then_paste_detaches_predecessor_logs_and_enables_fast_retry(self):
        log_dir = tempfile.mkdtemp(prefix="qgw_res_paste_")
        self._tmp.append(log_dir)
        be = self._be()
        be.set_download_latency(0.6)
        rt1, _ = self._boot("res-paste", None, be, log_dir=log_dir, pump_interval_s=0.02)
        fh1 = rt1._log_file_handler
        self.assertIsNotNone(fh1)
        rt1.downloader.submit(["600000.SH"], "1d", "20260101", "")
        worker = threading.Thread(target=rt1.run_forever, name="qgw-test-paste")
        worker.start()
        try:
            deadline = mono() + 2.0
            while not be.download_calls and mono() < deadline:
                time.sleep(0.005)
            self.assertTrue(be.download_calls, "old pump never entered the slow host call")
            qmt_agent.shutdown("res-paste", "qmt_stop", rt=rt1)  # stop() pops the registry ...
            self.assertNotIn("res-paste", getattr(sys, "_qgw_agents"))
            self.assertTrue(rt1.pump.running)  # ... while the old pump is still inside the host call
            rt2, _ = self._boot("res-paste", None, be, log_dir=log_dir)  # ... and the operator pastes again
            self.assertTrue(rt2._replaced_local_predecessor)
            self.assertIsNotNone(rt2._predecessor_shutdown_mono)
            self.assertIsNone(fh1.stream)
            self.assertIsNone(rt1._log_handler)
            worker.join(3.0)
            self.assertFalse(worker.is_alive())
            self.assertIs(getattr(sys, "_qgw_agents")["res-paste"], rt2)
        finally:
            rt1.stop_sync("cleanup", timeout_s=2.0)
            worker.join(2.0)

    def test_stop_strategy_ignores_stale_context_of_a_superseded_run(self):
        import io

        rt, be = self._boot("res-stale")
        with mock.patch("sys.stdout", io.StringIO()) as out:
            self.assertFalse(qmt_agent.stop_strategy(object(), agent_id="res-stale", rt=rt))
        self.assertIn("ignored stale stop", out.getvalue())
        self.assertFalse(rt._stopping)
        self.assertIs(getattr(sys, "_qgw_agents")["res-stale"], rt)
        rt.boot_mono -= 60.0  # outside the stale window a mismatch still stops (wrapper identity not trusted)
        self.assertTrue(qmt_agent.stop_strategy(object(), agent_id="res-stale", rt=rt))
        self.assertTrue(rt._stopping)
        rt2, be2 = self._boot("res-stale")
        self.assertTrue(qmt_agent.stop_strategy(be2.context_ref(), agent_id="res-stale", rt=rt2))
        self.assertTrue(rt2._stopping)
        self.assertNotIn("res-stale", getattr(sys, "_qgw_agents"))

    def test_try_connect_respects_lease(self):
        gw = self._gw()
        rt, _ = self._boot("res-trycon", gw)
        revoke_lease("res-trycon")
        rt.pump._try_connect()
        self.assertIsNone(rt.pump.conn)
        self.assertIsNone(rt.link._active_transport)
        gw.srv.settimeout(0.1)
        with self.assertRaises(socket.timeout):
            gw.srv.accept()

    # ---- scheduling ----

    def test_deferred_heavy_rpc_does_not_busy_spin(self):
        gw = self._gw()
        rt, be = self._boot("res-spin", gw)
        _connect(self, rt, gw)
        _rpc(self, rt, gw, 111, "place_order", _place_params("Q11Y7000SP1"))
        gw.send(_rpc_env(112, "get_market_data", {"symbols": ["600000.SH"], "period": "1d", "count": 1}))
        rt.downloader.submit(["600000.SH"], "1d", "20260101", "")
        rt.downloader._last_main_step_mono = mono() - 10.0  # a download step is overdue
        rt.pump._mark_hot(mono())  # a trade just happened -> heavy RPCs are deferred up to 200ms
        ticks0 = rt.pump.ticks
        rt._deferred_alerts.append(("TEST_ALERT", "x", "INFO", None))
        deadline = mono() + 0.12
        while mono() < deadline and gw.resp(112) is None:
            rt.pump_once()
            gw.poll()
        spun = rt.pump.ticks - ticks0
        self.assertLess(spun, 40, "pump busy-spun %d ticks in 120ms while a heavy RPC was deferred" % spun)
        self.assertEqual(len(rt._deferred_alerts), 0)
        self.assertTrue(_drive(rt, gw, lambda: gw.resp(112) is not None))
        self.assertTrue(gw.find(lambda e: e.get("t") == "alert" and e["p"].get("code") == "TEST_ALERT"))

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

    # ---- quotes ----

    def test_whole_quote_fingerprints_track_filtered_rows_and_release(self):
        gw = self._gw()
        rt, _be = self._boot("res-whole", gw)
        _connect(self, rt, gw)
        r = _rpc(
            self,
            rt,
            gw,
            121,
            "subscribe_whole_quote",
            {"codes": ["SH", "SZ"], "filter_symbols": ["600000.SH", "000001.SZ"]},
        )
        self.assertIsNotNone(r["p"]["sub_id"])
        tick = {"time": 1764639000000, "lastPrice": 10.0, "volume": 1, "amount": 10.0}
        rt.on_whole_quote({"600000": dict(tick), "000001.SZ": dict(tick), "600519.SH": dict(tick)})
        self.assertTrue(_drive(rt, gw, lambda: bool(gw.find(lambda e: e.get("t") == "quote"))))
        self.assertIn("600000.SH", rt._last_emitted_quote_row)  # bare code mapped through the filter
        self.assertIn("000001.SZ", rt._last_hook_quote_mono)
        self.assertNotIn("600519.SH", rt._last_hook_quote_mono)  # unfiltered market keys are never recorded
        self.assertNotIn("600000", rt._last_hook_quote_mono)
        _rpc(self, rt, gw, 122, "subscribe_whole_quote", {"codes": ["SH", "SZ"], "filter_symbols": ["000001.SZ"]})
        self.assertNotIn("600000.SH", rt._last_emitted_quote_row)
        self.assertIn("000001.SZ", rt._last_emitted_quote_row)
        _rpc(self, rt, gw, 123, "subscribe_whole_quote", {"codes": []})
        self.assertNotIn("000001.SZ", rt._last_emitted_quote_row)
        self.assertNotIn("000001.SZ", rt._last_hook_quote_mono)

    def test_new_subscription_clears_stale_fingerprint_and_hook_time_travels_with_row(self):
        gw = self._gw()
        be = self._be()
        be.set_price("600000.SH", 10.0)
        rt, _ = self._boot("res-subfp", gw, be)
        _connect(self, rt, gw)
        rt._last_emitted_quote_row["600000.SH"] = ["stale"]
        rt._last_hook_quote_mono["600000.SH"] = mono()
        _rpc(self, rt, gw, 131, "subscribe_quote", {"symbols": ["600000.SH"]})
        self.assertNotEqual(rt._last_emitted_quote_row.get("600000.SH"), ["stale"])
        # A hook firing after an unsubscribe must not resurrect the hook timestamp (pump re-checks the sub)
        with be._lock:
            cb = [c for _sid, (s, c) in be._quote_subs.items() if s == "600000.SH"][0]
        _rpc(self, rt, gw, 132, "unsubscribe_quote", {"symbols": ["600000.SH"]})
        cb({"600000.SH": {"time": 1, "lastPrice": 10.0}})
        rt.pump_once(0.0)
        self.assertNotIn("600000.SH", rt._last_hook_quote_mono)
        self.assertNotIn("600000.SH", rt._last_emitted_quote_row)

    # ---- RealQmtBackend host signature compatibility ----

    def test_real_backend_single_arg_cache_and_auto_trade_callback_forms(self):
        from qmt_agent.backend import RealQmtBackend
        from qmt_agent.mock_host import PybindFunc
        from qmt_agent.resolver import ApiResolver

        eng = self._be(pybind_objects=True)
        host = MockQmtHost(eng)
        g = host.make_globals()
        seen = {}

        def _auto(enabled):
            seen["auto"] = enabled
            return True

        g["set_auto_trade_callback"] = PybindFunc("set_auto_trade_callback", (1,), _auto)
        g["get_order_callback_cache"] = PybindFunc(
            "get_order_callback_cache", (1,), lambda ctx: [_order_obj("RET1", 50, remark="Q11Y70000B1")]
        )
        cfg = AgentConfig(_cfg("res-real-forms"))
        be = RealQmtBackend(host.context_info, ApiResolver(host.context_info, g), g, cfg)
        self.assertTrue(be.set_auto_trade_callback(True))
        self.assertIs(seen["auto"], True)
        items = be.drain_callback_cache("order")
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0].m_strOrderSysID, "RET1")
        # Two-arg in-place form (MockQmtHost default) keeps working
        with eng._lock:
            eng._cb_caches["deal"].append(_deal_obj("T77"))
        self.assertEqual([d.m_strTradeID for d in be.drain_callback_cache("deal")], ["T77"])

    # ---- Step-0 probe hardening ----

    def test_probe_three_arg_fallback_rerun_isolation_and_backtest_guard(self):
        import io

        from qmt_agent.mock_host import PybindFunc

        saved_gen = getattr(sys, "_qgw_probe_gen", None)
        saved_states = getattr(sys, "_qgw_probe_states", None)
        eng = self._be(pybind_objects=True)
        eng.set_price("600000.SH", 10.0)
        host = MockQmtHost(eng)
        ns = host.make_globals({"__name__": "__probe_test__"})
        ns["get_trade_detail_data"] = PybindFunc(
            "get_trade_detail_data", (3,), lambda a, t, d: eng.get_trade_detail_data(a, t, d)
        )
        exec(compile(_probe_source(), "probe_resident_init.py", "exec"), ns)
        ns["DURATION_S"] = 1.0
        ns["TICK_S"] = 0.02
        ns["HOST_CALL_SAMPLES"] = 2
        ns["REPORT_EVERY_S"] = 100.0
        out = io.StringIO()
        try:
            with mock.patch("sys.stdout", out):
                t1 = threading.Thread(target=ns["init"], args=(host.context_info,), name="qgw-test-probe1")
                t1.start()
                deadline = mono() + 2.0
                while getattr(sys, "_qgw_probe_gen", None) in (None, saved_gen) and mono() < deadline:
                    time.sleep(0.005)
                gen1 = sys._qgw_probe_gen
                st1 = sys._qgw_probe_states[gen1]
                while st1["ticks"] < 2 and mono() < deadline:
                    time.sleep(0.005)
                t2 = threading.Thread(target=ns["init"], args=(host.context_info,), name="qgw-test-probe2")
                t2.start()
                t1.join(3.0)
                t2.join(5.0)
                self.assertFalse(t1.is_alive() or t2.is_alive())
                st2 = sys._qgw_probe_states[gen1 + 1]
                self.assertTrue(st1["superseded"])
                self.assertTrue(st1["summary_printed"])
                self.assertFalse(st2["superseded"])
                self.assertTrue(st2["summary_printed"])
                self.assertEqual(st2["accounts"], [("8880001", "STOCK")])
                self.assertEqual(st2["forms"]["get_trade_detail_data(ACCOUNT)"], 3)
                self.assertNotIn("get_trade_detail_data(ACCOUNT)", st2["host_err"])
                self.assertEqual(len(st2["host_ms"]["get_trade_detail_data(ACCOUNT)"]), 4)
                self.assertEqual(st2["subs"], [])
                self.assertEqual(eng._quote_subs, {})
                ns["stop"](host.context_info)
                self.assertTrue(st2["stop_same_ctx"])
                bt = MockQmtHost(self._be(), backtest=True)
                gen_before = sys._qgw_probe_gen
                ns["init"](bt.context_info)
                self.assertEqual(sys._qgw_probe_gen, gen_before)
            self.assertIn("SUMMARY gen=%d" % (gen1 + 1), out.getvalue())
            self.assertIn("backtest mode detected", out.getvalue())
        finally:
            setattr(sys, "_qgw_probe_gen", saved_gen)
            setattr(sys, "_qgw_probe_states", saved_states if saved_states is not None else {})


if __name__ == "__main__":
    unittest.main()
