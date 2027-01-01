# -*- coding: utf-8 -*-
"""Offline contracts for the Phase 1A runtime and transports (CPython 3.6, stdlib only)."""

from datetime import datetime, timedelta
from pathlib import Path
import socket
import sys
import unittest
from unittest import mock

import qmt_agent
from qmt_agent import codec as agent_codec
from qmt_agent.backend import RealQmtBackend
from qmt_agent.codec import decode_envelope, encode_envelope, msgpack_available
from qmt_agent.compat import mono, now_us
from qmt_agent.config import AgentConfig, AgentConfigError
from qmt_agent.constants import (
    JOURNAL_DISPATCHING, MSG_ORDER_ERROR, MSG_ORDER_UPDATE, MSG_TRADE,
)
from qmt_agent.framing import FrameDecoder, encode_frame
from qmt_agent.journal import DispatchJournal
from qmt_agent.link import Conn
from qmt_agent.methods import get_method, m_subscribe_whole_quote
from qmt_agent.ordercache import OrderCallbackCache
from qmt_agent.resolver import ApiResolver
from qmt_agent.sched import OutboundBuffer
from tests.agent.test_resident_pump import _cfg, _Listener, _rpc_env

SYMBOL = "600001.SH"
TAG = "0123456789A"
MAX_FRAME = 1024 * 1024
ROOT = Path(__file__).resolve().parents[2]


def _remember_tag(journal, tag=TAG):
    with journal.lock:
        journal.put(tag, JOURNAL_DISPATCHING, 1, 7, 1, "place_order", 0).t_start_us = 1


class _Host(object):
    def __init__(self):
        self.calls = []
        self.quote_callbacks = []
        self.whole_callbacks = []
        self.fail_quote = False
        self.context = mock.Mock(spec=["cancel_scheduled_run"])
        self.context.cancel_scheduled_run.return_value = True

    def set_account(self, account):
        self.calls.append(("account", account))

    def set_auto_trade_callback(self, enabled):
        self.calls.append(("auto_c", enabled))

    def register_callback(self, arg):
        self.calls.append(("register", arg))

    def schedule_run(self, *args):
        self.calls.append(("schedule", args))
        return 42

    def run_time(self, *args):
        self.calls.append(("run_time", args))

    def is_last_bar(self):
        return True

    def subscribe_quote(self, symbol, period, *args):
        callback = args[-1]
        self.quote_callbacks.append(callback)
        callback({symbol: {"lastPrice": len(self.quote_callbacks)}})
        if self.fail_quote:
            raise RuntimeError("host failed after sending first packet")
        return len(self.quote_callbacks)

    def subscribe_whole_quote(self, codes, callback):
        self.whole_callbacks.append(callback)
        return 100 + len(self.whole_callbacks)

    def unsubscribe_quote(self, sub_id):
        self.calls.append(("unsubscribe", sub_id))

    def get_trade_detail_data(self, *args):
        self.calls.append(("query", args))
        return []


def _overrides(account):
    return {
        "accounts": [{"broker_account_id": account, "account_type": "STOCK"}],
        "trade_pull_mode": "off",
        "log_console_level": "OFF",
    }


class TestPhase1aRuntime(unittest.TestCase):
    def _boot(self, suffix, account="acct-A", host=None, owner_tag=None, **overrides):
        host = host if host is not None else _Host()
        options = _overrides(account)
        options.update(overrides)
        rt = qmt_agent.boot(
            host, _cfg("phase1a-" + suffix, **options),
            {"get_trade_detail_data": host.get_trade_detail_data}, owner_tag=owner_tag, template_api=2,
        )
        self.addCleanup(rt.stop_sync)
        return rt, host

    def _runtime(self, **overrides):
        host = _Host()
        options = _overrides("acct-A")
        options.update(overrides)
        cfg = AgentConfig(_cfg("phase1a-unregistered", **options))
        ns = {"get_trade_detail_data": host.get_trade_detail_data}
        rt = qmt_agent.AgentRuntime(cfg, RealQmtBackend(host, ApiResolver(host, ns), ns, cfg))
        rt.start()
        self.addCleanup(rt.stop_sync)
        return rt, host

    def _live(self, rt, gen=1, sid=7):
        transport = mock.Mock()
        transport.send_nonblocking.side_effect = lambda data: len(data)
        transport.recv_some.return_value = None
        sched = OutboundBuffer()
        conn = Conn(gen, transport, sched, MAX_FRAME)
        conn.live = True
        conn.sid = sid
        rt.link.current = conn
        rt.pump.conn = conn
        rt.pump.transport = transport
        rt.pump.decoder = FrameDecoder(MAX_FRAME)
        rt.pump.next_hb_due = mono() + 100
        rt.pump.next_quote_poll = mono() + 100
        return conn

    def _lines(self, rt, min_level="INFO"):
        return ["%s %s" % (r[2], r[4]) for r in rt.snapshot_logs(since_seq=0, min_level=min_level, limit=200)[0]]

    def test_connection_and_shutdown_are_logged_once_with_replay_count(self):
        ack = {"p": {"session_id": "sess-1", "codec": "json", "last_aseq": 1, "link_epoch": 11}}
        for boot in (self._runtime, lambda: self._boot("log-lifecycle")):
            rt, _ = boot()
            for _i in range(3):
                rt.link.emit_reliable(MSG_ORDER_UPDATE, {"broker_account_id": "acct-A", "account_type": "STOCK"})
            conn = Conn(4, mock.Mock(), OutboundBuffer(), MAX_FRAME)
            with mock.patch.object(OutboundBuffer, "push_hi", return_value=False):
                rt.link._handle_register_ack(conn, ack)
            self.assertFalse([line for line in self._lines(rt) if "gateway connected" in line])
            rt.link._handle_register_ack(conn, ack)
            rt.begin_shutdown("unit")
            rt.begin_shutdown("again")
            lines = [line for line in self._lines(rt) if "gateway connected" in line or "shutting down" in line]
            self.assertEqual(lines, [
                "INFO gateway connected gen=4 url=tcp://127.0.0.1:9 sid=11 session=sess-1 codec=json replayed=2",
                "INFO agent shutting down reason=unit",
            ])

    def test_trade_rpc_logs_mask_accounts_even_when_host_error_echoes_them(self):
        acct = "88800012345"
        rt, _ = self._runtime(
            accounts=[{"broker_account_id": acct, "account_type": "STOCK"}], log_level="DEBUG", dispatch_slow_ms=60000)
        conn = self._live(rt)
        base = {"broker_account_id": acct, "account_type": "STOCK"}
        order = dict(base, op_type=23, order_type=1101, symbol=SYMBOL, pr_type=11, price=9.5, volume=100,
                     strategy_name="alpha", broker_tag=TAG, quick_trade=2, ttl_ms=5000)
        cancel = dict(base, broker_order_id="136482", cancel_key="k1")

        def run(req_id, method, params):
            rt.dispatcher.submit(conn, _rpc_env(req_id, method, params))
            rt.pump._execute_rpc(rt.dispatcher.pop_resident())

        # The id straddles the truncation limit: masking must happen before the cut.
        host_error = RuntimeError("x" * 280 + acct + "y" * 100)
        with mock.patch.object(rt.backend, "passorder") as passorder, \
                mock.patch.object(rt.backend, "cancel", side_effect=[True, host_error]):
            run(1, "place_order", order)
            run(2, "cancel_order", cancel)
            run(3, "cancel_order", dict(cancel, cancel_key="k2"))
            with mock.patch.object(rt, "log", None):
                self.assertTrue(get_method("place_order").fn(rt, order)["dispatched"])
            self.assertEqual(passorder.call_count, 2)

        lines = self._lines(rt, "DEBUG")
        self.assertIn("INFO place_order acc=88*******45 account_type=STOCK symbol=600001.SH op=23 pr=11 price=9.5 "
                      "vol=100 tag=%s strategy=alpha" % TAG, lines)
        self.assertIn("INFO cancel_order acc=88*******45 account_type=STOCK order_id=136482 cancel_key=k1 "
                      "accepted=True", lines)
        self.assertIn("DEBUG rpc ok place_order req_id=1", lines)
        failed = [line for line in lines if line.startswith("WARNING rpc failed cancel_order req_id=3 code=")]
        self.assertEqual(len(failed), 1)
        self.assertEqual(len(failed[0].split(" msg=", 1)[1]), 300)
        self.assertNotIn(acct[:3], "".join(lines))

    def test_rejected_and_slow_rpcs_are_logged_as_warnings(self):
        rt, _ = self._runtime()
        conn = self._live(rt)
        disp = rt.dispatcher
        disp.submit(conn, _rpc_env(1, "os.system"))
        disp.submit(conn, _rpc_env(2, "sys.ping", sid=6))
        query = {"broker_account_id": "acct-A", "account_type": "STOCK"}
        with mock.patch("qmt_agent.dispatcher.QUEUE_MAX_SIZE", 0):
            disp.submit(conn, _rpc_env(3, "query_account", query))
        disp.submit(conn, _rpc_env(4, "query_account", query))
        item = disp.pop_resident()
        with mock.patch.object(disp, "execute_resident", return_value=rt.config.dispatch_slow_ms + 0.5):
            rt.pump._execute_rpc(item)
        lines = self._lines(rt, "WARNING")
        for expected in (
            "rpc rejected: unknown method 'os.system' req_id=1",
            "rpc rejected: stale session sys.ping req_id=2 req_sid=6 conn_sid=7",
            "rpc rejected: E_BUSY queue full query_account req_id=3",
            "slow rpc query_account req_id=4 elapsed=%.1fms" % (rt.config.dispatch_slow_ms + 0.5),
        ):
            self.assertEqual(len([line for line in lines if expected in line]), 1, expected)

    def test_quote_subscribe_failures_are_logged_with_bounded_symbol_list(self):
        rt, host = self._runtime()
        host.fail_quote = True
        symbols = ["%06d.SH" % (600000 + i) for i in range(12)]
        get_method("subscribe_quote").fn(rt, {"symbols": symbols})
        lines = [line for line in self._lines(rt, "WARNING") if "subscribe_quote" in line]
        self.assertEqual(len(lines), 1)
        self.assertIn("failed=12", lines[0])
        self.assertIn(symbols[9], lines[0])
        self.assertNotIn(symbols[10], lines[0])

    def test_config_defaults_validation_and_capabilities(self):
        cfg = AgentConfig(_cfg("phase1a-cfg"))
        self.assertEqual(cfg.callback_account_filter, "configured")
        self.assertTrue(cfg.readonly_coalesce)
        self.assertEqual(cfg.connect_mode, "auto")
        self.assertEqual(cfg.connect_timeout_s, 0.5)
        self.assertIsNone(cfg.register_callback_arg)
        for key, value in (
            ("connect_mode", "timer"), ("connect_timeout_s", 0.01), ("connect_timeout_s", 10.1),
            ("callback_account_filter", "any"), ("readonly_coalesce", 1), ("register_callback_arg", True),
        ):
            with self.assertRaises(AgentConfigError):
                AgentConfig(_cfg("phase1a-cfg", **{key: value}))
        rt, _ = self._runtime()
        caps = rt.link._build_register_envelope()["p"]["caps"]
        self.assertIn("readonly_coalesce", caps)
        self.assertIn("readonly_ttl", caps)

    def test_whole_quote_bulk_encodes_at_most_256_rows_per_pump_tick(self):
        rt, host = self._runtime()
        self._live(rt)
        m_subscribe_whole_quote(rt, {"codes": ["SH"]})
        batch = {"%06d.SH" % i: {"lastPrice": 1} for i in range(5000)}
        cb = host.whole_callbacks[-1]
        cb(batch)
        cb({"000000.SH": {"lastPrice": 2}})
        with mock.patch.object(rt.link, "encode_quote_rows", return_value=b"encoded") as encode:
            self.assertTrue(rt.pump_once(0))
            rows = [row for call in encode.call_args_list for row in call[0][1]]
            self.assertEqual(len(rows), 256)
            self.assertEqual(rows[0][2], 2)
            self.assertEqual(len(rt._whole_latest), 4744)
            encode.reset_mock()
            self.assertTrue(rt.pump_once(0))
            self.assertEqual(sum(len(call[0][1]) for call in encode.call_args_list), 256)
        # The outbound buffer also retains its surplus if already staged before a flush.
        conn = rt.link.current
        conn.sched.update_whole_inbox(batch)
        self.assertEqual(len(conn.sched.take_whole_inbox(256)), 256)
        self.assertEqual(len(conn.sched.take_whole_inbox(5000)), 4744)

    def test_foreign_accounts_all_event_types_hook_cache_and_pull(self):
        for policy in ("configured", "all"):
            with self.subTest(policy=policy):
                rt, host = self._runtime(callback_account_filter=policy)
                self._live(rt)
                raw = {"accountID": "foreign", "account_type": "CREDIT", "stock_code": SYMBOL}
                own = dict(raw, accountID="acct-A", account_type="STOCK")
                with mock.patch.object(rt.link, "emit_reliable") as reliable:
                    with mock.patch.object(rt.link, "emit_state") as state:
                        rt.on_order(host, raw)
                        rt.on_deal(host, raw)
                        rt.on_order_error(host, raw, "error")
                        rt.on_account(host, raw)
                        rt.on_position(host, raw)
                        rt.on_order(host, own)
                        rt.on_account(host, own)
                        rt.process_hook_inbox(20)
                        rt._emit_pull_order(rt._normalize_order(raw))
                        rt._emit_pull_deal(rt._normalize_deal(raw))
                        with mock.patch.object(rt.backend, "drain_callback_cache", return_value=[raw]):
                            rt._drain_trade_callback_caches()
                        if policy == "configured":
                            self.assertEqual((reliable.call_count, state.call_count), (1, 1))
                            self.assertEqual(rt.sys_info()["foreign_account_events"], 10)
                        else:
                            self.assertGreaterEqual(reliable.call_count, 6)
                            self.assertEqual(state.call_count, 3)
                            self.assertEqual(rt.foreign_account_events, 0)
                self.assertTrue(rt._owned_event({"broker_account_id": "acct-A"}))
                self.assertTrue(rt._owned_event({"account_type": "CREDIT"}))

    def test_order_cache_is_used_before_deal_and_error_emission(self):
        rt, host = self._runtime()
        clock = mono()
        self._live(rt)
        journal = rt.dispatcher.journal
        with journal.lock:
            je = journal.put(TAG, JOURNAL_DISPATCHING, 1, 7, 1, "place_order", 0)
            je.t_start_us = int(clock * 1000000)
        raw = {"accountID": "acct-A", "account_type": "STOCK", "m_strInstrumentID": SYMBOL}
        rt.on_order(host, dict(raw, order_id="local", order_sys_id="broker", remark=TAG))
        rt.on_deal(host, dict(raw, order_id="local"))
        rt.on_order_error(host, dict(raw, order_sys_id="broker"), "test")
        rt.process_hook_inbox(10)
        order, deal, error = [item[2] for item in rt.link.retx]
        self.assertEqual(order["order_id"], "local")
        self.assertEqual((deal["order_sys_id"], deal["remark"]), ("broker", TAG))
        self.assertEqual((error["order_id"], error["remark"]), ("local", TAG))

    def test_trade_t1_dedup_does_not_change_when_backfill_becomes_ambiguous(self):
        for first, second in (("hook", "cache"), ("hook", "pull"), ("pull", "hook")):
            with self.subTest(first=first, second=second):
                rt, _ = self._runtime()
                if "pull" in (first, second):
                    rt.pull = mock.Mock()
                _remember_tag(rt.dispatcher.journal)
                raw = {"accountID": "acct-A", "account_type": "STOCK", "m_strInstrumentID": SYMBOL}
                order = rt._normalize_order(dict(raw, order_id="L1", order_sys_id="S1", remark=TAG))
                norm = rt._normalize_deal(dict(raw, order_id="L1", trade_id="T1"))
                rt._order_cache.observe(order)

                def emit(source, row):
                    if source == "pull":
                        return rt._emit_pull_deal(row)
                    return rt._emit_deal_norm(row, source)

                self.assertTrue(emit(first, norm))
                self.assertIsNone(norm["order_sys_id"])
                self.assertEqual(rt.link.retx[-1][2]["order_sys_id"], "S1")
                rt._order_cache.observe(dict(order, order_id="L2", order_sys_id="S2"))
                self.assertFalse(emit(second, dict(norm)))
                self.assertEqual([entry[1] for entry in rt.link.retx], [MSG_TRADE])

    def test_order_error_dedup_keeps_raw_remark_when_cache_changes(self):
        rt, _ = self._runtime()
        _remember_tag(rt.dispatcher.journal)
        raw = {"accountID": "acct-A", "account_type": "STOCK", "m_strInstrumentID": SYMBOL}
        order = rt._normalize_order(dict(raw, order_id="L1", order_sys_id="S1", remark=TAG))
        reject = dict(raw, order_id="L1")
        rt._order_cache.observe(order)
        self.assertTrue(rt._handle_order_error(reject, "error", source="hook"))
        self.assertEqual(rt.link.retx[-1][2]["remark"], TAG)
        rt._order_cache.observe(dict(order, order_id="L2", order_sys_id="S2"))
        self.assertFalse(rt._handle_order_error(reject, "error", source="cache"))
        self.assertEqual([entry[1] for entry in rt.link.retx], [MSG_ORDER_ERROR])

    def test_resident_trade_rpc_runs_before_coalesced_reads(self):
        rt, _ = self._runtime()
        conn = self._live(rt)
        dsp = rt.dispatcher
        p = {"broker_account_id": "acct-A", "account_type": "STOCK"}
        balance = [100]
        calls = []

        def query(*args):
            calls.append("query")
            return [{"m_dAvailable": balance[0]}]

        def cancel(*args):
            calls.append("cancel")
            balance[0] -= 10
            return True

        for req_id in (1, 2):
            dsp.submit(conn, _rpc_env(req_id, "query_account", p))
        dsp.submit(conn, _rpc_env(3, "cancel_order", dict(p, broker_order_id="B", cancel_key="C")))
        for req_id in (4, 5):
            dsp.submit(conn, _rpc_env(req_id, "query_account", p))
        with mock.patch.object(rt.backend, "get_trade_detail_data", side_effect=query):
            with mock.patch.object(rt.backend, "cancel", side_effect=cancel):
                while dsp.peek_resident() is not None:
                    dsp.execute_resident(dsp.pop_resident())
        self.assertEqual(calls, ["cancel", "query"])
        responses = {msg["id"]: msg for msg in (decode_envelope(item[0][1])[0] for item in conn.sched.hi)}
        self.assertEqual(set(responses), {1, 2, 3, 4, 5})
        balances = {req_id: responses[req_id]["p"]["account"]["available"] for req_id in (1, 2, 4, 5)}
        self.assertEqual(balances, {1: 90, 2: 90, 4: 90, 5: 90})

    def test_resolver_after_init_and_stale_hook_fence(self):
        host = _Host()
        resolver = ApiResolver(host, {"set_auto_trade_callback": lambda ctx, enabled: None})
        self.assertEqual([api.layer for api in resolver.all("set_auto_trade_callback")], ["G", "C"])
        backend = RealQmtBackend(host, resolver)
        self.assertEqual(backend.schedule_timer("cb", datetime.now(), timedelta(milliseconds=10), "test"), 42)
        self.assertTrue(backend.cancel_timer(42))
        host.context.cancel_scheduled_run.assert_called_once_with(42)
        self.assertTrue(backend.is_last_bar())

        rt, host = self._boot("after-init", host=host, register_callback_arg=0)
        self.assertEqual(host.calls.count(("register", 0)), 1)
        qmt_agent.on_after_init(host, rt=rt)
        qmt_agent.on_after_init(host, rt=rt)
        self.assertTrue(rt.sys_info()["after_init_seen"])
        self.assertEqual(host.calls.count(("register", 0)), 2)
        self.assertEqual(host.calls.count(("auto_c", True)), 2)

        late, late_host = self._boot("late-init", "late-account", resident_blocking=True, register_callback_arg=1)
        late.stop_sync()
        qmt_agent.on_after_init(late_host, rt=late)
        self.assertFalse(late.sys_info()["after_init_seen"])
        self.assertEqual(late_host.calls.count(("register", 1)), 1)
        self.assertEqual(late.sys_info()["stale_hook_drops"], 1)

    def test_account_claim_conflict_release_and_same_id_cas(self):
        owner, _ = self._boot("claim-owner", "shared")
        conflict, conflict_host = self._boot("claim-conflict", "shared")
        self.assertEqual(conflict.blocked_reason, "account_claim_conflict")
        self.assertEqual(conflict_host.calls, [])
        self.assertEqual(owner.sys_info()["accounts_claimed"], 1)
        self.assertIn("ACCOUNT_CLAIM_CONFLICT", [alert[0] for alert in owner._pending_alerts])
        self.assertFalse(qmt_agent.stop_strategy(conflict_host, agent_id=owner.config.agent_id, rt=conflict))
        self.assertFalse(owner._stopping)
        replacement, _ = self._boot("claim-owner", "shared")
        owner.begin_shutdown()
        self.assertEqual(owner.sys_info()["accounts_claimed"], 0)
        self.assertEqual(replacement.sys_info()["accounts_claimed"], 1)
        replacement.stop_sync()
        next_owner, _ = self._boot("claim-conflict", "shared")
        self.assertEqual(next_owner.sys_info()["accounts_claimed"], 1)

    def test_owner_routing_no_broadcast_mixed_bundle_and_duplicate_id(self):
        with mock.patch.object(qmt_agent, "BUNDLE_SHA256", "old-sha", create=True):
            a, host_a = self._boot("route-a", "route-A", owner_tag="same-module#1")
        with mock.patch.object(qmt_agent, "BUNDLE_SHA256", "new-sha", create=True):
            b, host_b = self._boot("route-b", "route-B", owner_tag="same-module#2")
        self.assertEqual((sys._qgw_abi, b.sys_info()["abi"]), (1, 1))
        self.assertIn("BUNDLE_SKEW", [alert[0] for alert in b._pending_alerts])

        with mock.patch.object(sys, "_qgw_ambiguous_hook_warned", False, create=True):
            with mock.patch.object(qmt_agent.log, "warning") as warn:
                qmt_agent.on_order(host_b, {})
                qmt_agent.on_order(host_b, {})
                self.assertEqual(warn.call_count, 1)
        self.assertEqual((len(a._hook_inbox), len(b._hook_inbox)), (0, 0))
        qmt_agent.on_order(host_a, {}, agent_id=b.config.agent_id, rt=a)
        self.assertEqual((len(a._hook_inbox), len(b._hook_inbox)), (1, 0))

        new, new_host = self._boot("route-a", "route-A", owner_tag="same-module#3")
        self.assertIn("DUPLICATE_LOCAL_AGENT_ID", [alert[0] for alert in new._pending_alerts])
        qmt_agent.on_order(host_a, {}, agent_id=new.config.agent_id, rt=a)
        self.assertEqual(a.sys_info()["stale_hook_drops"], 1)
        self.assertEqual(len(new._hook_inbox), 0)
        qmt_agent.shutdown_all(owner_tag="same-module#2")
        self.assertTrue(b._stopping)
        self.assertFalse(new._stopping)
        qmt_agent.on_order(new_host, {}, agent_id=new.config.agent_id)
        self.assertEqual(len(new._hook_inbox), 1)

    def test_resident_tcp_roundtrip_codec_ev_ack_and_reconnect_drops_stale_gen(self):
        plugin = None
        if not msgpack_available():
            try:
                import msgspec as _msgspec
            except ImportError:
                _msgspec = None
            if _msgspec is not None:
                class _MsgspecPlugin(object):
                    @staticmethod
                    def packb(obj, use_bin_type=True):
                        return _msgspec.msgpack.encode(obj)

                    @staticmethod
                    def unpackb(data, raw=False, strict_map_key=True):
                        return _msgspec.msgpack.decode(data)

                plugin = _MsgspecPlugin
        codecs_to_test = ["json", "msgpack"] if (msgpack_available() or plugin is not None) else ["json"]
        for neg_codec in codecs_to_test:
            with self.subTest(codec=neg_codec):
                if neg_codec == "msgpack" and plugin is not None:
                    patcher = mock.patch.object(agent_codec, "_msgpack", plugin)
                    patcher.start()
                    self.addCleanup(patcher.stop)
                acct = "acct-" + neg_codec
                listener = _Listener()
                self.addCleanup(listener.close)
                rt, host = self._boot(
                    "tcp-rt-" + neg_codec,
                    acct,
                    codecs=["json", "msgpack"] if neg_codec == "msgpack" else ["json"],
                    gateway_url="tcp://127.0.0.1:%d" % listener.port,
                    reconnect={"base_s": 0.02, "cap_s": 0.05, "stable_reset_s": 2.0},
                )

                def pump_until(pred, timeout_s=2.0):
                    deadline = mono() + timeout_s
                    while mono() < deadline:
                        if pred():
                            return
                        rt.pump_once(0.01)
                    self.assertTrue(pred(), "condition not met before timeout")

                decoders = {}

                def read_matching(peer, expected_t, timeout_s=2.0):
                    dec = decoders.setdefault(peer, FrameDecoder(MAX_FRAME))
                    peer.settimeout(0.01)
                    deadline = mono() + timeout_s
                    while mono() < deadline:
                        while True:
                            raw = dec.pop_frame()
                            if raw is None:
                                break
                            env, c = decode_envelope(raw)
                            if env["t"] == expected_t:
                                return env, c
                        rt.pump_once(0.01)
                        try:
                            chunk = peer.recv(65536)
                        except (socket.timeout, BlockingIOError):
                            continue
                        if not chunk:
                            self.fail("peer EOF while waiting for %r" % (expected_t,))
                        dec.feed(chunk)
                    self.fail("did not receive frame type %r" % (expected_t,))

                # 1. Connect and JSON register
                pump_until(lambda: rt.pump.conn is not None)
                peer1 = listener.accept()
                self.addCleanup(peer1.close)
                reg1, reg_codec = read_matching(peer1, "register")
                self.assertEqual(reg_codec, "json")
                self.assertEqual(reg1["p"]["dispatch_mode"], "resident")

                # 2. Fake register_ack negotiating codec, max_frame_bytes, link_epoch
                ack1 = {
                    "v": 1,
                    "t": "register_ack",
                    "id": reg1["id"],
                    "ts_us": now_us(),
                    "p": {
                        "session_id": "sess-1",
                        "instance_gen": 1,
                        "codec": neg_codec,
                        "max_frame_bytes": 262144,
                        "hb_interval_ms": 5000,
                        "hb_timeout_ms": 20000,
                        "last_aseq": 0,
                        "link_epoch": 11,
                    },
                }
                peer1.sendall(encode_frame(encode_envelope(ack1, codec="json")))
                pump_until(lambda: rt.pump.conn is not None and rt.pump.conn.live)
                conn1 = rt.pump.conn
                self.assertEqual(conn1.codec, neg_codec)
                self.assertEqual(conn1.max_frame_bytes, 262144)
                self.assertEqual(conn1.sid, 11)

                # 3. RPC roundtrip (sys.ping + query_account) in negotiated codec
                peer1.sendall(encode_frame(encode_envelope(_rpc_env(10, "sys.ping", {}, sid=11), codec=neg_codec)))
                resp_ping, c_ping = read_matching(peer1, "rpc_resp")
                self.assertEqual(c_ping, neg_codec)
                self.assertEqual(resp_ping["id"], 10)
                self.assertTrue(resp_ping["p"]["pong"])

                params = {"broker_account_id": acct, "account_type": "STOCK"}
                q_req = encode_envelope(_rpc_env(11, "query_account", params, sid=11), codec=neg_codec)
                peer1.sendall(encode_frame(q_req))
                resp_q, c_q = read_matching(peer1, "rpc_resp")
                self.assertEqual(c_q, neg_codec)
                self.assertEqual(resp_q["id"], 11)
                self.assertIn("account", resp_q["p"])
                queries_before_disconnect = len([c for c in host.calls if c[0] == "query"])

                # 4. Reliable event + ev_ack advances acked_aseq
                rt.link.emit_reliable(MSG_ORDER_UPDATE, {"broker_account_id": acct, "account_type": "STOCK"})
                seq = rt.link.aseq
                self.assertGreater(seq, 0)
                ev_env, c_ev = read_matching(peer1, MSG_ORDER_UPDATE)
                self.assertEqual(c_ev, neg_codec)
                self.assertEqual(ev_env["aseq"], seq)
                ev_ack = {"v": 1, "t": "ev_ack", "ts_us": now_us(), "p": {"aseq": seq}}
                peer1.sendall(encode_frame(encode_envelope(ev_ack, codec=neg_codec)))
                pump_until(lambda: rt.link.acked_aseq >= seq)
                self.assertEqual(rt.link.acked_aseq, seq)

                # 5. Queue gen-1 work, drop connection, verify reconnect drops stale gen-1 work
                rt.dispatcher.submit(conn1, _rpc_env(99, "query_account", params, sid=11))
                self.assertEqual(rt.dispatcher.queue_depth(), 1)
                peer1.close()
                listener.conn = None
                pump_until(lambda: rt.pump.conn is None)
                self.assertEqual(rt.dispatcher.queue_depth(), 0)
                self.assertEqual(len([c for c in host.calls if c[0] == "query"]), queries_before_disconnect)

                # 6. Reconnect gen-2 and confirm fresh RPC succeeds without executing stale gen-1 item
                pump_until(lambda: rt.pump.conn is not None and rt.pump.conn.gen > conn1.gen)
                peer2 = listener.accept()
                self.addCleanup(peer2.close)
                reg2, reg2_codec = read_matching(peer2, "register")
                self.assertEqual(reg2_codec, "json")
                self.assertEqual(reg2["p"]["dispatch_mode"], "resident")
                ack2 = dict(ack1, id=reg2["id"], p=dict(ack1["p"], session_id="sess-2", last_aseq=seq, link_epoch=12))
                peer2.sendall(encode_frame(encode_envelope(ack2, codec="json")))
                pump_until(lambda: rt.pump.conn is not None and rt.pump.conn.live and rt.pump.conn.sid == 12)
                peer2.sendall(encode_frame(encode_envelope(_rpc_env(20, "sys.ping", {}, sid=12), codec=neg_codec)))
                resp_ping2, c_ping2 = read_matching(peer2, "rpc_resp")
                self.assertEqual(c_ping2, neg_codec)
                self.assertEqual(resp_ping2["id"], 20)
                self.assertTrue(resp_ping2["p"]["pong"])
                self.assertEqual(len([c for c in host.calls if c[0] == "query"]), queries_before_disconnect)


class TestOrderCallbackCache(unittest.TestCase):
    def test_unique_domain_indexes_existing_fields_ambiguity_and_rollover(self):
        day = ["20261211"]
        journal = DispatchJournal()
        with journal.lock:
            journal.put(TAG, JOURNAL_DISPATCHING, 1, 7, 1, "place_order", 0).t_start_us = 1
        cache = OrderCallbackCache(journal, capacity=2, today=lambda: day[0])
        domain = {"account_type": "STOCK", "broker_account_id": "A", "exchange": "SH", "symbol": SYMBOL}
        order = dict(domain, order_id="l1", order_sys_id="b1", remark=TAG)
        cache.observe(order)
        row = dict(domain, order_sys_id="b1")
        cache.backfill(row)
        self.assertEqual((row["order_id"], row["remark"]), ("l1", TAG))
        row = dict(domain, order_id="l1", remark="external")
        cache.backfill(row)
        self.assertEqual(row["remark"], "external")
        self.assertNotIn("order_sys_id", row)
        row = dict(domain, order_id="l1", order_sys_id="bX")
        cache.backfill(row)
        self.assertNotIn("remark", row)
        row = dict(domain, order_sys_id="b1", broker_account_id="B")
        cache.backfill(row)
        self.assertNotIn("remark", row)

        cache.observe(dict(order, order_id="l2", remark="External"))
        row = dict(domain, order_sys_id="b1")
        cache.backfill(row)
        self.assertNotIn("order_id", row)
        cache.observe(dict(order, order_id="l2", order_sys_id="b2"))
        cache.observe(dict(order, order_id="l3", order_sys_id="b3", remark="external"))
        row = dict(domain, order_sys_id="b2")
        cache.backfill(row)
        self.assertNotIn("order_id", row)
        row = dict(domain, order_sys_id="b3")
        cache.backfill(row)
        self.assertNotIn("remark", row)

        day[0] = "20261212"
        cache.observe(dict(order, insert_date="20261211"))
        row = dict(domain, order_sys_id="b1")
        cache.backfill(row)
        self.assertNotIn("remark", row)
        cache.observe(dict(order, insert_date="20261212"))
        cache.backfill(row)
        self.assertEqual(row["remark"], TAG)
        old_deal = dict(domain, order_sys_id="b1", trade_date="20261211")
        cache.backfill(old_deal)
        self.assertNotIn("remark", old_deal)

    def test_broker_ids_alone_are_enough_to_mark_tag_split(self):
        journal = DispatchJournal()
        _remember_tag(journal)
        cache = OrderCallbackCache(journal, capacity=1)
        domain = {"account_type": "STOCK", "broker_account_id": "A", "exchange": "SH", "symbol": SYMBOL}
        cache.observe(dict(domain, order_sys_id="B1", remark=TAG))
        first = dict(domain, order_sys_id="B1")
        cache.backfill(first)
        self.assertEqual(first["remark"], TAG)

        cache.observe(dict(domain, order_sys_id="B2", remark=TAG))
        child = dict(domain, order_sys_id="B2")
        cache.backfill(child)
        self.assertNotIn("remark", child)

