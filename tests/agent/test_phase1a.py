# -*- coding: utf-8 -*-
"""Offline contracts for the Phase 1A runtime and transports (CPython 3.6, stdlib only)."""

import ast
from datetime import datetime, timedelta
import errno
import logging
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

import qmt_agent
from qmt_agent import codec as agent_codec, transport_npipe, transport_tcp
from qmt_agent.backend import RealQmtBackend
from qmt_agent.codec import decode_envelope, encode_envelope, msgpack_available
from qmt_agent.compat import mono, now_us
from qmt_agent.config import AgentConfig, AgentConfigError
from qmt_agent.constants import (
    E_DEADLINE_EXCEEDED, E_INVALID_PARAM, JOURNAL_DISPATCHING, MSG_ORDER_ERROR, MSG_TRADE,
)
from qmt_agent.framing import ConnectError, FrameDecoder, encode_frame, recv_frame
from qmt_agent.journal import DispatchJournal
from qmt_agent.link import Conn
from qmt_agent.methods import m_subscribe_quote, m_subscribe_whole_quote, m_unsubscribe_quote
from qmt_agent.ordercache import OrderCallbackCache
from qmt_agent.resolver import ApiResolver
from qmt_agent.sched import OutboundBuffer, ThreadedDualPriorityScheduler
from qmt_agent.transport_npipe import SyncNamedPipeTransport
from qmt_agent.transport_tcp import SyncTcpTransport
from tests.agent.fake_npfs import FakeAgentPipeIo, FakeNpfs, FakePipeServer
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

    def _runtime(self, mode="resident", **overrides):
        host = _Host()
        options = _overrides("acct-A")
        options.update(overrides)
        cfg = AgentConfig(_cfg("phase1a-unregistered", dispatch_mode=mode, **options))
        ns = {"get_trade_detail_data": host.get_trade_detail_data}
        rt = qmt_agent.AgentRuntime(cfg, RealQmtBackend(host, ApiResolver(host, ns), ns, cfg))
        if rt.is_resident:
            rt.start()
            self.addCleanup(rt.stop_sync)
        return rt, host

    def _live(self, rt, gen=1, sid=7):
        transport = mock.Mock()
        transport.send_nonblocking.side_effect = lambda data: len(data)
        transport.recv_some.return_value = None
        sched = OutboundBuffer() if rt.is_resident else ThreadedDualPriorityScheduler()
        conn = Conn(gen, transport, sched, MAX_FRAME)
        conn.live = True
        conn.sid = sid
        rt.link.current = conn
        if rt.is_resident:
            rt.pump.conn = conn
            rt.pump.transport = transport
            rt.pump.decoder = FrameDecoder(MAX_FRAME)
            rt.pump.next_hb_due = mono() + 100
            rt.pump.next_quote_poll = mono() + 100
        return conn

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

    def test_disabled_coalescing_still_advertises_readonly_ttl(self):
        rt, _ = self._runtime(readonly_coalesce=False)
        caps = rt.link._build_register_envelope()["p"]["caps"]
        self.assertNotIn("readonly_coalesce", caps)
        self.assertIn("readonly_ttl", caps)

    def test_bridge_pump_quote_drains_before_subscribe_and_after_unsubscribe(self):
        rt, host = self._runtime("bridge", bridge_pump_symbols=[SYMBOL])
        # Run the startup subscription path; drive Dispatcher explicitly without background I/O.
        with mock.patch.object(rt, "_setup_logging"), mock.patch.object(rt.link, "start"):
            with mock.patch("qmt_agent.threading.Thread"):
                rt.start()
        self.assertEqual(len(host.quote_callbacks), 1)
        conn = self._live(rt)
        dsp = rt.dispatcher
        params = {"broker_account_id": "acct-A", "account_type": "STOCK"}
        data = {SYMBOL: {"lastPrice": 10}}
        callback = host.quote_callbacks[0]
        with mock.patch.object(rt.link, "emit_quote_row") as emit:
            dsp.submit(conn, _rpc_env(1, "query_account", params))
            rt.make_single_quote_cb(SYMBOL, rt._pump_quote_gen[SYMBOL] - 1)(data)
            self.assertFalse(dsp._bridge_done_q)

            callback(data)
            self.assertEqual([args[0].req_id for args in dsp._bridge_done_q], [1])
            emit.assert_not_called()

            self.assertEqual(m_subscribe_quote(rt, {"symbols": [SYMBOL]})["subscribed"], {SYMBOL: 1})
            callback(data)
            self.assertEqual(emit.call_args[0][1][2], 10)

            self.assertEqual(m_unsubscribe_quote(rt, {"symbols": [SYMBOL]})["unsubscribed"], [SYMBOL])
            dsp.submit(conn, _rpc_env(2, "query_account", params))
            callback(data)
            self.assertEqual([args[0].req_id for args in dsp._bridge_done_q], [1, 2])
            emit.assert_called_once()
        self.assertFalse(any(call[0] == "unsubscribe" for call in host.calls))

    def test_aborted_quote_commit_survives_unsubscribe_failure(self):
        rt, _ = self._runtime()
        self._live(rt)

        def subscribe_single(symbol, period, callback):
            m_unsubscribe_quote(rt, {"symbols": [symbol]})
            return 9

        def subscribe_whole(codes, callback):
            m_subscribe_whole_quote(rt, {"codes": []})
            return 10

        with mock.patch.object(rt.backend, "unsubscribe_quote", side_effect=RuntimeError("host cleanup")) as unsub:
            with mock.patch.object(rt.backend, "subscribe_quote", side_effect=subscribe_single):
                result = m_subscribe_quote(rt, {"symbols": [SYMBOL]})
                self.assertEqual(result["subscribed"], {})
                self.assertNotIn(SYMBOL, rt._quote_gen)
                self.assertNotIn(SYMBOL, rt._quote_pending)
            with mock.patch.object(rt.backend, "subscribe_whole_quote", side_effect=subscribe_whole):
                self.assertIsNone(m_subscribe_whole_quote(rt, {"codes": ["SH"]})["sub_id"])
            self.assertEqual(unsub.call_args_list, [mock.call(9), mock.call(10)])

    def test_single_quote_sync_first_packet_generation_and_failed_reservation(self):
        rt, host = self._runtime()
        self._live(rt)
        with mock.patch.object(rt.link, "emit_quote_row") as emit:
            out = m_subscribe_quote(rt, {"symbols": [SYMBOL]})
            rt.pump._drain_hook_quotes()
            self.assertEqual(out["subscribed"], {SYMBOL: 1})
            self.assertEqual([c[0][1][2] for c in emit.call_args_list], [1.0])

            first_cb = host.quote_callbacks[0]
            first_cb({SYMBOL: {"lastPrice": 99}})
            m_unsubscribe_quote(rt, {"symbols": [SYMBOL]})
            first_cb({SYMBOL: {"lastPrice": 100}})
            m_subscribe_quote(rt, {"symbols": [SYMBOL]})
            first_cb({SYMBOL: {"lastPrice": 101}})
            rt.pump._drain_hook_quotes()
            self.assertEqual([c[0][1][2] for c in emit.call_args_list], [1.0, 2.0])

            m_unsubscribe_quote(rt, {"symbols": [SYMBOL]})
            host.fail_quote = True
            self.assertIn(SYMBOL, m_subscribe_quote(rt, {"symbols": [SYMBOL]})["failed"])
            self.assertNotIn(SYMBOL, rt._quote_gen)
            self.assertNotIn(SYMBOL, rt._quote_pending)
            rt.pump._drain_hook_quotes()
            self.assertEqual(emit.call_count, 2)

    def test_whole_quote_no_demand_and_bare_code_filter(self):
        class NoRead(dict):
            def get(self, *args):
                raise AssertionError("unexpected tick read")

            def keys(self):
                raise AssertionError("unexpected copy")

        rt, host = self._runtime()
        conn = self._live(rt)
        m_subscribe_whole_quote(rt, {"codes": ["SH"], "filter_symbols": []})
        first_cb = host.whole_callbacks[-1]
        untouched = NoRead({SYMBOL: {"lastPrice": 99}})
        with mock.patch.object(rt.link, "update_whole_quotes") as update:
            first_cb(untouched)
            update.assert_not_called()
        self.assertFalse(rt._whole_latest)
        self.assertIsNone(conn.sched.take_whole_inbox())

        m_subscribe_whole_quote(rt, {"codes": ["SH"], "filter_symbols": [SYMBOL, "000002.SH", "000002.SZ"]})
        first_cb({"600001": {"lastPrice": 3}, "000002": {"lastPrice": 4}, "000002.SZ": {"lastPrice": 5}})
        rt.pump._drain_hook_quotes()
        batch = conn.sched.take_whole_inbox()
        with mock.patch.object(rt.link, "encode_quote_rows", return_value=b"encoded") as encode:
            rt.link.whole_batch_payloads(conn, batch)
            rows = encode.call_args[0][1]
            self.assertEqual({row[0]: row[2] for row in rows}, {SYMBOL: 3, "000002.SZ": 5})

        m_subscribe_whole_quote(rt, {"codes": []})
        m_subscribe_whole_quote(rt, {"codes": ["SH"], "filter_symbols": [SYMBOL]})
        with mock.patch.object(rt.link, "update_whole_quotes") as update:
            first_cb(untouched)
            update.assert_not_called()
        self.assertFalse(rt._whole_latest)
        self.assertIsNone(conn.sched.take_whole_inbox())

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

    def test_cache_poll_counts_foreign_cache_events_once(self):
        rt, host = self._runtime(trade_callback_mode="cache_poll")
        self._live(rt)
        raw = {"accountID": "foreign", "account_type": "STOCK", "stock_code": SYMBOL}
        rt.on_order(host, raw)
        rt.on_deal(host, raw)
        rt.on_order_error(host, raw, "error")
        rt.process_hook_inbox(10)
        self.assertEqual(rt.foreign_account_events, 0)
        cache = {"order": [raw], "deal": [raw], "ordererror": [(raw, "error")]}
        with mock.patch.object(rt.backend, "drain_callback_cache", side_effect=cache.__getitem__):
            rt._drain_trade_callback_caches()
        self.assertEqual(rt.foreign_account_events, 3)
        self.assertFalse(rt.link.retx)

    def test_component_logs_and_process_owner_handoff(self):
        with tempfile.TemporaryDirectory() as directory:
            a, _ = self._boot("log-a", "log-A", log_dir=directory)
            b, _ = self._boot("log-b", "log-B", log_dir=directory, auth_token="other-agent-token-1234567890abcdefgh")
            a.pump.log.warning("A component")
            b.dispatcher.log.warning("B component")
            b.link._make_transport()._log.warning("B transport")
            shared = logging.getLogger("qmt_agent.process_test")
            shared.warning("process first %s", b.config.auth_token)
            a.stop_sync()
            shared.warning("process second")
            b.stop_sync()
            a_text = (Path(directory) / ("agent_%s.log" % a.config.agent_id)).read_text(encoding="utf-8")
            b_text = (Path(directory) / ("agent_%s.log" % b.config.agent_id)).read_text(encoding="utf-8")
            self.assertIn("A component", a_text)
            self.assertNotIn("A component", b_text)
            self.assertIn("B component", b_text)
            self.assertIn("B transport", b_text)
            self.assertNotIn("B component", a_text)
            self.assertNotIn("B transport", a_text)
            self.assertIn("process first", a_text)
            self.assertNotIn("process first", b_text)
            self.assertIn("process second", b_text)
            self.assertNotIn("process second", a_text)
            self.assertNotIn(b.config.auth_token, a_text + b_text)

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

    def test_readonly_coalescing_ttl_and_config_opt_out(self):
        for enabled in (True, False):
            with self.subTest(enabled=enabled):
                rt, host = self._runtime(readonly_coalesce=enabled)
                conn = self._live(rt)
                p = {"broker_account_id": "acct-A", "account_type": "STOCK"}
                dsp = rt.dispatcher
                with mock.patch("qmt_agent.dispatcher.mono", return_value=10.0):
                    dsp.submit(conn, _rpc_env(1, "query_account", dict(p, ttl_ms=100)))
                    dsp.submit(conn, _rpc_env(2, "query_account", dict(p, ttl_ms=999)))
                    dsp.submit(conn, _rpc_env(3, "query_account", dict(p, ttl_ms=999)))
                    dsp.submit(conn, _rpc_env(4, "query_account", dict(p, include_debts=True)))
                    dsp.submit(conn, _rpc_env(5, "query_account", dict(p, ttl_ms=True)))
                    dsp.submit(conn, _rpc_env(6, "query_positions", p))
                with mock.patch("qmt_agent.dispatcher.mono", return_value=10.2):
                    while dsp.peek_resident() is not None:
                        dsp.execute_resident(dsp.pop_resident())
                self.assertEqual(len([call for call in host.calls if call[0] == "query"]), 3 if enabled else 4)
                queued = conn.sched.hi
                responses = {msg["id"]: msg for msg in (decode_envelope(item[0][1])[0] for item in queued)}
                self.assertEqual(set(responses), set(range(1, 7)))
                self.assertEqual(responses[1]["e"]["code"], E_DEADLINE_EXCEEDED)
                self.assertEqual(responses[5]["e"]["code"], E_INVALID_PARAM)
                self.assertEqual(responses[2]["p"], responses[3]["p"])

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

    def test_bridge_readonly_coalescing_does_not_cross_order(self):
        rt, _ = self._runtime("bridge")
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
                self.assertEqual(dsp.drain_bridge(budget_ms=1000), 3)
        self.assertEqual(calls, ["query", "cancel", "query"])
        balances = {
            item.req_id: result["account"]["available"]
            for item, ok, result, _, _, _ in dsp._bridge_done_q
            if ok and item.req_id != 3
        }
        self.assertEqual(balances, {1: 100, 2: 100, 4: 90, 5: 90})

    def test_readonly_groups_do_not_cross_connection_generation_or_sid(self):
        rt, host = self._runtime()
        first = self._live(rt, gen=11)
        dsp = rt.dispatcher
        p = {"broker_account_id": "acct-A", "account_type": "STOCK"}
        dsp.submit(first, _rpc_env(1, "query_trades", p))
        second = self._live(rt, gen=12)
        dsp.submit(second, _rpc_env(2, "query_trades", p))
        second.sid = 8
        dsp.submit(second, _rpc_env(3, "query_trades", p, sid=8))
        for num in (1, 2, 3):
            item = dsp.pop_resident()
            self.assertEqual(item.req_id, num)
            self.assertEqual(item.duplicates, [])
            dsp.execute_resident(item)
        self.assertEqual(len([call for call in host.calls if call[0] == "query"]), 1)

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

    def test_same_context_rerun_reuses_loggers_and_does_not_warn_of_collision(self):
        first, host = self._boot("rerun", owner_tag="same-module#1")
        second, _ = self._boot("rerun", host=host, owner_tag="same-module#2")
        self.assertEqual(second.log.name, "qmt_agent.agent." + second.config.agent_id)
        self.assertIs(first.log, second.log)
        self.assertIs(first.pump.log, second.pump.log)
        self.assertNotIn("DUPLICATE_LOCAL_AGENT_ID", [alert[0] for alert in second._pending_alerts])

        # Context identity, not the owner token, distinguishes a live same-ID collision.
        third, _ = self._boot("rerun", owner_tag="same-module#2")
        self.assertIn("DUPLICATE_LOCAL_AGENT_ID", [alert[0] for alert in third._pending_alerts])

    def test_stopping_bridge_predecessor_does_not_warn_of_collision(self):
        skip_logging = mock.patch.object(qmt_agent.AgentRuntime, "_setup_logging")
        skip_link = mock.patch.object(qmt_agent.AgentLink, "start")
        with skip_logging, skip_link, mock.patch("qmt_agent.threading.Thread"):
            old, old_host = self._boot("stopping-rerun", dispatch_mode="bridge", owner_tag="same-module#1")
            old.begin_shutdown()
            self.assertIs(qmt_agent._get_process_registry()[old.config.agent_id], old)
            new, new_host = self._boot("stopping-rerun", owner_tag="same-module#2")
        self.assertIsNot(old_host, new_host)
        self.assertNotIn("DUPLICATE_LOCAL_AGENT_ID", [alert[0] for alert in new._pending_alerts])

    def test_resident_connect_mode_loopback_register_and_default_blocking(self):
        for mode in ("nonblocking", "auto", "blocking"):
            with self.subTest(mode=mode):
                listener = _Listener()
                self.addCleanup(listener.close)
                rt, _ = self._boot("loopback-" + mode, mode, connect_mode=mode,
                                   gateway_url="tcp://127.0.0.1:%d" % listener.port)
                if mode == "nonblocking":
                    patch = mock.patch.object(SyncTcpTransport, "connect", side_effect=AssertionError("blocking"))
                else:
                    patch = mock.patch.object(SyncTcpTransport, "begin_connect", side_effect=AssertionError("nonblock"))
                with patch as unexpected:
                    deadline = mono() + 1
                    while rt.pump.conn is None and mono() < deadline:
                        rt.pump_once(0)
                    unexpected.assert_not_called()
                self.assertIsNotNone(rt.pump.conn)
                peer = listener.accept()
                register, codec = decode_envelope(recv_frame(peer, MAX_FRAME, lambda: False))
                self.assertEqual(codec, "json")
                self.assertEqual(register["t"], "register")
                self.assertEqual(register["p"]["dispatch_mode"], "resident")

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

                def read_matching(peer, expected_t, timeout_s=2.0):
                    peer.settimeout(0.05)
                    deadline = mono() + timeout_s
                    while mono() < deadline:
                        rt.pump_once(0.01)
                        try:
                            raw = recv_frame(peer, MAX_FRAME, lambda: False)
                        except socket.timeout:
                            continue
                        env, c = decode_envelope(raw)
                        if env["t"] == expected_t:
                            return env, c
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
                rt.link.emit_reliable("order", {"broker_account_id": acct, "account_type": "STOCK"})
                seq = rt.link.aseq
                self.assertGreater(seq, 0)
                ev_env, c_ev = read_matching(peer1, "order")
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

    def test_complete_row_merges_complementary_index_entries(self):
        journal = DispatchJournal()
        _remember_tag(journal)
        cache = OrderCallbackCache(journal)
        domain = {"account_type": "STOCK", "broker_account_id": "A", "exchange": "SH", "symbol": SYMBOL}
        cache.observe(dict(domain, order_id="L1", remark=TAG))
        cache.observe(dict(domain, order_sys_id="B1"))
        cache.observe(dict(domain, order_id="L1", order_sys_id="B1"))
        self.assertEqual(len(cache._rows), 1)
        for row in (dict(domain, order_id="L1"), dict(domain, order_sys_id="B1")):
            cache.backfill(row)
            self.assertEqual((row["order_id"], row["order_sys_id"], row["remark"]), ("L1", "B1", TAG))

    def test_evicted_split_evidence_cannot_be_reused_and_new_tags_still_backfill(self):
        journal = DispatchJournal()
        other = "0123456789B"
        with journal.lock:
            for i, tag in enumerate((TAG, other)):
                journal.put(tag, JOURNAL_DISPATCHING, i, 7, 1, "place_order", 0).t_start_us = 1
        cache = OrderCallbackCache(journal, capacity=1)
        domain = {"account_type": "STOCK", "broker_account_id": "A", "exchange": "SH", "symbol": SYMBOL}
        # The order ID and remark can arrive in separate updates to the same broker order.
        cache.observe(dict(domain, order_id="first", order_sys_id="oldest"))
        cache.observe(dict(domain, order_sys_id="oldest", remark=TAG))
        cache.observe(dict(domain, order_id="next", order_sys_id="second", remark=other))
        got = dict(domain, order_sys_id="second")
        cache.backfill(got)
        self.assertEqual(got["remark"], other)
        cache.observe(dict(domain, order_id="split", order_sys_id="latest", remark=TAG))
        got = dict(domain, order_sys_id="latest")
        cache.backfill(got)
        self.assertNotIn("remark", got)


class TestPhase1aConnect(unittest.TestCase):
    def test_tcp_numeric_addresses_do_not_resolve_and_loopback_refusal(self):
        with mock.patch.object(socket, "getaddrinfo", side_effect=AssertionError("numeric address used DNS")):
            for host, family in (("127.0.0.1", socket.AF_INET), ("::1", socket.AF_INET6)):
                transport = SyncTcpTransport(host, 9)
                transport.begin_connect(mono() + 1)
                self.assertEqual(transport._connect_addrs[0][0], family)
                transport.close("test")
        self._loopback_connect(listening=False)

    def test_tcp_one_shot_loopback_success(self):
        self._loopback_connect(listening=True)

    def _loopback_connect(self, listening):
        socket_type = socket.socket

        class ClientSocket(socket_type):
            def connect_ex(self, addr):
                return super().connect_ex(addr)

        connect_ex = ClientSocket.connect_ex
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
            server.bind(("127.0.0.1", 0))
            if listening:
                server.listen(1)
            transport = SyncTcpTransport(*server.getsockname())
            self.addCleanup(transport.close, "test")
            with mock.patch.object(socket, "socket", ClientSocket), \
                    mock.patch.object(ClientSocket, "connect_ex", autospec=True, side_effect=connect_ex) as call:
                start = mono()
                transport.begin_connect(start + 5)
                try:
                    while transport.poll_connect() == "pending":
                        time.sleep(0.01)
                except ConnectError as exc:
                    if listening:
                        raise
                    self.assertIn(exc.errno, (errno.ECONNREFUSED, 10061))
                    self.assertLess(mono() - start, 4.5)
                else:
                    self.assertTrue(listening, "connected to a non-listening socket")
                call.assert_called_once()

    def test_tcp_pending_so_error_timeout_and_close(self):
        cases = ("success", "winsock_error", "linux_error", "first_ready", "bad_first",
                 "late_ready", "timeout", "close", "extended")
        for case in cases:
            with self.subTest(case=case):
                sock = mock.Mock()
                sock.connect_ex.return_value = 10022 if case == "bad_first" else 10035
                sock.getsockopt.return_value = 0
                pending = ([], [], [])
                writable = ([], [sock], [])
                exceptional = ([], [], [sock])
                with mock.patch.object(transport_tcp, "mono", return_value=1) as clock, \
                        mock.patch.object(socket, "socket", return_value=sock), \
                        mock.patch.object(select, "select", return_value=pending) as poll, \
                        mock.patch.object(transport_tcp, "apply_tcp_sockopts") as sockopts:
                    transport = SyncTcpTransport("127.0.0.1", 7101)
                    transport.begin_connect(2)
                    if case == "bad_first":
                        with self.assertRaises(ConnectError) as failed:
                            transport.poll_connect()
                        self.assertEqual(failed.exception.errno, 10022)
                        poll.assert_not_called()
                    elif case == "first_ready":
                        poll.return_value = writable
                        self.assertEqual(transport.poll_connect(), "connected")
                    else:
                        for _ in range(3):
                            self.assertEqual(transport.poll_connect(), "pending")
                        sock.getsockopt.assert_not_called()
                        if case in ("success", "late_ready"):
                            if case == "late_ready":
                                clock.return_value = 3
                            poll.return_value = writable
                            self.assertEqual(transport.poll_connect(), "connected")
                        elif case in ("winsock_error", "linux_error"):
                            poll.return_value = exceptional if case == "winsock_error" else writable
                            sock.getsockopt.return_value = 10061 if case == "winsock_error" else errno.ECONNREFUSED
                            with self.assertRaises(ConnectError) as failed:
                                transport.poll_connect()
                            self.assertEqual(failed.exception.errno, sock.getsockopt.return_value)
                        elif case == "timeout":
                            clock.return_value = 2
                            with self.assertRaisesRegex(ConnectError, "connect timeout"):
                                transport.poll_connect()
                        elif case == "close":
                            def close_during_poll(*args):
                                transport.close("test")
                                raise ValueError("negative fd")
                            poll.side_effect = close_during_poll
                            with self.assertRaisesRegex(ConnectError, "closed during connect"):
                                transport.poll_connect()
                        else:
                            transport.extend_connect_deadline(0.5)
                            clock.return_value = 2.25
                            self.assertEqual(transport.poll_connect(), "pending")
                    if case in ("success", "late_ready", "first_ready"):
                        sockopts.assert_called_once()
                        sock.settimeout.assert_called_once_with(5.0)
                    if case in ("success", "late_ready", "first_ready", "winsock_error", "linux_error"):
                        sock.getsockopt.assert_called_once_with(socket.SOL_SOCKET, socket.SO_ERROR)
                    sock.connect_ex.assert_called_once()
                    transport.close("cleanup")
                    sock.close.assert_called_once()

    def test_tcp_exceptfds_without_so_error_is_refusal(self):
        sock = mock.Mock()
        sock.connect_ex.return_value = 10035
        sock.getsockopt.return_value = 0
        transport = SyncTcpTransport("127.0.0.1", 7101)
        self.addCleanup(transport.close, "cleanup")
        transport.begin_connect(mono() + 1)
        with mock.patch.object(socket, "socket", return_value=sock), \
                mock.patch.object(select, "select", return_value=([], [], [sock])) as poll:
            with self.assertRaisesRegex(ConnectError, "exceptfds") as failed:
                transport.poll_connect()
        self.assertEqual(failed.exception.errno, errno.ECONNREFUSED)
        sock.connect_ex.assert_called_once()
        poll.assert_called_once_with([], [sock], [sock], 0)
        sock.getsockopt.assert_called_once_with(socket.SOL_SOCKET, socket.SO_ERROR)
        sock.close.assert_called_once()

    def test_tcp_select_import_error_is_enosys_and_critical_once_across_retries(self):
        host = _Host()
        rt = qmt_agent.boot(host, _cfg("phase1a-no-select", connect_mode="nonblocking", **_overrides("no-select")), {})
        self.addCleanup(rt.stop_sync)
        socks = [mock.Mock(), mock.Mock()]
        for sock in socks:
            sock.connect_ex.return_value = 10035
        with mock.patch.dict(sys.modules, {"select": None}), \
                mock.patch.object(socket, "socket", side_effect=socks), \
                mock.patch.object(rt.pump, "_connect_failed", wraps=rt.pump._connect_failed) as failed, \
                self.assertLogs(rt.pump.log.name, "CRITICAL") as logs:
            rt.pump_once(0)
            rt.pump.backoff_until = 0
            rt.pump_once(0)
        self.assertEqual([call[0][1].errno for call in failed.call_args_list], [errno.ENOSYS] * 2)
        self.assertEqual(len(logs.output), 1)
        self.assertIn("select module missing; use npipe://", logs.output[0])
        self.assertIsNone(rt.pump.conn)
        for sock in socks:
            sock.connect_ex.assert_called_once()
            sock.getsockopt.assert_not_called()
            sock.close.assert_called_once()

    def test_next_tcp_address_reuses_the_same_deadline(self):
        refused, working = mock.Mock(), mock.Mock()
        refused.connect_ex.return_value = 10022
        refused.getsockopt.return_value = errno.ECONNREFUSED
        working.connect_ex.return_value = 0
        candidates = [
            (socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", port))
            for port in (1, 2)
        ]
        with mock.patch.object(socket, "getaddrinfo", return_value=candidates):
            with mock.patch.object(socket, "socket", side_effect=(refused, working)):
                with mock.patch.object(transport_tcp, "apply_tcp_sockopts"):
                    transport = SyncTcpTransport("test.invalid", 1)
                    self.addCleanup(transport.close, "test")
                    transport.begin_connect(mono() + 1)
                    self.assertEqual(transport.poll_connect(), "pending")
                    self.assertEqual(transport.poll_connect(), "connected")
                    refused.close.assert_called_once()
                    refused.connect_ex.assert_called_once_with(("127.0.0.1", 1))
                    working.connect_ex.assert_called_once_with(("127.0.0.1", 2))

    def test_hostname_resolution_cache_expires_after_300_seconds(self):
        link = qmt_agent.AgentRuntime(
            AgentConfig(_cfg("phase1a-dns", gateway_url="tcp://localhost:7101")), mock.Mock(),
        ).link
        infos = [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", 7101))]
        with mock.patch.object(transport_tcp, "mono", return_value=1) as clock:
            with mock.patch.object(socket, "getaddrinfo", return_value=infos) as resolve:
                for t in (1, 300.9, 301):
                    clock.return_value = t
                    transport = link._make_transport()
                    transport.begin_connect(t + 1)
                    transport.close("test")
                self.assertEqual(resolve.call_count, 2)

    def test_fake_npfs_busy_poll_not_found_timeout_and_pending_close(self):
        npfs = FakeNpfs()
        io = FakeAgentPipeIo(npfs)
        server = FakePipeServer(npfs, "phase1a-busy")
        try:
            with mock.patch.object(io, "wait_named_pipe", side_effect=AssertionError("wait called")) as wait:
                holder = SyncNamedPipeTransport("phase1a-busy", pipe_io=io)
                self.addCleanup(holder.close, "test")
                holder.connect(1)
                with mock.patch.object(io, "open_pipe", wraps=io.open_pipe) as open_pipe:
                    with mock.patch.object(transport_npipe, "mono", return_value=10) as clock:
                        closed = SyncNamedPipeTransport("phase1a-busy", pipe_io=io)
                        closed.begin_connect(11)
                        self.assertEqual(closed.poll_connect(), "pending")
                        closed.close("test")
                        with self.assertRaisesRegex(ConnectError, "closed during connect"):
                            closed.poll_connect()
                        self.assertEqual(open_pipe.call_count, 1)

                        timed = SyncNamedPipeTransport("phase1a-busy", pipe_io=io)
                        timed.begin_connect(11)
                        self.assertEqual(timed.poll_connect(), "pending")
                        clock.return_value = 11
                        with self.assertRaisesRegex(ConnectError, "connect timeout"):
                            timed.poll_connect()
                        self.assertEqual(open_pipe.call_count, 3)
                        clock.return_value = 10

                        active = SyncNamedPipeTransport("phase1a-busy", pipe_io=io)
                        self.addCleanup(active.close, "test")
                        active.begin_connect(11)
                        self.assertEqual(active.poll_connect(), "pending")
                        active.extend_connect_deadline(0.5)
                        clock.return_value = 11.25
                        self.assertEqual(active.poll_connect(), "pending")
                        server.accept()
                        clock.return_value = 12
                        self.assertEqual(active.poll_connect(), "connected")
                        self.assertEqual(open_pipe.call_count, 6)

                        missing = SyncNamedPipeTransport("phase1a-absent", pipe_io=io)
                        missing.begin_connect(11)
                        with self.assertRaisesRegex(ConnectError, "gateway npipe not listening"):
                            missing.poll_connect()
                        self.assertEqual(open_pipe.call_count, 7)
                wait.assert_not_called()
                active.close("test")
                holder.close("test")
        finally:
            server.close()
        npfs.assert_clean()


class TestPhase1aTemplate(unittest.TestCase):
    def _check_strategy(self, tree):
        functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
        names = (
            "after_init", "handlebar", "qgw_bridge_tick", "account_callback", "order_callback", "deal_callback",
            "position_callback", "orderError_callback", "stop",
        )
        for name in names:
            call = next(node for node in ast.walk(functions[name]) if isinstance(node, ast.Call))
            args = {kw.arg: kw.value for kw in call.keywords}
            self.assertEqual(args["rt"].id, "_RT")
        self.assertEqual(functions["qgw_bridge_tick"].body[0].value.func.attr, "on_timer_tick")
        boot = next(node for node in ast.walk(functions["init"])
                    if isinstance(node, ast.Call) and getattr(node.func, "attr", None) == "boot")
        args = {kw.arg: kw.value for kw in boot.keywords}
        self.assertEqual(ast.literal_eval(args["template_api"]), 2)
        self.assertEqual(args["owner_tag"].id, "_QGW_OWNER")

    def test_template_strategy_has_unique_owner_and_direct_hooks(self):
        source = (ROOT / "qmt_agent" / "entry_template.py").read_text(encoding="utf-8")
        strategy = source.split("# --- QGW-STRATEGY-BEGIN ---")[1].split("# --- QGW-STRATEGY-END ---")[0]
        self._check_strategy(ast.parse(strategy))
        namespace = {"__name__": "same_name"}
        exec(compile(strategy, "strategy", "exec"), namespace)
        owner = namespace["_QGW_OWNER"]
        exec(compile(strategy, "strategy", "exec"), namespace)
        self.assertNotEqual(owner, namespace["_QGW_OWNER"])

    def test_single_file_strategy_and_embedded_modules_parse(self):
        prebuilt = os.environ.get("QGW_PHASE1A_BUNDLE")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(prebuilt) if prebuilt else Path(directory) / "single.py"
            if not prebuilt:
                if sys.version_info < (3, 11):
                    self.skipTest("packager needs the Gateway interpreter; optionally supply QGW_PHASE1A_BUNDLE")
                subprocess.check_call(
                    [sys.executable, str(ROOT / "tools" / "package_agent.py"), "--single-file", "-o", str(path)],
                    stdout=subprocess.DEVNULL,
                )
            tree = ast.parse(path.read_text(encoding="utf-8"))
            self._check_strategy(tree)
            sources = next(node.value for node in tree.body if isinstance(node, ast.Assign)
                           and any(isinstance(t, ast.Name) and t.id == "_QGW_SOURCES" for t in node.targets))
            modules = dict(ast.literal_eval(sources))
            self.assertIn("qmt_agent.ordercache", modules)
            self.assertIn("qmt_agent.driver", modules)
            for name, source in modules.items():
                ast.parse(source, filename=name)
