# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for the resident trade pull-diff (Issue #4, qmt_agent/pulldiff.py)."""

import unittest
from unittest import mock

from qmt_agent import AgentRuntime
from qmt_agent.backend import QmtBackend
from qmt_agent.config import AgentConfig, AgentConfigError
from qmt_agent.constants import MSG_ORDER_UPDATE, MSG_TRADE
from qmt_agent.methods import m_place_order, m_query_trades
from qmt_agent import pulldiff as pulldiff_mod
from qmt_agent.pulldiff import TradePullDiff
from qmt_agent.pump import ResidentPump

TOKEN = "pull_diff_secret_token_at_least_32_characters"
A1 = ("8880001", "STOCK")
A2 = ("8880002", "CREDIT")
DAY = "20261209"


def _cfg(**overrides):
    base = {
        "agent_id": "pull-diff-test",
        "provider": "htsc",
        "gateway_url": "tcp://127.0.0.1:9",
        "auth_token": TOKEN,
        "accounts": [
            {"broker_account_id": A1[0], "account_type": A1[1]},
            {"broker_account_id": A2[0], "account_type": A2[1]},
        ],
        "codecs": ["json"],
        "dispatch_mode": "resident",
        "resident_blocking": False,
        "trade_callback_mode": "hybrid",
        "log_console_level": "OFF",
    }
    base.update(overrides)
    return base


def _order(sysid, remark, status, traded=0, left=100, amount=0.0, price=0.0, date=DAY, exch="SH", inst="600000",
           acc=A1[0], cancel_info=""):
    return {
        "m_strAccountID": acc,
        "m_strOrderSysID": sysid,
        "m_strRemark": remark,
        "m_nOrderStatus": status,
        "m_nVolumeTotalOriginal": traded + left,
        "m_nVolumeTraded": traded,
        "m_nVolumeTotal": left,
        "m_dTradeAmount": amount,
        "m_dTradedPrice": price,
        "m_strInsertDate": date,
        "m_strInsertTime": "100428",
        "m_strExchangeID": exch,
        "m_strInstrumentID": inst,
        "m_strInstrumentName": "PF",
        "m_dLimitPrice": 9.7,
        "m_nOpType": 23,
        "m_strCancelInfo": cancel_info,
    }


def _deal(tid, sysid, remark="", price=9.7, vol=100, time_s="100430", date=DAY, exch="SH", inst="600000", acc=A1[0]):
    return {
        "m_strAccountID": acc,
        "m_strTradeID": tid,
        "m_strOrderSysID": sysid,
        "m_strRemark": remark,
        "m_dPrice": price,
        "m_nVolume": vol,
        "m_dTradeAmount": price * vol,
        "m_strTradeDate": date,
        "m_strTradeTime": time_s,
        "m_strExchangeID": exch,
        "m_strInstrumentID": inst,
        "m_strInstrumentName": "PF",
        "m_nOpType": 23,
    }


class _FakeBackend(QmtBackend):
    def __init__(self):
        self.rows = {}
        self.calls = []
        self.fail = set()
        self.cache = {}

    def set(self, acct, data_type, rows):
        self.rows[(acct[0], acct[1], data_type)] = list(rows)

    def get_trade_detail_data(self, broker_account_id, account_type, data_type):
        key = (broker_account_id, account_type, data_type)
        self.calls.append(key)
        if key in self.fail:
            raise RuntimeError("trade subsystem not ready")
        return list(self.rows.get(key, []))

    def has_api(self, canonical):
        return True

    def drain_callback_cache(self, kind):
        return self.cache.pop(kind, [])

    def set_auto_trade_callback(self, enabled):
        pass

    def set_account(self, broker_account_id):
        pass

    def passorder(self, *args):
        self.placed = args


class _Clock(object):
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t

    def advance(self, dt):
        self.t += dt
        return self.t


class _PullTestBase(unittest.TestCase):
    def make(self, **overrides):
        self.be = _FakeBackend()
        self.rt = AgentRuntime(AgentConfig(_cfg(**overrides)), self.be)
        self.clock = _Clock()
        self.pull = TradePullDiff(self.rt, clock=self.clock)
        self.rt.pull = self.pull
        return self.pull

    def events(self, etype=None):
        out = [(e[1], e[2]) for e in self.rt.link.retx]
        if etype is not None:
            out = [p for t, p in out if t == etype]
        return out

    def pull_all(self, dt=1.0):
        self.clock.advance(dt)
        return self.pull.maybe_pull()


class TestPullDiffOrders(_PullTestBase):
    def test_seed_absorbs_then_new_order_emits_once(self):
        pull = self.make()
        self.be.set(A1, "ORDER", [_order("100", "Q0000000001", 56, traded=100, left=0)])
        self.be.set(A1, "DEAL", [_deal("T1", "100")])
        pull.seed_all()
        self.assertEqual(self.events(), [])
        self.assertEqual(pull.stats()["seeded"], 2)
        self.be.set(A1, "ORDER", [
            _order("100", "Q0000000001", 56, traded=100, left=0),
            _order("101", "Q11YE00002A", 50),
        ])
        self.pull_all()
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual([(o["order_sys_id"], o["status"], o["account_type"]) for o in orders], [("101", 50, "STOCK")])
        self.pull_all()
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), 1)

    def test_unchanged_rows_skip_normalize(self):
        pull = self.make()
        rows = [_order(str(100 + i), "", 56, traded=100, left=0) for i in range(50)]
        rows.append(_order("200", "", 56, traded=100, left=0, amount=float("nan")))  # NaN never defeats row_cache
        self.be.set(A1, "ORDER", rows)
        pull.seed_all()
        st = pull._accts[A1]
        self.assertEqual((st.pulls, st.cost_ewma), (0, 0.0))  # the cold seed scan never feeds the cost EWMA
        with mock.patch.object(pulldiff_mod, "normalize_order", wraps=pulldiff_mod.normalize_order) as norm:
            self.pull_all()
            self.pull_all()
        self.assertEqual(norm.call_count, 0)
        self.assertEqual(st.pulls, 2)

    def test_traded_amount_only_completion_is_emitted(self):
        pull = self.make()
        self.be.set(A1, "ORDER", [_order("100", "QA", 55, traded=100, left=100, amount=0.0)])
        pull.seed_all()
        self.be.set(A1, "ORDER", [_order("100", "QA", 55, traded=100, left=100, amount=970.0, price=9.7)])
        self.pull_all()
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual(len(orders), 1)
        self.assertEqual(orders[0]["traded_amount"], 970.0)

    def test_remark_to_sysid_migration_keeps_one_slot(self):
        pull = self.make()
        pull.seed_all()
        self.be.set(A1, "ORDER", [_order("", "Q11YE00002A", 48)])
        self.pull_all()
        self.be.set(A1, "ORDER", [_order("136482", "Q11YE00002A", 50)])
        self.pull_all()
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual([(o["order_sys_id"], o["status"]) for o in orders], [(None, 48), ("136482", 50)])
        st = pull._accts[A1]
        self.assertEqual(list(st.orders), [(DAY, "SH", "136482")])
        self.assertEqual(pull.migrations, 1)
        self.pull_all()
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), 2)

    def test_same_state_sysid_fill_in_is_emitted(self):
        pull = self.make()
        pull.seed_all()
        self.be.set(A1, "ORDER", [_order("", "Q11YE00007W", 50)])
        self.pull_all()
        # The counter fills in the contract number without any other change: it must still reach the gateway
        self.be.set(A1, "ORDER", [_order("136483", "Q11YE00007W", 50)])
        self.pull_all()
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual([(o["order_sys_id"], o["status"]) for o in orders], [(None, 50), ("136483", 50)])
        self.assertEqual(list(pull._accts[A1].orders), [(DAY, "SH", "136483")])
        self.assertEqual(pull.migrations, 1)
        self.pull_all()
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), 2)

    def test_junk_without_sysid_is_emitted_by_remark(self):
        pull = self.make()
        pull.seed_all()
        self.be.set(A1, "ORDER", [_order("0", "Q11YE00003X", 57, left=0, cancel_info="price out of band")])
        self.pull_all()
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual(len(orders), 1)
        self.assertEqual((orders[0]["status"], orders[0]["order_sys_id"], orders[0]["remark"]),
                         (57, None, "Q11YE00003X"))
        self.assertEqual(orders[0]["cancel_info"], "price out of band")

    def test_order_traded_volume_never_synthesizes_trade(self):
        pull = self.make()
        self.be.set(A1, "ORDER", [_order("100", "QA", 50)])
        pull.seed_all()
        self.be.set(A1, "ORDER", [_order("100", "QA", 55, traded=50, left=50, amount=485.0)])
        self.pull_all()
        self.be.set(A1, "ORDER", [_order("100", "QA", 56, traded=100, left=0, amount=970.0)])
        self.pull_all()
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), 2)
        self.assertEqual(self.events(MSG_TRADE), [])

    def test_cross_day_sysid_reuse_and_empty_snapshot(self):
        pull = self.make()
        self.be.set(A1, "ORDER", [_order("1", "QOLD", 56, traded=100, left=0, date="20261208")])
        pull.seed_all()
        # Empty snapshot (host hiccup) never clears the baseline
        self.be.set(A1, "ORDER", [])
        self.pull_all()
        self.assertEqual(len(pull._accts[A1].orders), 1)
        # Next day: yesterday's row still listed + a new order reusing sysid "1"
        self.be.set(A1, "ORDER", [
            _order("1", "QOLD", 56, traded=100, left=0, date="20261208"),
            _order("1", "QNEW", 50, date="20261209"),
        ])
        self.pull_all()
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual([(o["remark"], o["insert_date"]) for o in orders], [("QNEW", "20261209")])
        # Yesterday's row disappears -> purged, never re-emitted
        self.be.set(A1, "ORDER", [_order("1", "QNEW", 50, date="20261209")])
        self.pull_all()
        self.assertEqual(list(pull._accts[A1].orders), [("20261209", "SH", "1")])
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), 1)

    def test_delayed_seed_absorbs_foreign_but_emits_local_placement(self):
        pull = self.make()
        self.be.fail.add((A1[0], A1[1], "ORDER"))
        pull.seed_all()
        self.assertFalse(pull._accts[A1].seeded)
        self.assertTrue(pull._accts[A2].seeded)
        self.be.fail.clear()
        self.rt.link.aseq = 0
        m_place_order(self.rt, {
            "op_type": 23, "order_type": 1101, "broker_account_id": A1[0], "account_type": A1[1],
            "symbol": "600000.SH", "pr_type": 11, "price": 9.7, "volume": 100, "strategy_name": "s",
            "quick_trade": 2, "broker_tag": "Q11YE00002A",
        })
        self.be.set(A1, "ORDER", [_order("200", "MANUAL", 50), _order("201", "Q11YE00002A", 50)])
        self.be.set(A1, "DEAL", [_deal("T9", "200", "MANUAL"), _deal("T10", "201", "Q11YE00002A")])
        self.pull_all()
        self.assertTrue(pull._accts[A1].seeded)
        self.assertEqual([o["remark"] for o in self.events(MSG_ORDER_UPDATE)], ["Q11YE00002A"])
        self.assertEqual([d["trade_id"] for d in self.events(MSG_TRADE)], ["T10"])
        self.assertNotIn("Q11YE00002A", pull._local_tags)

    def test_place_not_seen_alert_once(self):
        pull = self.make(trade_pull_place_unseen_s=10.0)
        pull.seed_all()
        pull.note_placed("Q11YE00005Z", A1[0], A1[1])
        self.pull_all(5.0)
        self.assertEqual(pull.place_not_seen, 0)
        self.pull_all(6.0)
        alerts = [a for a in self.rt._deferred_alerts if a[0] == "PLACE_NOT_SEEN"]
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0][3]["broker_tag"], "Q11YE00005Z")
        self.assertNotIn("broker_account_id", alerts[0][3])
        self.assertEqual(alerts[0][3]["broker_account_mask"], "***0001")
        self.assertNotIn(A1[0], repr(alerts[0]))
        self.pull_all(20.0)
        self.assertEqual(pull.place_not_seen, 1)

    def test_failed_passorder_forgets_local_tag(self):
        pull = self.make()

        def boom(*args):
            raise RuntimeError("host rejected")

        self.be.passorder = boom
        with self.assertRaises(RuntimeError):
            m_place_order(self.rt, {
                "op_type": 23, "order_type": 1101, "broker_account_id": A1[0], "account_type": A1[1],
                "symbol": "600000.SH", "pr_type": 11, "price": 9.7, "volume": 100, "strategy_name": "s",
                "quick_trade": 2, "broker_tag": "Q11YE00006Y",
            })
        self.assertEqual(len(pull._local_tags), 0)

    def test_host_error_on_one_account_is_isolated(self):
        pull = self.make()
        pull.seed_all()
        self.be.fail.add((A1[0], A1[1], "ORDER"))
        self.be.set(A2, "ORDER", [_order("300", "QC", 50, acc=A2[0])])
        self.assertEqual(self.pull_all(), 2)
        self.assertEqual([o["broker_account_id"] for o in self.events(MSG_ORDER_UPDATE)], [A2[0]])
        self.assertGreaterEqual(pull.errors, 1)
        self.assertTrue(any(a[0] == "TRADE_PULL_ERROR" for a in self.rt._deferred_alerts))
        st = pull._accts[A1]
        self.assertGreater(st.next_due, self.clock())

    def test_tiers_open_idle_and_hot(self):
        pull = self.make()
        self.be.set(A1, "ORDER", [_order("100", "QA", 50)])
        pull.seed_all()
        now = self.clock()
        self.assertAlmostEqual(pull._accts[A1].next_due - now, 0.080, places=6)
        self.assertAlmostEqual(pull._accts[A2].next_due - now, 0.300, places=6)
        pull.on_trade_rpc({"broker_account_id": A2[0], "account_type": A2[1]}, now)
        self.assertAlmostEqual(pull._accts[A2].next_due - now, 0.015, places=6)
        self.clock.advance(0.015)
        self.assertEqual(pull.maybe_pull(), 1)
        self.assertAlmostEqual(pull._accts[A2].next_due - self.clock(), 0.020, places=6)
        self.clock.advance(6.0)
        pull.maybe_pull()
        self.assertAlmostEqual(pull._accts[A2].next_due - self.clock(), 0.300, places=6)


class TestPullDiffDeals(_PullTestBase):
    def test_anonymous_fills_match_query_trades_numbering(self):
        pull = self.make()
        pull.seed_all()
        rows = [_deal("", "100", "QA"), _deal("", "100", "QA"), _deal("T7", "100", "QA")]
        self.be.set(A1, "DEAL", rows)
        self.pull_all()
        ids = [d["trade_id"] for d in self.events(MSG_TRADE)]
        q = m_query_trades(self.rt, {"broker_account_id": A1[0], "account_type": A1[1]})
        self.assertEqual(ids, [t["trade_id"] for t in q["trades"]])
        self.assertEqual(len(set(ids)), 3)
        self.assertTrue(ids[1].endswith(":2"))
        self.pull_all()
        self.assertEqual(len(self.events(MSG_TRADE)), 3)


class TestPullDiffPushTakeover(_PullTestBase):
    def _push_order(self, sysid, remark, status, **kw):
        norm = self.rt._normalize_order(_order(sysid, remark, status, **kw))
        return self.rt._emit_order_norm(norm, "cache")

    def test_stale_snapshot_never_emitted_and_gap_filled_after_grace(self):
        pull = self.make()
        self.be.set(A1, "ORDER", [_order("100", "QA", 50)])
        pull.seed_all()
        # Push delivers 50 -> 51 -> 50 (cancel rejected); the account turns push_active
        self.assertTrue(self._push_order("100", "QA", 51))
        self.assertTrue(self._push_order("100", "QA", 50))
        self.assertTrue(pull._accts[A1].push_active)
        n_push = len(self.events(MSG_ORDER_UPDATE))
        # Host snapshot lags with a stale 51: pending only, then catches up -> never emitted
        self.be.set(A1, "ORDER", [_order("100", "QA", 51)])
        self.pull_all(0.1)
        self.be.set(A1, "ORDER", [_order("100", "QA", 50)])
        self.pull_all(5.0)
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), n_push)
        self.assertEqual(pull._accts[A1].pending, {})
        # A transition push never delivered (fill) persists >= grace -> one gap-fill
        self.be.set(A1, "ORDER", [_order("100", "QA", 56, traded=100, left=0, amount=970.0)])
        self.pull_all(0.1)
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), n_push)
        self.pull_all(1.0)
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), n_push)
        self.pull_all(2.5)
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual(len(orders), n_push + 1)
        self.assertEqual(orders[-1]["status"], 56)
        self.assertEqual(pull.gapfills, 1)
        self.pull_all(5.0)
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), n_push + 1)

    def test_push_revert_missed_by_push_is_gap_filled_from_unchanged_row(self):
        pull = self.make()
        self.be.set(A1, "ORDER", [_order("100", "QA", 50)])
        pull.seed_all()
        # Push shipped 51 but never the 50 revert; the host row stays unchanged at 50
        self.assertTrue(self._push_order("100", "QA", 51))
        self.pull_all(0.1)
        self.pull_all(3.5)
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual([o["status"] for o in orders], [51, 50])

    def test_deals_under_push(self):
        pull = self.make()
        pull.seed_all()
        self._push_order("100", "QA", 50)
        self.be.set(A1, "DEAL", [_deal("T1", "100", "QA"), _deal("", "100", "QA")])
        self.pull_all(0.5)
        self.assertEqual(self.events(MSG_TRADE), [])
        self.pull_all(3.5)
        trades = self.events(MSG_TRADE)
        self.assertEqual([d["trade_id"] for d in trades], ["T1"])
        self.pull_all(5.0)
        self.assertEqual(len(self.events(MSG_TRADE)), 1)

    def test_push_delivered_deal_is_never_gap_filled(self):
        pull = self.make()
        pull.seed_all()
        norm = self.rt._normalize_deal(_deal("T1", "100", "QA"))
        self.assertTrue(self.rt._emit_deal_norm(norm, "cache"))
        self.be.set(A1, "DEAL", [_deal("T1", "100", "QA")])
        self.pull_all(0.5)
        self.pull_all(5.0)
        self.assertEqual(len(self.events(MSG_TRADE)), 1)

    def test_pull_strong_trade_suppresses_following_cache_copy(self):
        pull = self.make()
        pull.seed_all()
        self.be.set(A1, "DEAL", [_deal("T1", "100", "QA")])
        self.pull_all()
        self.assertEqual(len(self.events(MSG_TRADE)), 1)
        norm = self.rt._normalize_deal(_deal("T1", "100", "QA"))
        self.assertFalse(self.rt._emit_deal_norm(norm, "cache"))
        self.assertEqual(len(self.events(MSG_TRADE)), 1)

    def test_hooks_mode_shares_strong_trade_dedup_with_pull(self):
        pull = self.make(trade_callback_mode="hooks")
        pull.seed_all()
        self.be.set(A1, "DEAL", [_deal("T1", "100", "QA")])
        self.pull_all()
        self.assertFalse(self.rt._emit_deal_norm(self.rt._normalize_deal(_deal("T1", "100", "QA")), "hook"))
        self.assertTrue(self.rt._emit_deal_norm(self.rt._normalize_deal(_deal("T2", "100", "QA")), "hook"))
        self.be.set(A1, "DEAL", [_deal("T1", "100", "QA"), _deal("T2", "100", "QA")])
        self.pull_all(0.5)
        self.pull_all(5.0)
        self.assertEqual([d["trade_id"] for d in self.events(MSG_TRADE)], ["T1", "T2"])

    def test_shared_remark_external_orders_never_cross_pollute(self):
        pull = self.make()
        o1 = (DAY, "SH", "101")
        self.be.set(A1, "ORDER", [_order("101", "GRID_V1", 56, traded=100, left=0)])
        pull.seed_all()
        st = pull._accts[A1]
        # Native strategies stamp every order with strategyName: O2 (and a not-yet-reported O3) share O1's remark
        # and reach the agent by push before any pull saw them
        self.assertTrue(self._push_order("102", "GRID_V1", 50))
        self.assertTrue(self._push_order("", "GRID_V1", 48, inst="600001"))
        self.assertEqual(st.emitted[o1][0], 56)
        self.assertEqual(st.emitted[(DAY, "SH", "102")][0], 50)
        self.assertEqual(st.emitted[(DAY, "SH", "R:GRID_V1")][0], 48)
        n_push = len(self.events(MSG_ORDER_UPDATE))
        self.be.set(A1, "ORDER", [
            _order("101", "GRID_V1", 56, traded=100, left=0),
            _order("102", "GRID_V1", 50),
            _order("", "GRID_V1", 48, inst="600001"),
        ])
        self.pull_all(0.1)
        self.pull_all(3.5)
        self.pull_all(3.5)
        self.assertEqual(len(self.events(MSG_ORDER_UPDATE)), n_push)
        self.assertEqual((pull.gapfills, st.pending), (0, {}))

    def test_sh_sz_same_sysid_and_trade_id_stay_apart(self):
        pull = self.make()
        sh, sz = (DAY, "SH", "100"), (DAY, "SZ", "100")
        self.be.set(A1, "ORDER", [_order("100", "QSH", 50), _order("100", "QSZ", 50, exch="SZ", inst="000001")])
        pull.seed_all()
        st = pull._accts[A1]
        # A date-less push of SH 100 lands on SH, never on SZ (whichever market was indexed last)
        self.assertTrue(self._push_order("100", "QSH", 51, date=""))
        self.assertEqual((st.emitted[sh][0], st.emitted[sz][0]), (51, 50))
        # An exchange-less push of a sysid both markets hold resolves to neither
        pull.observe_push("order", {
            "broker_account_id": A1[0], "account_type": A1[1], "order_sys_id": "100", "remark": "",
            "insert_date": DAY, "exchange": "", "status": 54,
        })
        self.assertEqual((st.emitted[sh][0], st.emitted[sz][0]), (51, 50))
        # SH deal 1/100 came by push; SZ's identically numbered fill was missed by push and must be gap-filled
        self.assertTrue(self.rt._emit_deal_norm(self.rt._normalize_deal(_deal("1", "100", "QSH")), "cache"))
        self.be.set(A1, "ORDER", [
            _order("100", "QSH", 51),
            _order("100", "QSZ", 56, traded=100, left=0, amount=970.0, exch="SZ", inst="000001"),
        ])
        self.be.set(A1, "DEAL", [_deal("1", "100", "QSH"), _deal("1", "100", "QSZ", exch="SZ", inst="000001")])
        self.pull_all(0.5)
        self.assertEqual(len(self.events(MSG_TRADE)), 1)
        self.pull_all(3.5)
        self.pull_all(5.0)
        trades = self.events(MSG_TRADE)
        self.assertEqual([(d["trade_id"], d["exchange"]) for d in trades], [("1", "SH"), ("1", "SZ")])
        gap = [(o["exchange"], o["status"]) for o in self.events(MSG_ORDER_UPDATE)]
        self.assertEqual(gap, [("SH", 51), ("SZ", 56)])

    def test_cross_night_reused_trade_id_is_gap_filled_not_swallowed(self):
        d1, d2 = "20261208", "20261209"
        pull = self.make()
        self.be.set(A1, "DEAL", [_deal("T0", "99", "QOLD", date=d1)])
        pull.seed_all()
        # Day 1 under push: T1 dated, T2 without trade_date; the pull sees both and never re-emits them
        self.assertTrue(self.rt._emit_deal_norm(self.rt._normalize_deal(_deal("T1", "100", "QA", date=d1)), "cache"))
        t2 = self.rt._normalize_deal(_deal("T2", "101", "QB", date=d1))
        t2["trade_date"] = ""
        self.assertTrue(self.rt._emit_deal_norm(t2, "cache"))
        self.be.set(A1, "DEAL", [
            _deal("T0", "99", "QOLD", date=d1), _deal("T1", "100", "QA", date=d1), _deal("T2", "101", "QB", date=d1),
        ])
        self.pull_all(0.5)
        self.pull_all(5.0)
        self.assertEqual(len(self.events(MSG_TRADE)), 2)
        # Day 2: the counter reuses T1/100 and T2/101, push misses both -> each is gap-filled exactly once
        self.be.set(A1, "DEAL", [
            _deal("T1", "100", "QC", date=d2, time_s="093001"), _deal("T2", "101", "QD", date=d2, time_s="093002"),
        ])
        self.pull_all(0.5)
        self.assertEqual(len(self.events(MSG_TRADE)), 2)
        self.pull_all(3.5)
        self.pull_all(5.0)
        trades = self.events(MSG_TRADE)[2:]
        self.assertEqual([(d["trade_id"], d["trade_date"]) for d in trades], [("T1", d2), ("T2", d2)])

    def test_dateless_sysid_push_after_placeholder_is_not_regap_filled(self):
        pull = self.make()
        pull.seed_all()
        self.assertTrue(self._push_order("", "Q11YE00008V", 48))
        self.be.set(A1, "ORDER", [_order("", "Q11YE00008V", 48)])
        self.pull_all(0.5)
        self.assertIn((DAY, "SH", "R:Q11YE00008V"), pull._accts[A1].orders)
        self.assertTrue(self._push_order("136484", "Q11YE00008V", 50, date=""))
        self.be.set(A1, "ORDER", [_order("136484", "Q11YE00008V", 50)])
        self.pull_all(0.5)
        self.pull_all(3.5)
        self.pull_all(3.5)
        orders = self.events(MSG_ORDER_UPDATE)
        self.assertEqual([(o["order_sys_id"], o["status"]) for o in orders], [(None, 48), ("136484", 50)])
        self.assertEqual(pull.gapfills, 0)
        self.assertEqual(list(pull._accts[A1].emitted), [(DAY, "SH", "136484")])


class TestPullDiffPump(_PullTestBase):
    class _Conn(object):
        def __init__(self, live=True):
            self.live = live

            class _Sched(object):
                def has_pending(self):
                    return False

            self.sched = _Sched()

    def _pump(self):
        pump = ResidentPump(self.rt)
        self.rt.pump = pump
        return pump

    def test_pump_ticks_are_throttled_by_pull_timers(self):
        pull = self.make()
        pull.seed_all()
        pump = self._pump()
        pump.conn = self._Conn()
        base = len(self.be.calls)
        for _i in range(1000):  # e.g. a sys.ping storm: 1000 pump ticks within 100ms
            self.clock.advance(0.0001)
            pump._drain_trade_events()
        self.assertEqual(len(self.be.calls) - base, 0)
        for _i in range(1000):  # 10s of 10ms ticks, no open orders -> IDLE 300ms per account
            self.clock.advance(0.01)
            pump._drain_trade_events()
        self.assertLessEqual(len(self.be.calls) - base, 2 * 2 * 34)

    def test_wait_deadline_and_disconnect_pause_without_reseed(self):
        pull = self.make()
        self.be.set(A1, "ORDER", [_order("100", "QA", 50)])
        pull.seed_all()
        pump = self._pump()
        pump.next_hb_due = 1e12
        pump.conn = self._Conn(live=True)
        self.assertLessEqual(pump._compute_recv_wait_s(self.clock(), 0.2), 0.0801)
        pump.conn = None
        pump.backoff_until = self.clock() + 5.0
        before = len(self.be.calls)
        self.be.set(A1, "ORDER", [_order("100", "QA", 56, traded=100, left=0)])
        for _i in range(50):
            self.clock.advance(0.1)
            pump._drain_trade_events()
        self.assertEqual(len(self.be.calls), before)
        self.assertEqual(self.events(), [])
        # Same instance reconnects: baseline kept (no re-seed), the offline change is emitted exactly once
        pump.conn = self._Conn(live=True)
        self.clock.advance(0.1)
        pump._drain_trade_events()
        self.assertEqual([o["status"] for o in self.events(MSG_ORDER_UPDATE)], [56])

    def test_trade_rpc_marks_only_its_account_hot_and_never_pulls_inline(self):
        pull = self.make()
        pull.seed_all()
        pump = self._pump()
        pump.conn = self._Conn()

        class _Item(object):
            params = {"broker_account_id": A1[0], "account_type": A1[1]}

        now = self.clock()
        before = len(self.be.calls)
        pump._mark_hot(now, _Item())
        pump._drain_trade_events()
        self.assertEqual(len(self.be.calls), before)
        self.assertAlmostEqual(pull._accts[A1].next_due - now, 0.015, places=6)
        self.assertGreater(pull._accts[A2].next_due - now, 0.1)
        # The inline drain after a trade RPC (allow_pull=False) never pulls, even for an account already due
        self.clock.advance(1.0)
        pump._drain_trade_events(allow_pull=False)
        self.assertEqual(len(self.be.calls), before)
        pump._drain_trade_events()
        self.assertEqual(len(self.be.calls), before + 4)


class TestPullDiffConfig(unittest.TestCase):
    def test_mode_defaults_and_start(self):
        self.assertEqual(AgentConfig(_cfg()).trade_pull_mode, "auto")
        with self.assertRaisesRegex(AgentConfigError, "removed"):
            AgentConfig(_cfg(dispatch_mode="direct"))
        with self.assertRaisesRegex(AgentConfigError, "removed"):
            AgentConfig(_cfg(dispatch_mode="direct", trade_pull_mode="auto"))
        with self.assertRaises(Exception):
            AgentConfig(_cfg(trade_pull_mode="always"))
        be = _FakeBackend()
        rt = AgentRuntime(AgentConfig(_cfg(trade_pull_mode="off")), be)
        rt._start_trade_pull()
        self.assertIsNone(rt.pull)
        self.assertEqual(be.calls, [])
        rt2 = AgentRuntime(AgentConfig(_cfg()), be)
        rt2._start_trade_pull()
        self.assertIsNotNone(rt2.pull)
        self.assertEqual(len(be.calls), 4)
        self.assertEqual(rt2.pull.stats()["seeded"], 2)


if __name__ == "__main__":
    unittest.main()
