# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for Phase 2B Batch 3 hybrid callback cache & LRU dedup (T-P2B-20)."""

import sys
import time
import unittest

from qmt_agent.compat import mono
from qmt_agent.mock_backend import MockQmtBackend, _Obj
from qmt_agent.mock_host import MockQmtHost
from tests.agent.host_harness import load_entry_strategy


def _hybrid_cfg(agent_id="p2b-20-hyb"):
    return {
        "agent_id": agent_id,
        "provider": "htsc",
        "gateway_url": "tcp://127.0.0.1:19997",
        "auth_token": "p2b20_hybrid_secret_token_at_least_32_characters_01",
        "accounts": [
            {"broker_account_id": "8880001", "account_type": "STOCK"},
        ],
        "dispatch_mode": "direct",
        "subscribe_thread": "any",
        "trade_callback_mode": "hybrid",
        "gil_switch_interval_s": None,
        "io_timeout_s": 0.2,
        "log_console_level": "OFF",
    }


class TestPhase2BHybridCallbacks(unittest.TestCase):
    def tearDown(self):
        reg = getattr(sys, "_qgw_agents", None)
        if isinstance(reg, dict):
            for aid in list(reg.keys()):
                rt = reg.pop(aid, None)
                if rt is not None:
                    rt.stop_sync("teardown", timeout_s=2.0)

    def test_p2b_20_dual_delivery_lru_dedup_and_bounded_backlog_drain(self):
        cfg = _hybrid_cfg("p2b-20-dedup")
        eng = MockQmtBackend(accounts=cfg["accounts"], bridge_tick_interval_s=0.01, pybind_objects=True)
        eng.set_price("600000.SH", 10.0, bid=10.0, ask=10.0)
        host = MockQmtHost(eng)
        load_entry_strategy(host, cfg)
        try:
            host.run_init(timeout_s=2.0)
            rt = getattr(sys, "_qgw_agents")["p2b-20-dedup"]
            self.assertTrue(rt.main_timer)
            self.assertTrue(eng._auto_trade_callback)

            # Place order -> triggers unreported(48), reported(50), trade, filled(56) on BOTH hook and cache!
            rt.backend.passorder(23, 1101, "8880001", "600000.SH", 11, 10.0, 100, "QGW", 2, "Q11Y700001G")
            # Wait for fill + several timer ticks to drain cache
            deadline = mono() + 2.0
            while mono() < deadline:
                with rt.link.emit_lock:
                    evs = list(rt.link.retx)
                if any(t == "trade" for _s, t, _p in evs) and any(
                    t == "order_update" and p.get("status") == 56 for _s, t, p in evs
                ):
                    break
                time.sleep(0.02)
            # Let extra cache drain ticks run to prove duplicates are NOT re-emitted
            time.sleep(0.1)
            with rt.link.emit_lock:
                evs = list(rt.link.retx)

            # Every trade_id emitted strictly ONCE despite hook + cache dual delivery
            trade_ids = [p["trade_id"] for _s, t, p in evs if t == "trade"]
            self.assertEqual(len(trade_ids), 1)
            # Every (sysid/remark, status, traded_vol, left_vol) emitted strictly ONCE
            order_keys = [
                (
                    p.get("order_sys_id") or p.get("remark"),
                    p.get("status"),
                    p.get("traded_volume"),
                    p.get("left_volume"),
                )
                for _s, t, p in evs
                if t == "order_update"
            ]
            self.assertEqual(len(order_keys), len(set(order_keys)))

            # Verify cache-only delivery works even when hook is dropped!
            eng.drop_next("order", 0)
            cache_only_obj = _Obj(
                m_strAccountID="8880001",
                m_nAccountType=2,
                m_strOrderSysID="CACHE_ONLY_1",
                m_strExchangeID="SH",
                m_strInstrumentID="600000",
                m_nOrderStatus=50,
                m_nVolumeTotalOriginal=100,
                m_nVolumeTraded=0,
                m_nVolumeTotal=100,
                m_strRemark="Q11Y700009X",
            )
            with eng._lock:
                eng._cb_caches["order"].append(cache_only_obj)
            deadline = mono() + 1.5
            found_cache_only = False
            while mono() < deadline:
                with rt.link.emit_lock:
                    if any(p.get("order_sys_id") == "CACHE_ONLY_1" for _s, t, p in rt.link.retx if t == "order_update"):
                        found_cache_only = True
                        break
                time.sleep(0.02)
            self.assertTrue(found_cache_only)
        finally:
            host.run_stop(timeout_s=2.0)
            eng.stop()

    def test_p2b_20_backlog_over_200_drains_across_ticks_without_loss(self):
        cfg = _hybrid_cfg("p2b-20-backlog")
        eng = MockQmtBackend(accounts=cfg["accounts"], bridge_tick_interval_s=10.0)
        host = MockQmtHost(eng)
        load_entry_strategy(host, cfg)
        try:
            host.run_init(timeout_s=2.0)
            rt = getattr(sys, "_qgw_agents")["p2b-20-backlog"]

            # Push 450 distinct order items into cache (requires 3 ticks: 200 + 200 + 50)
            with eng._lock:
                for i in range(450):
                    eng._cb_caches["order"].append(
                        _Obj(
                            m_strAccountID="8880001",
                            m_nAccountType=2,
                            m_strOrderSysID="BLK%04d" % i,
                            m_strExchangeID="SH",
                            m_strInstrumentID="600000",
                            m_nOrderStatus=50,
                            m_nVolumeTotalOriginal=100,
                            m_nVolumeTraded=0,
                            m_nVolumeTotal=100,
                            m_strRemark="Q11Y700%04d" % i,
                        )
                    )

            rt._drain_trade_callback_caches()
            self.assertEqual(len(rt._cb_backlog), 250)
            self.assertEqual(rt.link.aseq_head(), 200)

            rt._drain_trade_callback_caches()
            self.assertEqual(len(rt._cb_backlog), 50)
            self.assertEqual(rt.link.aseq_head(), 400)

            rt._drain_trade_callback_caches()
            self.assertEqual(len(rt._cb_backlog), 0)
            self.assertEqual(rt.link.aseq_head(), 450)
        finally:
            host.run_stop(timeout_s=2.0)
            eng.stop()


if __name__ == "__main__":
    unittest.main()
