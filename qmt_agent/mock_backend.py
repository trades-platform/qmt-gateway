# -*- coding: utf-8 -*-
"""Full-featured MockQmtBackend with M-thread simulation, matching, CREDIT accounting, and fault injection (§5.11)."""

from collections import deque
from datetime import datetime
import random
import threading
import time

from qmt_agent.backend import QmtBackend
from qmt_agent.compat import mono
from qmt_agent.constants import (
    OP_BUY,
    OP_BUY_TO_RETURN,
    OP_COLLATERAL_BUY,
    OP_COLLATERAL_SELL,
    OP_DIRECT_REPAY,
    OP_MARGIN_BUY,
    OP_RETURN_STOCK,
    OP_SELL,
    OP_SELL_TO_REPAY,
    OP_SHORT_SELL,
    STATUS_CANCELED,
    STATUS_JUNK,
    STATUS_PART_CANCEL,
    STATUS_PART_SUCC,
    STATUS_REPORTED,
    STATUS_REPORTED_CANCEL,
    STATUS_SUCCEEDED,
    STATUS_UNREPORTED,
)


class _Obj(object):
    """Simple attribute holder mimicking big-QMT C++ pybind objects."""

    def __init__(self, **kwargs):
        for k, v in kwargs.items():
            setattr(self, k, v)


class _FakeDataFrame(object):
    """Duck-typed DataFrame for testing dataframe_to_table without pandas."""

    def __init__(self, columns, index, rows):
        self.columns = _FakeList(columns)
        self.index = _FakeList(index)
        self.rows = rows
        self.values = _FakeList(rows)


class _FakeList(object):
    def __init__(self, items):
        self._items = items

    def tolist(self):
        return list(self._items)


class MockQmtBackend(QmtBackend):
    """Thread-safe simulated QMT broker backend with M-thread callback serialization & fault injection."""

    def __init__(
        self,
        accounts=None,
        bridge_tick_interval_s=0.02,
        direct_repay_encoding="amount_float_1102",
        alt_attr_names=False,
    ):
        self._lock = threading.RLock()
        self._accounts_cfg = list(accounts or [])
        self._bridge_tick_interval_s = float(bridge_tick_interval_s)
        self._direct_repay_encoding = direct_repay_encoding
        self._alt_attr_names = bool(alt_attr_names)

        self._runtime = None
        self._set_accounts = []
        self.registered_timers = []

        # Broker state
        self._sysid_seq = 100000
        self._trade_seq = 500000
        self._sub_seq = 1
        self._orders = {}  # (broker_account_id, account_type) -> list[dict]
        self._trades = {}  # (broker_account_id, account_type) -> list[dict]
        self._positions = {}  # (broker_account_id, account_type) -> dict[symbol, dict]
        self._assets = {}  # (broker_account_id, account_type) -> dict
        self._debts = {}  # broker_account_id -> list[dict]
        self._mock_px = {}  # symbol -> {"bid": float, "ask": float, "last": float}
        self._instruments = {}  # symbol -> dict
        self._quote_subs = {}  # sub_id -> (symbol, callback)
        self._whole_subs = {}  # sub_id -> (codes, callback)
        self.passorder_calls = []
        self.cancel_calls = []

        # Default initial assets & instruments
        for a in self._accounts_cfg:
            baid = a["broker_account_id"]
            atype = a["account_type"]
            self._init_account_state(baid, atype)

        # Fault injection knobs (§5.11)
        self._drop_next = {}  # kind -> remaining int
        self._delay_ms = {}  # kind -> ms
        self._duplicate_prob = {}  # kind -> prob
        self._reorder_deal_before_order = False
        self._passorder_exc = None
        self._passorder_hang_s = 0.0
        self._order_error_next = None
        self._junk_next = False
        self._remark_max_len = None
        self._hidden_until = {}  # tag -> mono deadline
        self._lose_tags = set()
        self._cancel_return = True
        self._cancel_rejected_by_exchange = False
        self._trade_amount_zero = False
        self._same_sysid_cross_exchange = False
        self._shared_cross_sysid = "SAME8888"
        self._timestamp_index_market_data = False
        self._fill_slices = 1
        self._auto_match = True

        # M-thread simulation
        self._m_cv = threading.Condition(threading.Lock())
        self._m_queue = deque()
        self._m_stop = False
        self._m_thread = None
        self.main_thread_id = None

    def _init_account_state(self, baid, atype):
        key = (baid, atype)
        self._orders.setdefault(key, [])
        self._trades.setdefault(key, [])
        self._positions.setdefault(key, {})
        if atype == "CREDIT":
            self._assets[key] = {
                "m_strAccountID": baid,
                "m_nAccountType": 3,
                "m_dBalance": 2000000.0,
                "m_dAvailable": 1000000.0,
                "m_dFrozenCash": 0.0,
                "m_dMarketValue": 1000000.0,
                "m_dAssureAsset": 1800000.0,
                "m_dTotalDebt": 200000.0,
                "m_dFinDebt": 150000.0,
                "m_dSloDebt": 50000.0,
                "m_dSloMarketValue": 50000.0,
                "m_dPerAssurescaleValue": 10.0,
                "m_dEnableBailBalance": 500000.0,
                "m_dFinMaxQuota": 1000000.0,
                "m_dFinEnableQuota": 850000.0,
                "m_dFinUsedQuota": 150000.0,
                "m_dSloMaxQuota": 500000.0,
                "m_dSloEnableQuota": 450000.0,
                "m_dSloUsedQuota": 50000.0,
                "m_dSloSellBalance": 50000.0,
                "m_dUsedSloSellBalance": 0.0,
                "m_dSurplusSloSellBalance": 50000.0,
                "m_dAssureEnbuyBalance": 1000000.0,
                "m_dFinFee": 100.0,
                "m_dSloFee": 50.0,
                "m_dFetchBalance": 500000.0,
            }
            self._debts.setdefault(baid, [
                {
                    "m_strCompactId": "FIN-001",
                    "m_eCompactType": 0,
                    "m_strExchangeID": "SH",
                    "m_strInstrumentID": "600000",
                    "m_nOpenDate": 20261201,
                    "m_nRetEndDate": 20270601,
                    "m_nBusinessVol": 10000,
                    "m_nRealCompactVol": 10000,
                    "m_dBusinessBalance": 150000.0,
                    "m_dRealCompactBalance": 150000.0,
                    "m_dRealCompactInterest": 100.0,
                },
                {
                    "m_strCompactId": "SLO-001",
                    "m_eCompactType": 1,
                    "m_strExchangeID": "SH",
                    "m_strInstrumentID": "600000",
                    "m_nOpenDate": 20261201,
                    "m_nRetEndDate": 20270601,
                    "m_nBusinessVol": 5000,
                    "m_nRealCompactVol": 5000,
                    "m_dBusinessBalance": 50000.0,
                    "m_dRealCompactBalance": 50000.0,
                    "m_dRealCompactInterest": 50.0,
                },
            ])
        else:
            self._assets[key] = {
                "m_strAccountID": baid,
                "m_nAccountType": 2,
                "m_dBalance": 1000000.0,
                "m_dAvailable": 1000000.0,
                "m_dFrozenCash": 0.0,
                "m_dMarketValue": 0.0,
                "m_dFetchBalance": 1000000.0,
                "m_dPositionProfit": 0.0,
            }

    def attach_runtime(self, runtime):
        self._runtime = runtime
        self.start_main_thread()

    def start_main_thread(self):
        if self._m_thread is not None and self._m_thread.is_alive():
            return
        self._m_stop = False
        t = threading.Thread(target=self._m_loop, name="mock-main", daemon=True)
        self._m_thread = t
        t.start()

    def stop(self):
        self._m_stop = True
        with self._m_cv:
            self._m_cv.notify_all()
        if self._m_thread is not None and self._m_thread.is_alive():
            self._m_thread.join(2.0)

    def _enqueue_m(self, fn, delay_s=0.0):
        due = mono() + max(0.0, float(delay_s))
        with self._m_cv:
            self._m_queue.append((due, fn))
            self._m_cv.notify()

    def _m_loop(self):
        self.main_thread_id = threading.get_ident()
        next_tick = mono() + self._bridge_tick_interval_s
        while not self._m_stop:
            now_m = mono()
            ready = []
            with self._m_cv:
                has_timers = bool(self.registered_timers)
                next_due = next_tick if has_timers else (now_m + 0.05)
                kept = deque()
                while self._m_queue:
                    due, fn = self._m_queue.popleft()
                    if due <= now_m:
                        ready.append(fn)
                    else:
                        kept.append((due, fn))
                        if due < next_due:
                            next_due = due
                self._m_queue = kept
                if not ready and (not has_timers or now_m < next_tick):
                    wait_s = max(0.001, min(0.05, next_due - now_m))
                    self._m_cv.wait(wait_s)
                    continue

            for fn in ready:
                try:
                    fn()
                except Exception:
                    pass

            if self.registered_timers:
                now_m = mono()
                if now_m >= next_tick:
                    next_tick = now_m + self._bridge_tick_interval_s
                    if self._runtime is not None:
                        try:
                            self._runtime.on_tick_main(None)
                        except Exception:
                            pass
            else:
                next_tick = mono() + self._bridge_tick_interval_s

    # ---- Market & configuration helpers ----

    def set_price(self, symbol, last, bid=None, ask=None):
        with self._lock:
            self._mock_px[symbol] = {
                "last": float(last),
                "bid": float(last if bid is None else bid),
                "ask": float(last if ask is None else ask),
            }

    def set_instrument(self, symbol, detail):
        with self._lock:
            self._instruments[symbol] = dict(detail)

    def set_position(self, broker_account_id, account_type, symbol, volume, can_use_volume, last_price=10.0):
        exch = symbol.split(".")[1] if "." in symbol else "SH"
        inst = symbol.split(".")[0] if "." in symbol else symbol
        with self._lock:
            self._positions.setdefault((broker_account_id, account_type), {})[symbol] = {
                "m_strAccountID": broker_account_id,
                "m_nAccountType": 3 if account_type == "CREDIT" else 2,
                "m_strExchangeID": exch,
                "m_strInstrumentID": inst,
                "m_nVolume": int(volume),
                "m_nCanUseVolume": int(can_use_volume),
                "m_nFrozenVolume": max(0, int(volume) - int(can_use_volume)),
                "m_nYesterdayVolume": int(volume),
                "m_dOpenPrice": float(last_price),
                "m_dLastPrice": float(last_price),
                "m_dMarketValue": float(volume) * float(last_price),
                "m_dPositionProfit": 0.0,
            }

    def set_auto_match(self, enabled):
        with self._lock:
            self._auto_match = bool(enabled)

    def set_fill_slices(self, n):
        with self._lock:
            self._fill_slices = max(1, int(n))

    def push_tick(self, symbol, tick_dict):
        with self._lock:
            subs = [(sid, cb) for sid, (s, cb) in self._quote_subs.items() if s == symbol]
            whole = list(self._whole_subs.values())
        for _sid, cb in subs:
            self._enqueue_m(lambda cb=cb, td=dict(tick_dict): cb({symbol: td}))
        for _codes, cb in whole:
            self._enqueue_m(lambda cb=cb, td=dict(tick_dict): cb({symbol: td}))

    def push_whole_ticks(self, data_dict):
        with self._lock:
            whole = list(self._whole_subs.values())
        for _codes, cb in whole:
            self._enqueue_m(lambda cb=cb, d=dict(data_dict): cb(d))

    def inject_external_order(
        self,
        broker_account_id,
        account_type,
        symbol,
        volume,
        price,
        remark="",
        op_type=OP_BUY,
        status=STATUS_REPORTED,
        order_sys_id=None,
    ):
        with self._lock:
            self._sysid_seq += 1
            sysid = order_sys_id or str(self._sysid_seq)
            exch = symbol.split(".")[1] if "." in symbol else "SH"
            inst = symbol.split(".")[0] if "." in symbol else symbol
            rec = {
                "m_strAccountID": broker_account_id,
                "m_nAccountType": 3 if account_type == "CREDIT" else 2,
                "m_strOrderSysID": sysid,
                "m_strExchangeID": exch,
                "m_strInstrumentID": inst,
                "m_nOrderStatus": status,
                "m_dLimitPrice": float(price),
                "m_nVolumeTotalOriginal": int(volume),
                "m_nVolumeTraded": 0,
                "m_nVolumeTotal": int(volume),
                "m_dTradedPrice": 0.0,
                "m_dTradeAmount": 0.0,
                "m_nOpType": op_type,
                "m_strOptName": "买入" if op_type in (OP_BUY, OP_MARGIN_BUY, OP_COLLATERAL_BUY) else "卖出",
                "m_strRemark": remark,
                "m_strCancelInfo": "",
                "m_strInsertDate": "20261202",
                "m_strInsertTime": "093000",
            }
            self._orders.setdefault((broker_account_id, account_type), []).append(rec)
        self._emit_order_cb(rec)
        return sysid

    # ---- Fault Injection API (§5.11) ----

    def drop_next(self, kind, n=1):
        with self._lock:
            self._drop_next[kind] = int(n)

    def delay(self, kind, ms):
        with self._lock:
            self._delay_ms[kind] = int(ms)

    def duplicate(self, kind, prob):
        with self._lock:
            self._duplicate_prob[kind] = float(prob)

    def reorder_deal_before_order(self, enabled=True):
        with self._lock:
            self._reorder_deal_before_order = bool(enabled)

    def passorder_raises(self, exc):
        with self._lock:
            self._passorder_exc = exc

    def passorder_hang(self, seconds):
        with self._lock:
            self._passorder_hang_s = float(seconds)

    def order_error_next(self, msg):
        with self._lock:
            self._order_error_next = msg

    def junk_next(self, enabled=True):
        with self._lock:
            self._junk_next = bool(enabled)

    def set_remark_max_len(self, n):
        with self._lock:
            self._remark_max_len = None if n is None else int(n)

    def hide_from_query(self, tag, seconds):
        with self._lock:
            self._hidden_until[tag.upper()] = mono() + float(seconds)

    def lose_after_passorder(self, tag):
        with self._lock:
            self._lose_tags.add(tag.upper())

    def cancel_returns(self, val):
        with self._lock:
            self._cancel_return = bool(val)

    def cancel_rejected_by_exchange(self, enabled=True):
        with self._lock:
            self._cancel_rejected_by_exchange = bool(enabled)

    def trade_amount_zero(self, enabled=True):
        with self._lock:
            self._trade_amount_zero = bool(enabled)

    def same_sysid_cross_exchange(self, enabled=True, sysid="SAME8888"):
        with self._lock:
            self._same_sysid_cross_exchange = bool(enabled)
            self._shared_cross_sysid = sysid

    def timestamp_index_market_data(self, enabled=True):
        with self._lock:
            self._timestamp_index_market_data = bool(enabled)

    def disconnect_link(self):
        if self._runtime is not None:
            with self._runtime.link.emit_lock:
                conn = self._runtime.link.current
            if conn is not None:
                self._runtime.link.request_disconnect(conn, "mock_fault_disconnect")

    def crash_agent(self):
        if self._runtime is not None:
            self._runtime.begin_shutdown("mock_crash")

    def get_debts_snapshot(self, broker_account_id):
        with self._lock:
            return [dict(d) for d in self._debts.get(broker_account_id, [])]

    def get_orders_snapshot(self, broker_account_id, account_type):
        with self._lock:
            return [dict(o) for o in self._orders.get((broker_account_id, account_type), [])]

    # ---- QmtBackend methods ----

    def set_account(self, broker_account_id):
        with self._lock:
            if broker_account_id not in self._set_accounts:
                self._set_accounts.append(broker_account_id)

    def _account_type_for(self, broker_account_id, op_type):
        for a in self._accounts_cfg:
            if a["broker_account_id"] == broker_account_id:
                if op_type in (
                    OP_COLLATERAL_BUY,
                    OP_COLLATERAL_SELL,
                    OP_MARGIN_BUY,
                    OP_SHORT_SELL,
                    OP_BUY_TO_RETURN,
                    OP_RETURN_STOCK,
                    OP_SELL_TO_REPAY,
                    OP_DIRECT_REPAY,
                ):
                    if a["account_type"] == "CREDIT":
                        return "CREDIT"
                else:
                    return a["account_type"]
        return "CREDIT" if op_type not in (OP_BUY, OP_SELL) else "STOCK"

    def passorder(
        self,
        op_type,
        order_type,
        broker_account_id,
        symbol,
        pr_type,
        price,
        volume,
        strategy_name,
        quick_trade,
        user_order_id,
    ):
        with self._lock:
            self.passorder_calls.append({
                "op_type": op_type,
                "order_type": order_type,
                "broker_account_id": broker_account_id,
                "symbol": symbol,
                "pr_type": pr_type,
                "price": price,
                "volume": volume,
                "strategy_name": strategy_name,
                "quick_trade": quick_trade,
                "user_order_id": user_order_id,
                "thread_id": threading.get_ident(),
            })
            hang_s = self._passorder_hang_s
            self._passorder_hang_s = 0.0
            exc = self._passorder_exc
            self._passorder_exc = None

        if hang_s > 0:
            time.sleep(hang_s)
        if exc is not None:
            raise exc

        with self._lock:
            err_msg = self._order_error_next
            self._order_error_next = None
            junk = self._junk_next
            self._junk_next = False
            remark = str(user_order_id or "")
            if self._remark_max_len is not None:
                remark = remark[: self._remark_max_len]
            if user_order_id and user_order_id.upper() in self._lose_tags:
                return None

            atype = self._account_type_for(broker_account_id, op_type)
            key = (broker_account_id, atype)
            self._orders.setdefault(key, [])
            self._trades.setdefault(key, [])

            if err_msg is not None:
                err_args = _Obj(
                    accountID=broker_account_id,
                    accountType=3 if atype == "CREDIT" else 2,
                    orderCode=symbol,
                    userOrderId=remark,
                    opType=op_type,
                    volume=volume,
                    price=price,
                )
                self._enqueue_m(lambda: self._emit_order_error_cb(err_args, err_msg), delay_s=0.005)
                return None

            if "." in symbol:
                inst, exch = symbol.split(".", 1)
            else:
                inst, exch = symbol, ""

            if self._same_sysid_cross_exchange:
                sysid = self._shared_cross_sysid
            else:
                self._sysid_seq += 1
                sysid = str(self._sysid_seq)

            vol_int = int(volume) if op_type != OP_DIRECT_REPAY else 0
            rec = {
                "m_strAccountID": broker_account_id,
                "m_nAccountType": 3 if atype == "CREDIT" else 2,
                "m_strOrderSysID": "0",  # initial 48 placeholder
                "_real_sysid": sysid,
                "m_strExchangeID": exch,
                "m_strInstrumentID": inst,
                "m_nOrderStatus": STATUS_UNREPORTED,
                "m_dLimitPrice": float(price),
                "m_nVolumeTotalOriginal": vol_int,
                "m_nVolumeTraded": 0,
                "m_nVolumeTotal": vol_int,
                "m_dTradedPrice": 0.0,
                "m_dTradeAmount": 0.0,
                "m_nOrderPriceType": pr_type,
                "m_nOpType": op_type,
                "m_strOptName": _op_name(op_type),
                "m_strRemark": remark,
                "m_strCancelInfo": "",
                "m_strInsertDate": "20261202",
                "m_strInsertTime": "093001",
                "_amount_repay": float(volume) if op_type == OP_DIRECT_REPAY else 0.0,
            }
            self._orders[key].append(rec)

        def _drive():
            self._progress_order(key, rec, junk=junk)

        self._enqueue_m(_drive, delay_s=0.005)
        return None

    def _progress_order(self, key, rec, junk=False):
        baid, atype = key
        # 1) Unreported (48) with placeholder sysid "0"
        self._emit_order_cb(rec)

        with self._lock:
            rec["m_strOrderSysID"] = rec["_real_sysid"]
            if junk:
                rec["m_nOrderStatus"] = STATUS_JUNK
                rec["m_strCancelInfo"] = "mock broker rejected"
                self._emit_order_cb(rec)
                return

            op = rec["m_nOpType"]
            # Handle non-trade credit ops (RETURN_STOCK=30, DIRECT_REPAY=32)
            if op == OP_DIRECT_REPAY:
                rec["m_nOrderStatus"] = STATUS_REPORTED
                self._emit_order_cb(rec)
                self._apply_direct_repay(baid, rec["_amount_repay"])
                rec["m_nOrderStatus"] = STATUS_SUCCEEDED
                self._emit_order_cb(rec)
                return

            if op == OP_RETURN_STOCK:
                rec["m_nOrderStatus"] = STATUS_REPORTED
                self._emit_order_cb(rec)
                self._apply_return_stock(baid, rec["m_strInstrumentID"], rec["m_nVolumeTotalOriginal"])
                rec["m_nOrderStatus"] = STATUS_SUCCEEDED
                self._emit_order_cb(rec)
                return

            rec["m_nOrderStatus"] = STATUS_REPORTED
            sym = (
                "%s.%s" % (rec["m_strInstrumentID"], rec["m_strExchangeID"])
                if rec["m_strExchangeID"]
                else rec["m_strInstrumentID"]
            )
            px_info = self._mock_px.get(sym)
            should_fill = False
            fill_px = rec["m_dLimitPrice"]
            if self._auto_match and px_info is not None:
                is_buy = op in (OP_BUY, OP_COLLATERAL_BUY, OP_MARGIN_BUY, OP_BUY_TO_RETURN)
                if rec["m_nOrderPriceType"] != 11:
                    should_fill = True
                    fill_px = px_info["ask"] if is_buy else px_info["bid"]
                elif is_buy and rec["m_dLimitPrice"] >= px_info["ask"]:
                    should_fill = True
                    fill_px = px_info["ask"]
                elif (not is_buy) and rec["m_dLimitPrice"] <= px_info["bid"]:
                    should_fill = True
                    fill_px = px_info["bid"]
            reorder = self._reorder_deal_before_order
            slices = self._fill_slices

        if not should_fill:
            self._emit_order_cb(rec)
            return

        if not reorder:
            self._emit_order_cb(rec)

        total_vol = rec["m_nVolumeTotalOriginal"]
        chunk = max(1, total_vol // slices)
        rem = total_vol
        while rem > 0:
            qty = rem if rem <= chunk else chunk
            rem -= qty
            self._record_fill(key, rec, qty, fill_px, emit_order=not reorder)

        if reorder:
            self._emit_order_cb(rec)

    def _record_fill(self, key, rec, qty, fill_px, emit_order=True):
        baid, atype = key
        with self._lock:
            self._trade_seq += 1
            tid = "T%d" % self._trade_seq
            amt = 0.0 if self._trade_amount_zero else round(float(fill_px) * int(qty), 4)
            rec["m_nVolumeTraded"] += qty
            rec["m_nVolumeTotal"] = max(0, rec["m_nVolumeTotalOriginal"] - rec["m_nVolumeTraded"])
            add_amt = 0.0 if self._trade_amount_zero else fill_px * qty
            rec["m_dTradeAmount"] = round(rec["m_dTradeAmount"] + add_amt, 4)
            rec["m_dTradedPrice"] = float(fill_px)
            if rec["m_nVolumeTraded"] >= rec["m_nVolumeTotalOriginal"]:
                rec["m_nOrderStatus"] = STATUS_SUCCEEDED
            else:
                rec["m_nOrderStatus"] = STATUS_PART_SUCC

            trec = {
                "m_strAccountID": baid,
                "m_nAccountType": 3 if atype == "CREDIT" else 2,
                "m_strTradeID": tid,
                "m_strOrderSysID": rec["m_strOrderSysID"],
                "m_strExchangeID": rec["m_strExchangeID"],
                "m_strInstrumentID": rec["m_strInstrumentID"],
                "m_dPrice": float(fill_px),
                "m_nVolume": int(qty),
                "m_dTradeAmount": amt,
                "m_dComssion": round(fill_px * qty * 0.0003, 4),
                "m_nOpType": rec["m_nOpType"],
                "m_strOptName": rec["m_strOptName"],
                "m_strRemark": rec["m_strRemark"],
                "m_strTradeDate": "20261202",
                "m_strTradeTime": "093005",
            }
            self._trades[key].append(trec)
            self._update_position_and_debts_on_fill(key, rec, qty, fill_px)

        self._emit_trade_cb(trec)
        if emit_order:
            self._emit_order_cb(rec)

    def _update_position_and_debts_on_fill(self, key, rec, qty, fill_px):
        baid, atype = key
        sym = (
            "%s.%s" % (rec["m_strInstrumentID"], rec["m_strExchangeID"])
            if rec["m_strExchangeID"]
            else rec["m_strInstrumentID"]
        )
        op = rec["m_nOpType"]
        pos_map = self._positions.setdefault(key, {})
        pos = pos_map.get(sym)
        if op in (OP_BUY, OP_COLLATERAL_BUY, OP_MARGIN_BUY):
            if pos is None:
                pos = {
                    "m_strAccountID": baid,
                    "m_nAccountType": 3 if atype == "CREDIT" else 2,
                    "m_strExchangeID": rec["m_strExchangeID"],
                    "m_strInstrumentID": rec["m_strInstrumentID"],
                    "m_nVolume": 0,
                    "m_nCanUseVolume": 0,
                    "m_nFrozenVolume": 0,
                    "m_nYesterdayVolume": 0,
                    "m_dOpenPrice": float(fill_px),
                    "m_dLastPrice": float(fill_px),
                    "m_dMarketValue": 0.0,
                    "m_dPositionProfit": 0.0,
                }
                pos_map[sym] = pos
            pos["m_nVolume"] += qty
            pos["m_dLastPrice"] = float(fill_px)
            pos["m_dMarketValue"] = pos["m_nVolume"] * float(fill_px)
            if op == OP_MARGIN_BUY:
                self._add_debt(baid, 0, rec["m_strExchangeID"], rec["m_strInstrumentID"], qty, qty * fill_px)
        elif op in (OP_SELL, OP_COLLATERAL_SELL, OP_SELL_TO_REPAY):
            if pos is not None:
                pos["m_nVolume"] = max(0, pos["m_nVolume"] - qty)
                pos["m_nCanUseVolume"] = max(0, pos["m_nCanUseVolume"] - qty)
                pos["m_dMarketValue"] = pos["m_nVolume"] * float(fill_px)
            if op == OP_SELL_TO_REPAY:
                self._apply_direct_repay(baid, qty * fill_px)
        elif op == OP_SHORT_SELL:
            self._add_debt(baid, 1, rec["m_strExchangeID"], rec["m_strInstrumentID"], qty, qty * fill_px)
        elif op == OP_BUY_TO_RETURN:
            self._apply_return_stock(baid, rec["m_strInstrumentID"], qty)

    def _add_debt(self, baid, compact_type, exch, inst, qty, amount):
        debts = self._debts.setdefault(baid, [])
        cid = "%s-%d" % ("FIN" if compact_type == 0 else "SLO", len(debts) + 1)
        debts.append({
            "m_strCompactId": cid,
            "m_eCompactType": compact_type,
            "m_strExchangeID": exch,
            "m_strInstrumentID": inst,
            "m_nOpenDate": 20261202,
            "m_nRetEndDate": 20270602,
            "m_nBusinessVol": int(qty),
            "m_nRealCompactVol": int(qty),
            "m_dBusinessBalance": float(amount),
            "m_dRealCompactBalance": float(amount),
            "m_dRealCompactInterest": 0.0,
        })
        self._recompute_credit_asset(baid)

    def _apply_direct_repay(self, baid, amount):
        rem = float(amount)
        for d in self._debts.get(baid, []):
            if d["m_eCompactType"] == 0 and d["m_dRealCompactBalance"] > 0 and rem > 0:
                pay = min(d["m_dRealCompactBalance"], rem)
                d["m_dRealCompactBalance"] = round(d["m_dRealCompactBalance"] - pay, 4)
                rem = round(rem - pay, 4)
        self._recompute_credit_asset(baid)

    def _apply_return_stock(self, baid, inst, qty):
        rem = int(qty)
        for d in self._debts.get(baid, []):
            if d["m_eCompactType"] == 1 and d["m_strInstrumentID"] == inst and d["m_nRealCompactVol"] > 0 and rem > 0:
                ret = min(d["m_nRealCompactVol"], rem)
                orig = max(1, d["m_nRealCompactVol"])
                d["m_dRealCompactBalance"] = round(d["m_dRealCompactBalance"] * (orig - ret) / float(orig), 4)
                d["m_nRealCompactVol"] -= ret
                rem -= ret
        self._recompute_credit_asset(baid)

    def _recompute_credit_asset(self, baid):
        asset = self._assets.get((baid, "CREDIT"))
        if asset is None:
            return
        fin = sum(d["m_dRealCompactBalance"] for d in self._debts.get(baid, []) if d["m_eCompactType"] == 0)
        slo = sum(d["m_dRealCompactBalance"] for d in self._debts.get(baid, []) if d["m_eCompactType"] == 1)
        asset["m_dFinDebt"] = round(fin, 4)
        asset["m_dSloDebt"] = round(slo, 4)
        asset["m_dSloMarketValue"] = round(slo, 4)
        asset["m_dTotalDebt"] = round(fin + slo, 4)

    def cancel(self, order_sys_id, broker_account_id, account_type):
        with self._lock:
            self.cancel_calls.append({
                "order_sys_id": order_sys_id,
                "broker_account_id": broker_account_id,
                "account_type": account_type,
                "thread_id": threading.get_ident(),
            })
            if not self._cancel_return:
                return False
            key = (broker_account_id, account_type)
            target = None
            for rec in self._orders.get(key, []):
                if rec["m_strOrderSysID"] == order_sys_id:
                    target = rec
                    break
            if target is None:
                return False
            reject_cancel = self._cancel_rejected_by_exchange

        def _do_cancel():
            with self._lock:
                st = target["m_nOrderStatus"]
                if st in (STATUS_SUCCEEDED, STATUS_CANCELED, STATUS_PART_CANCEL, STATUS_JUNK):
                    self._emit_order_cb(target)
                    return
                target["m_nOrderStatus"] = STATUS_REPORTED_CANCEL
                self._emit_order_cb(target)
                if reject_cancel:
                    target["m_nOrderStatus"] = STATUS_PART_SUCC if target["m_nVolumeTraded"] > 0 else STATUS_REPORTED
                    self._emit_order_cb(target)
                else:
                    target["m_nOrderStatus"] = STATUS_PART_CANCEL if target["m_nVolumeTraded"] > 0 else STATUS_CANCELED
                    self._emit_order_cb(target)

        self._enqueue_m(_do_cancel, delay_s=0.005)
        return True

    def get_trade_detail_data(self, broker_account_id, account_type, data_type):
        key = (broker_account_id, account_type)
        now_m = mono()
        with self._lock:
            if data_type == "ORDER":
                out = []
                for rec in self._orders.get(key, []):
                    rem = (rec.get("m_strRemark") or "").upper()
                    hide_until = self._hidden_until.get(rem)
                    if hide_until is not None and now_m < hide_until:
                        continue
                    out.append(self._to_obj(rec))
                return out
            if data_type == "DEAL":
                return [self._to_obj(t) for t in self._trades.get(key, [])]
            if data_type == "POSITION":
                return [self._to_obj(p) for p in self._positions.get(key, {}).values()]
            if data_type == "ACCOUNT":
                a = self._assets.get(key)
                return [self._to_obj(a)] if a is not None else []
        return []

    def get_credit_debts(self, broker_account_id):
        with self._lock:
            return [self._to_obj(d) for d in self._debts.get(broker_account_id, [])]

    def subscribe_quote(self, symbol, period, callback):
        with self._lock:
            sid = self._sub_seq
            self._sub_seq += 1
            self._quote_subs[sid] = (symbol, callback)
            return sid

    def unsubscribe_quote(self, sub_id):
        with self._lock:
            self._quote_subs.pop(sub_id, None)

    def subscribe_whole_quote(self, codes, callback):
        with self._lock:
            sid = self._sub_seq
            self._sub_seq += 1
            self._whole_subs[sid] = (list(codes), callback)
            return sid

    def get_instrument_detail(self, symbol):
        with self._lock:
            if symbol in self._instruments:
                return dict(self._instruments[symbol])
            px = self._mock_px.get(symbol, {}).get("last", 10.0)
            return {
                "InstrumentName": "MOCK-" + symbol,
                "PriceTick": 0.01,
                "UpStopPrice": round(px * 1.1, 2),
                "DownStopPrice": round(px * 0.9, 2),
                "PreClose": px,
                "FloatVolume": 100000000,
                "TotalVolume": 200000000,
                "OpenDate": "20100101",
                "InstrumentStatus": 0,
            }

    def get_market_data(
        self,
        fields,
        symbols,
        period,
        start_time,
        end_time,
        count,
        dividend_type,
        fill_data,
    ):
        cols = list(fields) if fields else ["time", "open", "high", "low", "close", "volume"]
        n = count if count and count > 0 else 2
        out = {}
        with self._lock:
            ts_idx = self._timestamp_index_market_data
            for sym in symbols:
                px = self._mock_px.get(sym, {}).get("last", 10.0)
                idx = []
                rows = []
                for i in range(n):
                    if ts_idx:
                        idx.append(datetime(2026, 12, 2, 9, 30 + (i % 30), 0))
                    else:
                        idx.append("20261202%02d%02d00" % (9, 30 + (i % 30)))
                    row = []
                    for c in cols:
                        if c == "time":
                            row.append(1764639000000 + i * 60000)
                        elif c in ("open", "high", "low", "close", "lastPrice", "lastClose"):
                            row.append(px)
                        elif c in ("volume", "amount"):
                            row.append(1000 * (i + 1))
                        else:
                            row.append(0.0)
                    rows.append(row)
                out[sym] = _FakeDataFrame(cols, idx, rows)
        return out

    def register_timer(self, func_name, period):
        with self._lock:
            self.registered_timers.append((func_name, period))
        with self._m_cv:
            self._m_cv.notify()

    def capabilities(self):
        return ["get_market_data_ex", "get_unclosed_compacts"]

    # ---- Callback emitters (with drop / delay / duplicate fault injection) ----

    def _to_obj(self, rec):
        clean = {k: v for k, v in rec.items() if not k.startswith("_")}
        if self._alt_attr_names:
            # Map selected fields to secondary candidate names to test fallback normalization
            if "m_dComssion" in clean:
                clean["m_dCommission"] = clean.pop("m_dComssion")
            if "m_dInstrumentValue" in clean:
                clean["m_dMarketValue"] = clean.pop("m_dInstrumentValue")
        return _Obj(**clean)

    def _should_drop(self, kind):
        with self._lock:
            rem = self._drop_next.get(kind, 0)
            if rem > 0:
                self._drop_next[kind] = rem - 1
                return True
            return False

    def _emit_order_cb(self, rec):
        if self._runtime is None or self._should_drop("order"):
            return
        snap = self._to_obj(rec)
        delay_s = self._delay_ms.get("order", 0) / 1000.0
        dup_p = self._duplicate_prob.get("order", 0.0)
        self._enqueue_m(lambda: self._runtime.on_order(None, snap), delay_s=delay_s)
        if dup_p > 0 and random.random() < dup_p:
            self._enqueue_m(lambda: self._runtime.on_order(None, snap), delay_s=delay_s + 0.002)

    def _emit_trade_cb(self, trec):
        if self._runtime is None or self._should_drop("deal"):
            return
        snap = self._to_obj(trec)
        delay_s = self._delay_ms.get("deal", 0) / 1000.0
        dup_p = self._duplicate_prob.get("deal", 0.0)
        self._enqueue_m(lambda: self._runtime.on_deal(None, snap), delay_s=delay_s)
        if dup_p > 0 and random.random() < dup_p:
            self._enqueue_m(lambda: self._runtime.on_deal(None, snap), delay_s=delay_s + 0.002)

    def _emit_order_error_cb(self, order_args, err_msg):
        if self._runtime is None or self._should_drop("order_error"):
            return
        self._runtime.on_order_error(None, order_args, err_msg)


def _op_name(op_type):
    names = {
        OP_BUY: "证券买入",
        OP_SELL: "证券卖出",
        OP_COLLATERAL_BUY: "担保品买入",
        OP_COLLATERAL_SELL: "担保品卖出",
        OP_MARGIN_BUY: "融资买入",
        OP_SHORT_SELL: "融券卖出",
        OP_BUY_TO_RETURN: "买券还券",
        OP_RETURN_STOCK: "现券还券",
        OP_SELL_TO_REPAY: "卖券还款",
        OP_DIRECT_REPAY: "直接还款",
    }
    return names.get(op_type, "")
