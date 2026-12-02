# -*- coding: utf-8 -*-
"""QmtBackend abstract interface and RealQmtBackend adapter (Python 3.6 compatible, §5.11)."""

from qmt_agent.constants import E_QMT_API_UNAVAILABLE
from qmt_agent.methods import RpcError


class QmtBackend(object):
    """Abstract QMT host API backend (implemented by RealQmtBackend and MockQmtBackend)."""

    def set_account(self, broker_account_id):
        raise NotImplementedError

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
        raise NotImplementedError

    def cancel(self, order_sys_id, broker_account_id, account_type):
        raise NotImplementedError

    def get_trade_detail_data(self, broker_account_id, account_type, data_type):
        raise NotImplementedError

    def get_credit_debts(self, broker_account_id):
        raise NotImplementedError

    def subscribe_quote(self, symbol, period, callback):
        raise NotImplementedError

    def unsubscribe_quote(self, sub_id):
        raise NotImplementedError

    def subscribe_whole_quote(self, codes, callback):
        raise NotImplementedError

    def get_instrument_detail(self, symbol):
        raise NotImplementedError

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
        raise NotImplementedError

    def register_timer(self, func_name, period):
        raise NotImplementedError

    def capabilities(self):
        raise NotImplementedError


class RealQmtBackend(QmtBackend):
    """Pure pass-through wrapper around big-QMT ContextInfo and global API functions."""

    def __init__(self, context_info, api_map):
        self._C = context_info
        self._api = dict(api_map)

    def _req(self, name):
        fn = self._api.get(name)
        if fn is None:
            raise RpcError(E_QMT_API_UNAVAILABLE, "QMT API unavailable: %s" % name)
        return fn

    def set_account(self, broker_account_id):
        fn = getattr(self._C, "set_account", None)
        if fn is not None:
            fn(broker_account_id)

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
        fn = self._req("passorder")
        return fn(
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
            self._C,
        )

    def cancel(self, order_sys_id, broker_account_id, account_type):
        fn = self._req("cancel")
        return bool(fn(order_sys_id, broker_account_id, account_type, self._C))

    def get_trade_detail_data(self, broker_account_id, account_type, data_type):
        fn = self._req("get_trade_detail_data")
        return fn(broker_account_id, account_type, data_type)

    def get_credit_debts(self, broker_account_id):
        fn = self._api.get("get_unclosed_compacts")
        if fn is not None:
            return fn(broker_account_id, "CREDIT")
        fn2 = self._api.get("get_debt_contract")
        if fn2 is not None:
            return fn2(broker_account_id)
        raise RpcError(E_QMT_API_UNAVAILABLE, "no credit debt API available")

    def subscribe_quote(self, symbol, period, callback):
        fn = getattr(self._C, "subscribe_quote", None)
        if fn is None:
            raise RpcError(E_QMT_API_UNAVAILABLE, "ContextInfo.subscribe_quote unavailable")
        return fn(symbol, period=period, dividend_type="none", result_type="dict", callback=callback)

    def unsubscribe_quote(self, sub_id):
        fn = getattr(self._C, "unsubscribe_quote", None)
        if fn is None:
            raise RpcError(E_QMT_API_UNAVAILABLE, "ContextInfo.unsubscribe_quote unavailable")
        return fn(sub_id)

    def subscribe_whole_quote(self, codes, callback):
        fn = getattr(self._C, "subscribe_whole_quote", None)
        if fn is None:
            raise RpcError(E_QMT_API_UNAVAILABLE, "ContextInfo.subscribe_whole_quote unavailable")
        return fn(codes, callback=callback)

    def get_instrument_detail(self, symbol):
        fn = getattr(self._C, "get_instrumentdetail", None)
        if fn is None:
            raise RpcError(E_QMT_API_UNAVAILABLE, "ContextInfo.get_instrumentdetail unavailable")
        return fn(symbol)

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
        fn_ex = getattr(self._C, "get_market_data_ex", None)
        if fn_ex is not None:
            return fn_ex(
                fields,
                symbols,
                period=period,
                start_time=start_time,
                end_time=end_time,
                count=count,
                dividend_type=dividend_type,
                fill_data=fill_data,
            )
        fn = getattr(self._C, "get_market_data", None)
        if fn is None:
            raise RpcError(E_QMT_API_UNAVAILABLE, "ContextInfo.get_market_data unavailable")
        return fn(
            fields,
            stock_code=symbols,
            period=period,
            start_time=start_time,
            end_time=end_time,
            count=count,
            dividend_type=dividend_type,
            fill_data=fill_data,
        )

    def register_timer(self, func_name, period):
        fn = getattr(self._C, "run_time", None)
        if fn is not None:
            fn(func_name, period, "2020-01-01 09:00:00")

    def capabilities(self):
        caps = []
        if getattr(self._C, "get_market_data_ex", None) is not None:
            caps.append("get_market_data_ex")
        if self._api.get("get_unclosed_compacts") is not None:
            caps.append("get_unclosed_compacts")
        elif self._api.get("get_debt_contract") is not None:
            caps.append("get_debt_contract")
        return caps
