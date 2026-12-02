# -*- coding: utf-8 -*-
"""qgw_agent_strategy.py — Paste into big-QMT Strategy Editor and run in live mode (§5.10)."""

import sys

QGW_HOME = r"C:\qgw\agent"
if QGW_HOME not in sys.path:
    sys.path.insert(0, QGW_HOME)

import qmt_agent  # noqa: E402

CONFIG_PATH = r"C:\qgw\agent\agent.json"
API_NAMES = (
    "passorder",
    "cancel",
    "get_trade_detail_data",
    "get_unclosed_compacts",
    "get_debt_contract",
)
_AGENT_ID = None


def init(ContextInfo):
    global _AGENT_ID
    rt = qmt_agent.boot(
        ContextInfo,
        CONFIG_PATH,
        qmt_agent.collect_api(globals(), API_NAMES),
        owner_tag=__name__,
    )
    _AGENT_ID = rt.config.agent_id


def handlebar(ContextInfo):
    qmt_agent.on_tick_main(ContextInfo, agent_id=_AGENT_ID)


def account_callback(ContextInfo, accountInfo):
    qmt_agent.on_account(ContextInfo, accountInfo, agent_id=_AGENT_ID)


def order_callback(ContextInfo, orderInfo):
    qmt_agent.on_order(ContextInfo, orderInfo, agent_id=_AGENT_ID)


def deal_callback(ContextInfo, dealInfo):
    qmt_agent.on_deal(ContextInfo, dealInfo, agent_id=_AGENT_ID)


def position_callback(ContextInfo, positionInfo):
    qmt_agent.on_position(ContextInfo, positionInfo, agent_id=_AGENT_ID)


def orderError_callback(ContextInfo, orderArgs, errMsg):
    qmt_agent.on_order_error(ContextInfo, orderArgs, errMsg, agent_id=_AGENT_ID)


def qgw_bridge_tick(ContextInfo):
    qmt_agent.on_tick_main(ContextInfo, agent_id=_AGENT_ID)


def stop(ContextInfo):
    if _AGENT_ID is not None:
        qmt_agent.shutdown(_AGENT_ID, "qmt_stop")
    else:
        qmt_agent.shutdown_all("qmt_stop", owner_tag=__name__)
