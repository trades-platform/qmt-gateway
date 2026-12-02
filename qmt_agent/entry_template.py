# -*- coding: utf-8 -*-
"""qgw_agent_strategy.py — Paste into big-QMT Strategy Editor and run in live mode (§4.2, §5.10)."""

# --- QGW-PACKAGE-PRELUDE-BEGIN ---
import sys

QGW_HOME = r"C:\qgw\agent"
if QGW_HOME not in sys.path:
    sys.path.insert(0, QGW_HOME)

import qmt_agent  # noqa: E402
# --- QGW-PACKAGE-PRELUDE-END ---

# --- QGW-STRATEGY-BEGIN ---
INLINE_CONFIG = {
    "agent_id": "htsc-01",
    "provider": "htsc",
    "gateway_url": "tcp://127.0.0.1:7101",
    "auth_token": "<>=32 chars>",
    "accounts": [
        {"broker_account_id": "8880001", "account_type": "STOCK"},
        {"broker_account_id": "8880002", "account_type": "CREDIT"},
    ],
    "codecs": ["json", "msgpack"],
    "dispatch_mode": "bridge",
    "subscribe_thread": "main",
    "bridge_timer_period": "1nSecond",
    "bridge_drain_budget_ms": 20,
    "log_dir": "",
    "log_level": "INFO",
    "log_ring_capacity": 1000,
    "log_console_level": "WARNING",
    "x_layer_enabled": False,
    "credit_compact_kind": "COMPACT",
    "sync_strategy_remark": True,
    "cancel_precheck": "on_fail",
    "trade_callback_mode": "hooks",
    "download_thread": "worker",
    "download_queue_max": 8,
    "quote_release_budget_ms": 20,
}

CONFIG_PATH = None
# Optional external market-data extension module handle; disabled by default unless x_layer_enabled=True.
X_MODULE = None
_AGENT_ID = None


def init(ContextInfo):
    global _AGENT_ID
    rt = qmt_agent.boot(
        ContextInfo,
        INLINE_CONFIG if CONFIG_PATH is None else CONFIG_PATH,
        globals(),
        owner_tag=__name__,
        x_module=X_MODULE,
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
# --- QGW-STRATEGY-END ---
