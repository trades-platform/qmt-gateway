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
import uuid as _qgw_uuid  # noqa: E402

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
    "dispatch_mode": "resident",
    "resident_blocking": True,
    "pump_interval_s": 0.2,
    "quote_poll_interval_s": 0.2,
    "log_dir": "",
    "log_level": "INFO",
    "log_ring_capacity": 1000,
    "log_console_level": "WARNING",
    "x_layer_enabled": False,
    "credit_compact_kind": "COMPACT",
    "sync_strategy_remark": True,
    "cancel_precheck": "on_fail",
    "trade_callback_mode": "hybrid",
    "callback_account_filter": "configured",
    "readonly_coalesce": True,
    "connect_mode": "auto",
    "register_callback_arg": None,
    # Resident pull-diff of get_trade_detail_data ("auto": push sources first, pull fills gaps; "off" disables).
    "trade_pull_mode": "auto",
    "download_thread": "main",
    "download_queue_max": 8,
    "quote_release_budget_ms": 20,
}

CONFIG_PATH = None
# Optional external market-data extension module handle; disabled by default unless x_layer_enabled=True.
X_MODULE = None
_QGW_OWNER = "%s#%s" % (__name__, _qgw_uuid.uuid4().hex[:12])
_AGENT_ID = None
_RT = None


def init(ContextInfo):
    global _AGENT_ID, _RT
    rt = qmt_agent.boot(
        ContextInfo,
        INLINE_CONFIG if CONFIG_PATH is None else CONFIG_PATH,
        globals(),
        owner_tag=_QGW_OWNER,
        x_module=X_MODULE,
        template_api=2,
    )
    _AGENT_ID = rt.config.agent_id
    _RT = rt
    # Resident mode (Issue #4): init() never returns; the single-thread pump serves Gateway RPCs, trade
    # callback caches and quotes in place until stop() or a strategy rerun supersedes this generation.
    if rt.is_resident and rt.config.resident_blocking:
        rt.run_forever()


def after_init(ContextInfo):
    qmt_agent.on_after_init(ContextInfo, agent_id=_AGENT_ID, rt=_RT)


def handlebar(ContextInfo):
    qmt_agent.on_tick_main(ContextInfo, agent_id=_AGENT_ID, rt=_RT)


def account_callback(ContextInfo, accountInfo):
    qmt_agent.on_account(ContextInfo, accountInfo, agent_id=_AGENT_ID, rt=_RT)


def order_callback(ContextInfo, orderInfo):
    qmt_agent.on_order(ContextInfo, orderInfo, agent_id=_AGENT_ID, rt=_RT)


def deal_callback(ContextInfo, dealInfo):
    qmt_agent.on_deal(ContextInfo, dealInfo, agent_id=_AGENT_ID, rt=_RT)


def position_callback(ContextInfo, positionInfo):
    qmt_agent.on_position(ContextInfo, positionInfo, agent_id=_AGENT_ID, rt=_RT)


def orderError_callback(ContextInfo, orderArgs, errMsg):
    qmt_agent.on_order_error(ContextInfo, orderArgs, errMsg, agent_id=_AGENT_ID, rt=_RT)


def qgw_bridge_tick(ContextInfo):
    qmt_agent.on_timer_tick(ContextInfo, agent_id=_AGENT_ID, rt=_RT)


def stop(ContextInfo):
    # ContextInfo-checked: a delayed stop() of a previous run never kills the generation now bound to _RT.
    qmt_agent.stop_strategy(ContextInfo, agent_id=_AGENT_ID, rt=_RT, owner_tag=_QGW_OWNER)
# --- QGW-STRATEGY-END ---
