"""Protocol, framing, and broker constants shared across qmt_gateway.

Must remain in sync with qmt_agent/constants.py (verified by tests/contract/test_protocol_parity.py).
"""

from __future__ import annotations

PROTOCOL_VERSION: int = 1

PREAUTH_MAX_FRAME_BYTES: int = 64 << 10
DEFAULT_MAX_FRAME_BYTES: int = 32 << 20
RETX_BUFFER_CAPACITY: int = 4096
EV_ACK_BATCH: int = 128
QUOTE_ROW_FORMAT_V1: int = 1
QUOTE_BATCH_MAX_ROWS: int = 64
BROKER_TAG_LEN: int = 11
DEFAULT_SYSID_PLACEHOLDERS: tuple[str, ...] = ("", "0")

# Canonical local Windows named pipe endpoint: npipe://./pipe/<name> (name matched with re.fullmatch).
NPIPE_NAME_PATTERN: str = r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$"

# Message types (Gateway <-> Agent Phase 1)
MSG_REGISTER: str = "register"
MSG_REGISTER_ACK: str = "register_ack"
MSG_AUTH_FAIL: str = "auth_fail"
MSG_BYE: str = "bye"
MSG_HB: str = "hb"
MSG_RPC_REQ: str = "rpc_req"
MSG_RPC_RESP: str = "rpc_resp"
MSG_ORDER_UPDATE: str = "order_update"
MSG_TRADE: str = "trade"
MSG_ORDER_ERROR: str = "order_error"
MSG_ACCOUNT_UPDATE: str = "account_update"
MSG_POSITION_UPDATE: str = "position_update"
MSG_QUOTE: str = "quote"
MSG_EV_ACK: str = "ev_ack"
MSG_ALERT: str = "alert"

RELIABLE_AGENT_EVENT_TYPES: frozenset[str] = frozenset(
    {MSG_ORDER_UPDATE, MSG_TRADE, MSG_ORDER_ERROR}
)

# Whitelist RPC methods (22 business + 4 sys.*)
BUSINESS_RPC_METHODS: tuple[str, ...] = (
    "place_order",
    "cancel_order",
    "can_cancel_order",
    "query_orders",
    "query_trades",
    "query_positions",
    "query_account",
    "subscribe_quote",
    "unsubscribe_quote",
    "subscribe_whole_quote",
    "get_full_tick",
    "get_instrument_detail",
    "get_market_data",
    "get_etf_iopv",
    "get_etf_info",
    "get_sector_list",
    "get_sector_stocks",
    "get_divid_factors",
    "get_trading_dates",
    "get_bond_info",
    "download_history_data",
    "download_status",
)
SYS_RPC_METHODS: tuple[str, ...] = (
    "sys.ping",
    "sys.info",
    "sys.dispatch_status",
    "sys.logs",
)
ALL_RPC_METHODS: frozenset[str] = frozenset(BUSINESS_RPC_METHODS + SYS_RPC_METHODS)

# QMT opType constants
OP_BUY: int = 23
OP_SELL: int = 24
OP_MARGIN_BUY: int = 27
OP_SHORT_SELL: int = 28
OP_BUY_TO_RETURN: int = 29
OP_RETURN_STOCK: int = 30
OP_SELL_TO_REPAY: int = 31
OP_DIRECT_REPAY: int = 32
OP_COLLATERAL_BUY: int = 33
OP_COLLATERAL_SELL: int = 34
VALID_OP_TYPES: frozenset[int] = frozenset(
    {
        OP_BUY,
        OP_SELL,
        OP_MARGIN_BUY,
        OP_SHORT_SELL,
        OP_BUY_TO_RETURN,
        OP_RETURN_STOCK,
        OP_SELL_TO_REPAY,
        OP_DIRECT_REPAY,
        OP_COLLATERAL_BUY,
        OP_COLLATERAL_SELL,
    }
)

# QMT orderType constants
ORDER_TYPE_VOLUME: int = 1101
ORDER_TYPE_AMOUNT: int = 1102
VALID_ORDER_TYPES: frozenset[int] = frozenset({ORDER_TYPE_VOLUME, ORDER_TYPE_AMOUNT})

# QMT prType constants
PR_LATEST: int = 5
PR_LIMIT: int = 11
PR_SH_BEST5_IOC: int = 42
PR_SH_BEST5_TO_LIMIT: int = 43
PR_COUNTER_BEST: int = 44
PR_OWN_BEST: int = 45
PR_SZ_IOC: int = 46
PR_SZ_BEST5_IOC: int = 47
PR_SZ_FOK: int = 48
VALID_PR_TYPES: frozenset[int] = frozenset(
    {
        PR_LATEST,
        PR_LIMIT,
        PR_SH_BEST5_IOC,
        PR_SH_BEST5_TO_LIMIT,
        PR_COUNTER_BEST,
        PR_OWN_BEST,
        PR_SZ_IOC,
        PR_SZ_BEST5_IOC,
        PR_SZ_FOK,
    }
)

QUICK_TRADE_IMMEDIATE: int = 2

# QMT broker status codes
STATUS_UNREPORTED: int = 48
STATUS_WAIT_REPORTING: int = 49
STATUS_REPORTED: int = 50
STATUS_REPORTED_CANCEL: int = 51
STATUS_PARTSUCC_CANCEL: int = 52
STATUS_PART_CANCEL: int = 53
STATUS_CANCELED: int = 54
STATUS_PART_SUCC: int = 55
STATUS_SUCCEEDED: int = 56
STATUS_JUNK: int = 57

# Error codes (§4.7)
E_BAD_FRAME: str = "E_BAD_FRAME"
E_UNSUPPORTED_VERSION: str = "E_UNSUPPORTED_VERSION"
E_UNAUTHENTICATED: str = "E_UNAUTHENTICATED"
E_AUTH_FAILED: str = "E_AUTH_FAILED"
E_FORBIDDEN: str = "E_FORBIDDEN"
E_INVALID_PARAM: str = "E_INVALID_PARAM"
E_METHOD_NOT_FOUND: str = "E_METHOD_NOT_FOUND"
E_TIMEOUT: str = "E_TIMEOUT"
E_BUSY: str = "E_BUSY"
E_SESSION_CLOSED: str = "E_SESSION_CLOSED"
E_SESSION_EXPIRED: str = "E_SESSION_EXPIRED"
E_SESSION_REPLACED: str = "E_SESSION_REPLACED"
E_PAYLOAD_TOO_LARGE: str = "E_PAYLOAD_TOO_LARGE"
E_DUPLICATE_AGENT_INSTANCE: str = "E_DUPLICATE_AGENT_INSTANCE"
E_AGENT_QUARANTINED: str = "E_AGENT_QUARANTINED"
E_TOO_MANY_CONNECTIONS: str = "E_TOO_MANY_CONNECTIONS"
E_NOT_FOUND: str = "E_NOT_FOUND"
E_INTERNAL: str = "E_INTERNAL"

E_UNKNOWN_ACCOUNT: str = "E_UNKNOWN_ACCOUNT"
E_AGENT_OFFLINE: str = "E_AGENT_OFFLINE"
E_ACCOUNT_NOT_READY: str = "E_ACCOUNT_NOT_READY"
E_AGENT_DEGRADED: str = "E_AGENT_DEGRADED"
E_SAFE_MODE: str = "E_SAFE_MODE"

E_UNSUPPORTED_QUOTE_LEVEL: str = "E_UNSUPPORTED_QUOTE_LEVEL"
E_QUOTE_SOURCE_UNAVAILABLE: str = "E_QUOTE_SOURCE_UNAVAILABLE"

E_IDEMPOTENCY_CONFLICT: str = "E_IDEMPOTENCY_CONFLICT"
E_ORDER_NOT_FOUND: str = "E_ORDER_NOT_FOUND"
E_ORDER_TERMINAL: str = "E_ORDER_TERMINAL"

# Order reject codes
E_NOT_DELIVERED: str = "E_NOT_DELIVERED"
E_DEADLINE_EXCEEDED: str = "E_DEADLINE_EXCEEDED"
E_QMT_EXCEPTION: str = "E_QMT_EXCEPTION"
E_QMT_REJECTED: str = "E_QMT_REJECTED"
E_QMT_CANCEL_FAILED: str = "E_QMT_CANCEL_FAILED"
E_RECON_NOT_FOUND_EOD: str = "E_RECON_NOT_FOUND_EOD"
E_MANUAL_RESOLVED: str = "E_MANUAL_RESOLVED"
E_QMT_API_UNAVAILABLE: str = "E_QMT_API_UNAVAILABLE"
E_EOD_EXPIRED: str = "E_EOD_EXPIRED"
E_QMT_PERMISSION: str = "E_QMT_PERMISSION"
E_QMT_DATA_NOT_READY: str = "E_QMT_DATA_NOT_READY"

# Risk codes
E_RISK_PAUSED: str = "E_RISK_PAUSED"
E_RISK_RATE: str = "E_RISK_RATE"
E_RISK_BLACKLIST: str = "E_RISK_BLACKLIST"
E_RISK_NO_REF_PRICE: str = "E_RISK_NO_REF_PRICE"
E_RISK_NOTIONAL: str = "E_RISK_NOTIONAL"
E_RISK_QTY: str = "E_RISK_QTY"
E_RISK_PRICE_BAND: str = "E_RISK_PRICE_BAND"
E_RISK_DAILY_BUY: str = "E_RISK_DAILY_BUY"
E_RISK_EXPOSURE: str = "E_RISK_EXPOSURE"
E_RISK_MARGIN_RATIO: str = "E_RISK_MARGIN_RATIO"
E_RISK_OPEN_ORDERS: str = "E_RISK_OPEN_ORDERS"
E_RISK_CANCEL_RATE: str = "E_RISK_CANCEL_RATE"
E_ALLOC_CASH: str = "E_ALLOC_CASH"
E_ALLOC_QTY: str = "E_ALLOC_QTY"
E_ALLOC_FROZEN: str = "E_ALLOC_FROZEN"
E_RISK_SELF_TRADE: str = "E_RISK_SELF_TRADE"
E_MARKET_CLOSED: str = "E_MARKET_CLOSED"
E_TAKEOVER_PENDING: str = "E_TAKEOVER_PENDING"
E_RISK_DAILY_ACTIONS: str = "E_RISK_DAILY_ACTIONS"

ERROR_CODE_NUMBERS: dict[str, int] = {
    E_BAD_FRAME: 1000,
    E_UNSUPPORTED_VERSION: 1001,
    E_UNAUTHENTICATED: 1002,
    E_AUTH_FAILED: 1003,
    E_FORBIDDEN: 1004,
    E_INVALID_PARAM: 1005,
    E_METHOD_NOT_FOUND: 1006,
    E_TIMEOUT: 1007,
    E_BUSY: 1008,
    E_SESSION_CLOSED: 1009,
    E_SESSION_EXPIRED: 1010,
    E_SESSION_REPLACED: 1011,
    E_PAYLOAD_TOO_LARGE: 1012,
    E_DUPLICATE_AGENT_INSTANCE: 1013,
    E_AGENT_QUARANTINED: 1014,
    E_TOO_MANY_CONNECTIONS: 1015,
    E_NOT_FOUND: 1016,
    E_INTERNAL: 1099,
    E_UNKNOWN_ACCOUNT: 2001,
    E_AGENT_OFFLINE: 2002,
    E_ACCOUNT_NOT_READY: 2003,
    E_AGENT_DEGRADED: 2004,
    E_SAFE_MODE: 2005,
    E_UNSUPPORTED_QUOTE_LEVEL: 2101,
    E_QUOTE_SOURCE_UNAVAILABLE: 2102,
    E_IDEMPOTENCY_CONFLICT: 3001,
    E_ORDER_NOT_FOUND: 3002,
    E_ORDER_TERMINAL: 3003,
    E_NOT_DELIVERED: 3101,
    E_DEADLINE_EXCEEDED: 3102,
    E_QMT_EXCEPTION: 3103,
    E_QMT_REJECTED: 3104,
    E_QMT_CANCEL_FAILED: 3105,
    E_RECON_NOT_FOUND_EOD: 3106,
    E_MANUAL_RESOLVED: 3107,
    E_QMT_API_UNAVAILABLE: 3108,
    E_EOD_EXPIRED: 3109,
    E_QMT_PERMISSION: 3110,
    E_QMT_DATA_NOT_READY: 3111,
    E_RISK_PAUSED: 4001,
    E_RISK_RATE: 4002,
    E_RISK_BLACKLIST: 4003,
    E_RISK_NO_REF_PRICE: 4004,
    E_RISK_NOTIONAL: 4005,
    E_RISK_QTY: 4006,
    E_RISK_PRICE_BAND: 4007,
    E_RISK_DAILY_BUY: 4008,
    E_RISK_EXPOSURE: 4009,
    E_RISK_MARGIN_RATIO: 4010,
    E_RISK_OPEN_ORDERS: 4011,
    E_RISK_CANCEL_RATE: 4012,
    E_ALLOC_CASH: 4013,
    E_ALLOC_QTY: 4014,
    E_ALLOC_FROZEN: 4015,
    E_RISK_SELF_TRADE: 4016,
    E_MARKET_CLOSED: 4017,
    E_TAKEOVER_PENDING: 4018,
    E_RISK_DAILY_ACTIONS: 4019,
}

# ---------------------------------------------------------------------------------------------------------------
# Northbound (strategy-facing) protocol — Gateway-only constants (doc/design.md §20). Deliberately NOT part of the
# T-CON-08 parity list with qmt_agent/constants.py: the Agent link never sees these message types or codes.
# ---------------------------------------------------------------------------------------------------------------
MSG_CHALLENGE: str = "challenge"
MSG_HELLO: str = "hello"
MSG_HELLO_ACK: str = "hello_ack"
MSG_REPLAY_DONE: str = "replay_done"
MSG_RESYNC: str = "resync"
MSG_ACCOUNT_STATUS: str = "account_status"

# Live strategies refuse to start above this grace (``qgw_strategy`` RuntimeConfig.max_disconnect_grace_ms).
LIVE_MAX_DISCONNECT_GRACE_MS: int = 10_000

NB_PROTO: str = "qgw-nb/1"
NB_WS_SUBPROTOCOL: str = "qgw.nb.v1"
NB_ALPN_TLS: str = "qgw-nb/1"
NB_SCHEMES: frozenset[str] = frozenset({"unix", "npipe", "tcp", "ws", "tls", "wss", "zmq+tcp"})

E_DUPLICATE_SESSION: str = "E_DUPLICATE_SESSION"
E_SESSION_QUARANTINED: str = "E_SESSION_QUARANTINED"
# Gateway-only: live orders refused while a standby quote source is active (the Agent never sees it).
E_RISK_QUOTE_STANDBY: str = "E_RISK_QUOTE_STANDBY"

# Separate table (never merged into ERROR_CODE_NUMBERS); GatewayError.numeric_code consults it second.
NB_ERROR_CODE_NUMBERS: dict[str, int] = {
    E_DUPLICATE_SESSION: 1017,
    E_SESSION_QUARANTINED: 1018,
    E_RISK_QUOTE_STANDBY: 4020,
}

# Journal states (Agent DispatchJournal)
JOURNAL_RECEIVED: str = "RECEIVED"
JOURNAL_STALE: str = "STALE"
JOURNAL_DROPPED_STALE: str = "DROPPED_STALE"
JOURNAL_DEADLINE: str = "DEADLINE"
JOURNAL_DISPATCHING: str = "DISPATCHING"
JOURNAL_DONE_OK: str = "DONE_OK"
JOURNAL_DONE_ERR: str = "DONE_ERR"

# E_IDEMPOTENCY_CONFLICT data when the earlier order/cancel is outside the caller's scope (D11): {"reason": ...} only
IDEM_CONFLICT_OUT_OF_SCOPE: str = "conflict_out_of_scope"

# Gateway admin / Workbench conflict code (not in ERROR_CODE_NUMBERS or NB_ERROR_CODE_NUMBERS, Issue #40)
E_CONFLICT: str = "E_CONFLICT"
