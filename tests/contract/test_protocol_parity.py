"""Verify exact parity between qmt_gateway/constants.py and qmt_agent/constants.py (T-CON-08)."""

from __future__ import annotations

import pytest

from qmt_agent import constants as agent_const
from qmt_gateway import constants as gw_const
from qmt_gateway.constants import (
    E_DUPLICATE_SESSION,
    E_RISK_QUOTE_STANDBY,
    E_SESSION_QUARANTINED,
    ERROR_CODE_NUMBERS,
    NB_ERROR_CODE_NUMBERS,
)
from qmt_gateway.errors import GatewayError

PARITY_NAMES = [
    "PROTOCOL_VERSION",
    "PREAUTH_MAX_FRAME_BYTES",
    "DEFAULT_MAX_FRAME_BYTES",
    "RETX_BUFFER_CAPACITY",
    "EV_ACK_BATCH",
    "QUOTE_ROW_FORMAT_V1",
    "QUOTE_BATCH_MAX_ROWS",
    "BROKER_TAG_LEN",
    "DEFAULT_SYSID_PLACEHOLDERS",
    "NPIPE_NAME_PATTERN",
    "MSG_REGISTER",
    "MSG_REGISTER_ACK",
    "MSG_AUTH_FAIL",
    "MSG_BYE",
    "MSG_HB",
    "MSG_RPC_REQ",
    "MSG_RPC_RESP",
    "MSG_ORDER_UPDATE",
    "MSG_TRADE",
    "MSG_ORDER_ERROR",
    "MSG_ACCOUNT_UPDATE",
    "MSG_POSITION_UPDATE",
    "MSG_QUOTE",
    "MSG_EV_ACK",
    "MSG_ALERT",
    "RELIABLE_AGENT_EVENT_TYPES",
    "BUSINESS_RPC_METHODS",
    "SYS_RPC_METHODS",
    "ALL_RPC_METHODS",
    "OP_BUY",
    "OP_SELL",
    "OP_MARGIN_BUY",
    "OP_SHORT_SELL",
    "OP_BUY_TO_RETURN",
    "OP_RETURN_STOCK",
    "OP_SELL_TO_REPAY",
    "OP_DIRECT_REPAY",
    "OP_COLLATERAL_BUY",
    "OP_COLLATERAL_SELL",
    "VALID_OP_TYPES",
    "ORDER_TYPE_VOLUME",
    "ORDER_TYPE_AMOUNT",
    "VALID_ORDER_TYPES",
    "PR_LATEST",
    "PR_LIMIT",
    "PR_SH_BEST5_IOC",
    "PR_SH_BEST5_TO_LIMIT",
    "PR_COUNTER_BEST",
    "PR_OWN_BEST",
    "PR_SZ_IOC",
    "PR_SZ_BEST5_IOC",
    "PR_SZ_FOK",
    "VALID_PR_TYPES",
    "QUICK_TRADE_IMMEDIATE",
    "STATUS_UNREPORTED",
    "STATUS_WAIT_REPORTING",
    "STATUS_REPORTED",
    "STATUS_REPORTED_CANCEL",
    "STATUS_PARTSUCC_CANCEL",
    "STATUS_PART_CANCEL",
    "STATUS_CANCELED",
    "STATUS_PART_SUCC",
    "STATUS_SUCCEEDED",
    "STATUS_JUNK",
    "ERROR_CODE_NUMBERS",
    "JOURNAL_RECEIVED",
    "JOURNAL_STALE",
    "JOURNAL_DROPPED_STALE",
    "JOURNAL_DEADLINE",
    "JOURNAL_DISPATCHING",
    "JOURNAL_DONE_OK",
    "JOURNAL_DONE_ERR",
]


@pytest.mark.contract
def test_protocol_constants_parity() -> None:
    for name in PARITY_NAMES:
        gv = getattr(gw_const, name)
        av = getattr(agent_const, name)
        assert gv == av, f"constant mismatch on {name}: gateway={gv!r} vs agent={av!r}"
    for code_name in gw_const.ERROR_CODE_NUMBERS:
        assert getattr(gw_const, code_name) == getattr(agent_const, code_name)


# --- Merged from tests/contract/test_nb_contracts.py ---

@pytest.mark.contract
def test_northbound_error_table_is_separate_and_disjoint() -> None:
    assert NB_ERROR_CODE_NUMBERS == {
        E_DUPLICATE_SESSION: 1017,
        E_SESSION_QUARANTINED: 1018,
        E_RISK_QUOTE_STANDBY: 4020,
    }
    assert not set(NB_ERROR_CODE_NUMBERS) & set(ERROR_CODE_NUMBERS)
    assert not set(NB_ERROR_CODE_NUMBERS.values()) & set(ERROR_CODE_NUMBERS.values())
    # New northbound names stay out of the T-CON-08 Gateway<->Agent parity list and out of qmt_agent.
    nb_names = (
        "E_DUPLICATE_SESSION",
        "E_SESSION_QUARANTINED",
        "E_RISK_QUOTE_STANDBY",
        "NB_ERROR_CODE_NUMBERS",
        "MSG_CHALLENGE",
        "MSG_HELLO",
        "MSG_HELLO_ACK",
        "MSG_REPLAY_DONE",
        "MSG_RESYNC",
        "MSG_ACCOUNT_STATUS",
        "NB_PROTO",
        "NB_WS_SUBPROTOCOL",
        "NB_ALPN_TLS",
        "NB_SCHEMES",
    )
    for name in nb_names:
        assert name not in PARITY_NAMES
        assert hasattr(gw_const, name)
        assert not hasattr(agent_const, name)
    assert GatewayError(E_DUPLICATE_SESSION).numeric_code == 1017
    assert GatewayError(E_SESSION_QUARANTINED).numeric_code == 1018
    assert GatewayError("E_FORBIDDEN").numeric_code == 1004
    assert GatewayError("E_NOT_A_REAL_CODE").numeric_code == 1099
    assert gw_const.NB_SCHEMES == frozenset({"unix", "npipe", "tcp", "ws", "tls", "wss", "zmq+tcp"})
    assert (gw_const.NB_PROTO, gw_const.NB_WS_SUBPROTOCOL, gw_const.NB_ALPN_TLS) == (
        "qgw-nb/1",
        "qgw.nb.v1",
        "qgw-nb/1",
    )
