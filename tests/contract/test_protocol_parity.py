"""Verify exact parity between qmt_gateway/constants.py and qmt_agent/constants.py (T-CON-08)."""

from __future__ import annotations

import pytest

from qmt_agent import constants as agent_const
from qmt_gateway import constants as gw_const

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
