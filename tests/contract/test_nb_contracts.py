"""Northbound contract constants (T-NB-STA-01)."""

from __future__ import annotations

import pytest

from qmt_agent import constants as agent_const
from qmt_gateway import constants as gw_const
from qmt_gateway.constants import (
    E_DUPLICATE_SESSION,
    E_SESSION_QUARANTINED,
    ERROR_CODE_NUMBERS,
    NB_ERROR_CODE_NUMBERS,
)
from qmt_gateway.errors import GatewayError
from tests.contract.test_protocol_parity import PARITY_NAMES


@pytest.mark.contract
def test_nb_sta_01_northbound_error_table_is_separate_and_disjoint() -> None:
    assert NB_ERROR_CODE_NUMBERS == {E_DUPLICATE_SESSION: 1017, E_SESSION_QUARANTINED: 1018}
    assert not set(NB_ERROR_CODE_NUMBERS) & set(ERROR_CODE_NUMBERS)
    assert not set(NB_ERROR_CODE_NUMBERS.values()) & set(ERROR_CODE_NUMBERS.values())
    # New northbound names stay out of the T-CON-08 Gateway<->Agent parity list and out of qmt_agent.
    nb_names = (
        "E_DUPLICATE_SESSION",
        "E_SESSION_QUARANTINED",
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
