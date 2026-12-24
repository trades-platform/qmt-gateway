#!/usr/bin/env python3
"""Generate language-neutral golden test vectors under tests/fixtures/wire_golden/ (§12.8).

Usage: ``python tools/gen_golden_vectors.py [--out DIR] [--northbound-only]``. Output is deterministic: re-running
the script must not change any committed fixture byte.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import shutil
import uuid
from datetime import date
from pathlib import Path
from typing import Any
from unittest import mock

import msgspec

from qmt_gateway.constants import (
    E_AUTH_FAILED,
    E_BAD_FRAME,
    E_BUSY,
    E_DUPLICATE_SESSION,
    E_FORBIDDEN,
    E_IDEMPOTENCY_CONFLICT,
    E_INVALID_PARAM,
    E_METHOD_NOT_FOUND,
    E_ORDER_NOT_FOUND,
    E_PAYLOAD_TOO_LARGE,
    E_SESSION_CLOSED,
    E_SESSION_QUARANTINED,
    E_SESSION_REPLACED,
    E_UNAUTHENTICATED,
    MSG_ACCOUNT_STATUS,
    MSG_AUTH_FAIL,
    MSG_BYE,
    MSG_CHALLENGE,
    MSG_EV_ACK,
    MSG_HELLO,
    MSG_HELLO_ACK,
    MSG_REPLAY_DONE,
    MSG_RESYNC,
    NB_PROTO,
    NB_WS_SUBPROTOCOL,
    MSG_HB,
    MSG_ORDER_ERROR,
    MSG_ORDER_UPDATE,
    MSG_QUOTE,
    MSG_REGISTER,
    MSG_REGISTER_ACK,
    MSG_RPC_REQ,
    MSG_RPC_RESP,
    MSG_TRADE,
    PROTOCOL_VERSION,
)
from qmt_gateway.domain import nb_wire as nbw
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.broker_tag import make_tag
from qmt_gateway.domain.enums import (
    AccountReadiness,
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.fingerprint import fingerprint_v1_from_str
from qmt_gateway.domain.models import (
    AckPayload,
    BondDetail,
    CreditAsset,
    CreditDebt,
    DividendFactor,
    EtfValuation,
    OrderSnapshot,
    Position,
    QuoteSnapshot,
    StockAsset,
    TradeReport,
)
from qmt_gateway.domain.money import float_to_e4
from qmt_gateway.northbound.rpc import NB_METHODS
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import CODEC_JSON, CODEC_MSGPACK, encode_envelope
from qmt_gateway.protocol.dto import (
    DispatchStatusDTO,
    DispatchStatusEntryDTO,
    HbAgentDTO,
    HbGatewayDTO,
    RegisterAccountDTO,
    RegisterAckDTO,
    RegisterDTO,
)
from qmt_gateway.protocol.envelope import ErrorBody
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.repos import GatewayRepo
from qmt_gateway.transport import ws as ws_mod

TS_US = 1764633600123456
GOLDEN_DB_UUID_HEX = "d33f788b1bff41baa0e9ac75c83104a7"
OUT_DIR = Path(__file__).resolve().parent.parent / "tests" / "fixtures" / "wire_golden"


def _write_frame_pair(name: str, env_kwargs: dict[str, Any]) -> None:
    frames_dir = OUT_DIR / "frames"
    frames_dir.mkdir(parents=True, exist_ok=True)
    j_bytes = encode_envelope(codec=CODEC_JSON, **env_kwargs)
    m_bytes = encode_envelope(codec=CODEC_MSGPACK, **env_kwargs)
    (frames_dir / f"{name}.json").write_bytes(j_bytes)
    (frames_dir / f"{name}.msgpack").write_bytes(m_bytes)


def generate_frames() -> None:
    _write_frame_pair(
        "register",
        {
            "t": MSG_REGISTER,
            "id": 1,
            "ts_us": TS_US,
            "p": RegisterDTO(
                agent_id="htsc-01",
                provider="htsc",
                instance_id="5f0c1e8a9b0123456789abcdef012345",
                auth_token="htsc01_golden_token_at_least_32_characters_long",
                accounts=[
                    RegisterAccountDTO(broker_account_id="8880001", account_type="STOCK"),
                    RegisterAccountDTO(broker_account_id="8880002", account_type="CREDIT"),
                ],
                codecs=["json", "msgpack"],
                agent_version="1.0.0",
                py_version="3.6.8",
                dispatch_mode="bridge",  # intentional frozen legacy v1 golden sample
                caps=["msgpack", "get_market_data_ex"],
                missing_api=[],
                aseq_head=1834,
                retx_low_aseq=1790,
                retx_overflow=False,
                active_quote_subs=["600000.SH", "000001.SZ"],
                whole_quote_active=False,
                boot_us=1764630000000000,
                host="WIN-QMT-01",
            ),
        },
    )
    _write_frame_pair(
        "register_ack",
        {
            "t": MSG_REGISTER_ACK,
            "id": 1,
            "ts_us": TS_US,
            "p": RegisterAckDTO(
                session_id="a-7f2c0001",
                link_epoch=7,
                instance_gen=3,
                codec="json",
                last_aseq=1789,
                hb_interval_ms=1000,
                hb_timeout_ms=5000,
                max_frame_bytes=33554432,
                server_us=TS_US,
                node_id="1",
            ),
        },
    )
    _write_frame_pair(
        "hb_agent",
        {
            "t": MSG_HB,
            "ts_us": TS_US,
            "p": HbAgentDTO(
                aseq_head=1834,
                retx_len=12,
                retx_overflow=False,
                disp_q=0,
                disp_busy_ms=0,
                gil_lag_p99_ms=1.25,
                last_cb_us=TS_US - 1000,
                mode="direct",  # intentional frozen legacy v1 golden sample
                degraded=False,
            ),
        },
    )
    _write_frame_pair(
        "hb_gateway",
        {
            "t": MSG_HB,
            "ts_us": TS_US,
            "p": HbGatewayDTO(ack_aseq=1834),
        },
    )
    _write_frame_pair(
        "hb_gateway_zero",
        {
            "t": MSG_HB,
            "ts_us": TS_US,
            "p": HbGatewayDTO(ack_aseq=0),
        },
    )
    _write_frame_pair(
        "ev_ack",
        {
            "t": MSG_EV_ACK,
            "ts_us": TS_US,
            "p": {"aseq": 1834},
        },
    )
    _write_frame_pair(
        "order_update",
        {
            "t": MSG_ORDER_UPDATE,
            "aseq": 1835,
            "ts_us": TS_US,
            "p": {
                "broker_account_id": "8880001",
                "account_type": "STOCK",
                "order_sys_id": "100001",
                "exchange": "SH",
                "instrument": "600000",
                "symbol": "600000.SH",
                "status": 50,
                "price": 10.23,
                "volume": 1000,
                "traded_volume": 0,
                "left_volume": 1000,
                "traded_price": 0.0,
                "traded_amount": 0.0,
                "price_type": 11,
                "op_type": 23,
                "op_name": "证券买入",
                "side": "BUY",
                "remark": "Q11Y700001G",
                "cancel_info": "",
                "insert_date": "20261202",
                "insert_time": "093001",
            },
        },
    )
    _write_frame_pair(
        "trade",
        {
            "t": MSG_TRADE,
            "aseq": 1836,
            "ts_us": TS_US,
            "p": {
                "broker_account_id": "8880001",
                "account_type": "STOCK",
                "trade_id": "T500001",
                "order_sys_id": "100001",
                "exchange": "SH",
                "instrument": "600000",
                "symbol": "600000.SH",
                "price": 10.23,
                "volume": 500,
                "amount": 5115.0,
                "commission": 1.5345,
                "trade_date": "20261202",
                "trade_time": "093005",
                "remark": "Q11Y700001G",
                "op_type": 23,
                "op_name": "证券买入",
                "side": "BUY",
            },
        },
    )
    _write_frame_pair(
        "order_error",
        {
            "t": MSG_ORDER_ERROR,
            "aseq": 1837,
            "ts_us": TS_US,
            "p": {
                "broker_account_id": "8880001",
                "account_type": "STOCK",
                "symbol": "600000.SH",
                "remark": "Q11Y700001G",
                "op_type": 23,
                "volume": 1000,
                "price": 10.23,
                "err_msg": "insufficient funds",
                "raw": {"userOrderId": "Q11Y700001G"},
            },
        },
    )
    _write_frame_pair(
        "quote_v1",
        {
            "t": MSG_QUOTE,
            "ts_us": TS_US,
            "p": {
                "f": 1,
                "rows": [
                    [
                        "600000.SH",
                        1764639000500,
                        10.23,
                        10.10,
                        10.35,
                        10.05,
                        10.12,
                        1234500,
                        12628935.0,
                        [10.22, 10.21, 10.20, 10.19, 10.18],
                        [1000, 2000, 3000, 4000, 5000],
                        [10.23, 10.24, 10.25, 10.26, 10.27],
                        [1500, 2500, 3500, 4500, 5500],
                        0,
                    ]
                ],
            },
        },
    )

    # All 11 business RPC methods + 3 sys.* RPC pairs
    rpc_samples: list[tuple[str, dict[str, Any], dict[str, Any]]] = [
        (
            "place_order",
            {
                "broker_account_id": "8880001",
                "account_type": "STOCK",
                "op_type": 23,
                "order_type": 1101,
                "symbol": "600000.SH",
                "pr_type": 11,
                "price": 10.23,
                "volume": 1000,
                "strategy_name": "QGW",
                "broker_tag": "Q11Y700001G",
                "quick_trade": 2,
                "ttl_ms": 5000,
            },
            {"dispatched": True, "broker_tag": "Q11Y700001G", "aseq_at": 1834},
        ),
        (
            "cancel_order",
            {
                "broker_account_id": "8880001",
                "account_type": "STOCK",
                "broker_order_id": "100001",
                "cancel_key": "42",
            },
            {"accepted": True, "aseq_at": 1835},
        ),
        (
            "query_orders",
            {"broker_account_id": "8880001", "account_type": "STOCK", "only_tags": ["Q11Y700001G"]},
            {"orders": [], "count": 0, "total_seen": 10, "aseq_at": 1835},
        ),
        (
            "query_trades",
            {"broker_account_id": "8880001", "account_type": "STOCK"},
            {"trades": [], "count": 0, "total_seen": 0, "aseq_at": 1835},
        ),
        (
            "query_positions",
            {"broker_account_id": "8880001", "account_type": "STOCK"},
            {"positions": [], "aseq_at": 1835},
        ),
        (
            "query_account",
            {"broker_account_id": "8880002", "account_type": "CREDIT", "include_debts": True},
            {
                "account": {"broker_account_id": "8880002", "account_type": "CREDIT", "total_asset": 2000000.0},
                "debts": [],
                "aseq_at": 1835,
            },
        ),
        (
            "subscribe_quote",
            {"symbols": ["600000.SH"], "period": "tick", "level": "LEVEL_1"},
            {"subscribed": {"600000.SH": 1}, "already": [], "aseq_at": 1835},
        ),
        (
            "unsubscribe_quote",
            {"symbols": ["600000.SH"]},
            {"unsubscribed": ["600000.SH"], "aseq_at": 1835},
        ),
        (
            "subscribe_whole_quote",
            {"codes": ["SH", "SZ"], "filter_symbols": ["600000.SH"], "level": "LEVEL_1"},
            {"sub_id": 2, "aseq_at": 1835},
        ),
        (
            "get_instrument_detail",
            {"symbol": "600000.SH"},
            {"detail": {"InstrumentName": "浦发银行", "PriceTick": 0.01}, "aseq_at": 1835},
        ),
        (
            "get_market_data",
            {"symbols": ["600000.SH"], "period": "1d", "count": 1, "fields": ["open", "close"]},
            {
                "data": {"600000.SH": {"columns": ["open", "close"], "index": ["20261202"], "rows": [[10.1, 10.23]]}},
                "aseq_at": 1835,
            },
        ),
        (
            "sys.ping",
            {},
            {"pong": True, "instance_id": "5f0c1e8a9b0123456789abcdef012345", "aseq_at": 1835},
        ),
        (
            "sys.info",
            {},
            # intentional frozen legacy v1 golden sample
            {"agent_id": "htsc-01", "provider": "htsc", "dispatch_mode": "direct"},
        ),
        (
            "sys.dispatch_status",
            {"keys": ["Q11Y700001G"]},
            {
                "instance_id": "5f0c1e8a9b0123456789abcdef012345",
                "evicted": 0,
                "boot_us": 1764630000000000,
                "entries": {
                    "Q11Y700001G": {"state": "DONE_OK", "sid": 7, "t_recv_us": TS_US, "t_done_us": TS_US + 500}
                },
                "aseq_at": 1835,
            },
        ),
        # Phase 2B: 12 new RPC methods + cancel_order failure response (§6.6)
        (
            "get_full_tick",
            {"symbols": ["600000.SH"]},
            {
                "f": 1,
                "rows": [
                    [
                        "600000.SH",
                        1764639000500,
                        10.23,
                        10.10,
                        10.35,
                        10.05,
                        10.12,
                        1234500,
                        12628935.0,
                        [10.22, 10.21, 10.20, 10.19, 10.18],
                        [1000, 2000, 3000, 4000, 5000],
                        [10.23, 10.24, 10.25, 10.26, 10.27],
                        [1500, 2500, 3500, 4500, 5500],
                        0,
                    ]
                ],
                "missing": [],
                "aseq_at": 1835,
            },
        ),
        (
            "get_etf_iopv",
            {"symbols": ["510300.SH"], "with_tick": True, "with_nav": True},
            {
                "items": {
                    "510300.SH": {
                        "iopv": 3.9876,
                        "tick": [
                            "510300.SH",
                            1764639000500,
                            3.990,
                            3.980,
                            3.995,
                            3.975,
                            3.982,
                            500000,
                            1995000.0,
                            [3.989, 3.988, 3.987, 3.986, 3.985],
                            [1000, 2000, 3000, 4000, 5000],
                            [3.990, 3.991, 3.992, 3.993, 3.994],
                            [1000, 2000, 3000, 4000, 5000],
                            0,
                        ],
                        "nav": 3.9810,
                        "nav_trading_day": "20261201",
                    }
                },
                "missing": [],
                "aseq_at": 1835,
            },
        ),
        (
            "get_etf_info",
            {"symbol": "510300.SH", "include_stocks": False},
            {
                "info": {
                    "etf_code": "510300",
                    "exchange": "SH",
                    "pr_code": "510300",
                    "nav": 3.9810,
                    "nav_per_cu": 3582900.0,
                    "report_unit": 900000,
                    "cash_balance": 12345.67,
                    "ecc": 2345.67,
                    "max_cash_ratio": 0.5,
                    "creation_limit": 100000000,
                    "redemption_limit": 100000000,
                    "enable_creation": True,
                    "enable_redemption": True,
                    "need_publish": True,
                    "pre_trading_day": "20261201",
                    "stocks_count": 300,
                },
                "aseq_at": 1835,
            },
        ),
        (
            "get_sector_list",
            {"category": ""},
            {"sectors": ["沪深300", "上证50"], "aseq_at": 1835},
        ),
        (
            "get_sector_stocks",
            {"sector": "沪深300"},
            {"sector": "沪深300", "symbols": ["510300.SH", "600000.SH", "000001.SZ"], "aseq_at": 1835},
        ),
        (
            "get_divid_factors",
            {"symbol": "510300.SH", "start_date": "20260101", "end_date": "20261231"},
            {
                "symbol": "510300.SH",
                "columns": [
                    "ex_ts_ms",
                    "ex_date",
                    "interest",
                    "stock_bonus",
                    "stock_gift",
                    "allot_num",
                    "allot_price",
                    "gugai",
                    "dr",
                ],
                "rows": [[1781452800000, "20260615", 0.085, 0.0, 0.0, 0.0, 0.0, 0.0, 1.0215]],
                "aseq_at": 1835,
            },
        ),
        (
            "get_trading_dates",
            {"market": "SH", "start_date": "20261201", "end_date": "20261203", "count": -1},
            {"market": "SH", "dates": ["20261201", "20261202", "20261203"], "aseq_at": 1835},
        ),
        (
            "get_bond_info",
            {"symbol": "113050.SH", "include_cb": True, "strict_cb": False},
            {
                "bond": {
                    "face_value": 100.0,
                    "issue_price": 100.0,
                    "due_date": "20300101",
                    "ipo_date": "20240101",
                    "rating": "AA+",
                    "bond_type": "可转债",
                    "industry": "银行",
                    "payments_per_year": 1,
                    "circulation": 1000000000,
                    "exch_city": "上海",
                    "is_municipal": False,
                    "market": "SH",
                },
                "errors": {},
                "cb": {
                    "conv_price": 8.5,
                    "underlying_symbol": "600000.SH",
                    "raw": {"bondConvPrice": 8.5, "stockCode": "600000"},
                },
                "cb_state": "OK",
                "aseq_at": 1835,
            },
        ),
        (
            "can_cancel_order",
            {"broker_account_id": "8880001", "account_type": "STOCK", "broker_order_id": "100001"},
            {"cancellable": True, "aseq_at": 1835},
        ),
        (
            "download_history_data",
            {
                "symbols": ["510300.SH"],
                "period": "1d",
                "start_date": "20261101",
                "end_date": "20261130",
                "client_job_id": "cli-dl-001",
            },
            {"job_id": "dl-0123456789ab", "state": "QUEUED", "total": 1, "deduped": False, "aseq_at": 1835},
        ),
        (
            "download_status",
            {"job_id": "dl-0123456789ab"},
            {
                "job_id": "dl-0123456789ab",
                "state": "SUCCEEDED",
                "total": 1,
                "done": 1,
                "failed": [],
                "current_symbol": None,
                "queued_us": TS_US,
                "started_us": TS_US + 100,
                "finished_us": TS_US + 5000,
                "aseq_at": 1835,
            },
        ),
        (
            "sys.logs",
            {"limit": 100, "min_level": "INFO", "since_seq": 0},
            {
                "records": [[1, TS_US, "INFO", "qmt_agent.agent.htsc-01", "agent started"]],
                "next_seq": 1,
                "dropped": 0,
                "log_mode": "memory",
                "aseq_at": 1835,
            },
        ),
    ]
    for idx, (method, req_p, resp_p) in enumerate(rpc_samples, start=10):
        safe = method.replace(".", "_")
        _write_frame_pair(
            f"rpc_req_{safe}",
            {"t": MSG_RPC_REQ, "id": idx, "sid": 7, "m": method, "ts_us": TS_US, "p": req_p},
        )
        _write_frame_pair(
            f"rpc_resp_{safe}",
            {"t": MSG_RPC_RESP, "id": idx, "ts_us": TS_US, "p": resp_p},
        )

    # 13th new golden pair: cancel_order failure with cancellable=False (preserves original cancel_order pair)
    fail_id = 10 + len(rpc_samples)
    _write_frame_pair(
        "rpc_req_cancel_order_fail",
        {
            "t": MSG_RPC_REQ,
            "id": fail_id,
            "sid": 7,
            "m": "cancel_order",
            "ts_us": TS_US,
            "p": {
                "broker_account_id": "8880001",
                "account_type": "STOCK",
                "broker_order_id": "100001",
                "cancel_key": "43",
            },
        },
    )
    _write_frame_pair(
        "rpc_resp_cancel_order_fail",
        {
            "t": MSG_RPC_RESP,
            "id": fail_id,
            "ts_us": TS_US,
            "p": {"accepted": False, "cancellable": False, "aseq_at": 1835},
        },
    )


def _sample_events() -> tuple[OrderSnapshot, TradeReport, AckPayload, QuoteSnapshot, StockAsset, CreditAsset]:
    snap = OrderSnapshot(
        order_uid=1,
        version=2,
        strategy_id="alpha1",
        client_order_id="cid-001",
        account_id="htsc_stock_01",
        account_type=AccountType.STOCK,
        symbol="600000.SH",
        exchange="SH",
        biz=OrderBiz.BUY,
        risk_class=RiskClass.OPEN_LONG,
        side=Side.BUY,
        price_type=PriceType.LIMIT,
        price_e4=102300,
        qty=1000,
        state=OrderState.PARTIALLY_FILLED,
        state_source=StateSource.BROKER,
        cancel_state=CancelState.NONE,
        filled_qty=500,
        filled_amount_e4=51150000,
        avg_price_e4=102300,
        broker_tag="Q11Y700001G",
        broker_order_id="100001",
        broker_status=55,
        created_us=TS_US,
        updated_us=TS_US + 1000,
        tags={"desk": "quant"},
    )
    trade = TradeReport(
        trade_uid=1,
        order_uid=1,
        strategy_id="alpha1",
        client_order_id="cid-001",
        account_id="htsc_stock_01",
        symbol="600000.SH",
        exchange="SH",
        trading_day="20261202",
        side=Side.BUY,
        biz=OrderBiz.BUY,
        price_e4=102300,
        qty=500,
        amount_e4=51150000,
        commission_e4=15345,
        broker_trade_id="T500001",
        broker_order_id="100001",
        trade_time="093005",
        source="CALLBACK",
        recv_us=TS_US + 1000,
    )
    ack = AckPayload(kind="PLACE", accepted=True, order=snap)
    q_snap = QuoteSnapshot(
        symbol="600000.SH",
        level="LEVEL_1",
        exch_ts_ms=1764639000500,
        recv_us=TS_US,
        last_e4=102300,
        open_e4=101000,
        high_e4=103500,
        low_e4=100500,
        pre_close_e4=101200,
        volume=1234500,
        amount_e4=126289350000,
        bid_px_e4=[102200, 102100, 102000, 101900, 101800],
        bid_vol=[1000, 2000, 3000, 4000, 5000],
        ask_px_e4=[102300, 102400, 102500, 102600, 102700],
        ask_vol=[1500, 2500, 3500, 4500, 5500],
        status=0,
        stale=False,
    )
    stock_asset = StockAsset(
        account_id="htsc_stock_01",
        account_type="STOCK",
        total_asset_e4=10000000000,
        available_cash_e4=9000000000,
        obs_us=TS_US,
    )
    credit_asset = CreditAsset(
        account_id="htsc_credit_01",
        account_type="CREDIT",
        total_asset_e4=20000000000,
        maintenance_ratio_bp=23500,
        obs_us=TS_US,
    )
    return snap, trade, ack, q_snap, stock_asset, credit_asset


def generate_events() -> tuple[OrderSnapshot, TradeReport, AckPayload]:
    events_dir = OUT_DIR / "events"
    events_dir.mkdir(parents=True, exist_ok=True)
    snap, trade, ack, q_snap, stock_asset, credit_asset = _sample_events()
    disp_zero = DispatchStatusDTO(
        instance_id="5f0c1e8a9b0123456789abcdef012345",
        evicted=0,
        boot_us=0,
        entries={"Q11Y700001G": DispatchStatusEntryDTO(state="DONE_OK", sid=0, t_recv_us=0)},
    )
    (events_dir / "order_snapshot.json").write_bytes(msgspec.json.encode(snap))
    (events_dir / "trade_report.json").write_bytes(msgspec.json.encode(trade))
    (events_dir / "ack_place.json").write_bytes(msgspec.json.encode(ack))
    (events_dir / "quote_snapshot.json").write_bytes(msgspec.json.encode(q_snap))
    (events_dir / "stock_asset.json").write_bytes(msgspec.json.encode(stock_asset))
    (events_dir / "credit_asset.json").write_bytes(msgspec.json.encode(credit_asset))
    (events_dir / "dispatch_status_zero.json").write_bytes(msgspec.json.encode(disp_zero))
    return snap, trade, ack


def generate_csvs() -> None:
    # fingerprint.csv
    fp_rows = [
        ("v1|htsc_credit_01|600000.SH|MARGIN_BUY|LIMIT|1000|102300|0|0", "209d4644e1dce621c0d52b28aea1b119"),
        ("v1|htsc_credit_01||DIRECT_REPAY|LIMIT|0|0|0|123456700", "d2fea7b0cdee549a3dc27fc9900e9c36"),
        (
            "v1|htsc_stock_01|000001.SZ|BUY|LIMIT|200|125000|0|0",
            fingerprint_v1_from_str("v1|htsc_stock_01|000001.SZ|BUY|LIMIT|200|125000|0|0"),
        ),
        (
            "v1|htsc_credit_01|688001.SH|COLLATERAL_BUY|SH_BEST5_IOC|200|0|501000|0",
            fingerprint_v1_from_str("v1|htsc_credit_01|688001.SH|COLLATERAL_BUY|SH_BEST5_IOC|200|0|501000|0"),
        ),
    ]
    with (OUT_DIR / "fingerprint.csv").open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["canonical", "fingerprint"])
        for c, f in fp_rows:
            assert fingerprint_v1_from_str(c) == f
            w.writerow([c, f])

    # e4.csv
    e4_rows = [
        ("float", "0.30000000000000004", 3000),
        ("float", "3.14159", 31416),
        ("float", "10.23", 102300),
        ("float", "-12.34565", -123457),
        ("float", "0.00005", 1),
        ("str", "10.23", 102300),
        ("str", "0.0001", 1),
        ("str", "500000", 5000000000),
        ("str", "12345.67", 123456700),
    ]
    with (OUT_DIR / "e4.csv").open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["kind", "input", "expected_e4"])
        for kind, inp, exp in e4_rows:
            if kind == "float":
                assert float_to_e4(float(inp)) == exp
            w.writerow([kind, inp, exp])

    # broker_tag.csv
    tag_rows = [
        ("Q", "1", "2026-12-02", "1", make_tag("Q", "1", date(2026, 12, 2), 1), "valid"),
        ("Q", "1", "2020-01-01", "1", make_tag("Q", "1", date(2020, 1, 1), 1), "valid"),
        ("Q", "A", "2026-12-02", "99999", make_tag("Q", "A", date(2026, 12, 2), 99999), "valid"),
        ("Q", "1", "2026-12-02", "1", "Q11Y700001H", "invalid"),
        ("Q", "1", "2026-12-02", "1", "Q11Y700010G", "invalid"),
        ("Q", "1", "2026-12-02", "1", "Q11Y7000", "invalid"),
    ]
    with (OUT_DIR / "broker_tag.csv").open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["prefix", "node_id", "trading_date", "counter", "tag", "validity"])
        for row in tag_rows:
            w.writerow(row)


def generate_sample_db(snap: OrderSnapshot, trade: TradeReport, ack: AckPayload) -> None:
    db_path = OUT_DIR / "sample.db"
    for ext in ("", "-wal", "-shm"):
        p = Path(str(db_path) + ext)
        if p.exists():
            p.unlink()

    db = Database(db_path)
    # migrate() mints a random seq epoch (meta.db_uuid); pin it so sample.db is reproducible byte-for-byte.
    with mock.patch("qmt_gateway.storage.migrate.uuid.uuid4", return_value=uuid.UUID(hex=GOLDEN_DB_UUID_HEX)):
        migrate(db, node_id="1")
    repo = GatewayRepo(db)
    accts = [
        AccountRef("htsc_stock_01", "htsc", "htsc-01", "8880001", AccountType.STOCK),
        AccountRef("htsc_credit_01", "htsc", "htsc-01", "8880002", AccountType.CREDIT),
    ]
    repo.sync_agents_and_accounts({"htsc-01": "htsc"}, accts, now_us=TS_US)
    with UnitOfWork(db) as uow:
        repo.record_agent_register(
            uow,
            agent_id="htsc-01",
            provider="htsc",
            instance_id="5f0c1e8a9b0123456789abcdef012345",
            host="WIN-QMT-01",
            agent_version="1.0.0",
            py_version="3.6.8",
            dispatch_mode="direct",  # intentional frozen legacy v1 golden sample
            now_us=TS_US,
        )
        repo.set_ingest_aseq(uow, "htsc-01", "5f0c1e8a9b0123456789abcdef012345", 1, 10, TS_US)
        repo.allocate_tag_counter(uow, "1", "20261202")
        uow.execute(
            """
            INSERT INTO orders(
                strategy_id, client_order_id, account_id, account_type, trading_day,
                exchange, symbol, biz, risk_class, side, price_type,
                price_e4, qty, op_type, order_type, pr_type, ref_price_e4, notional_e4,
                broker_tag, broker_order_id, state, state_source, broker_status,
                filled_qty, filled_amount_e4, avg_price_e4,
                status_filled_qty, status_filled_amount_e4, trade_qty_sum, trade_amount_sum_e4,
                cancel_state, req_fingerprint, agent_id, agent_instance_id, link_epoch,
                last_obs_gen, last_obs_aseq, last_obs_qseq, ack_seq,
                created_us, sent_us, dispatched_us, broker_ack_us, updated_us, version
            ) VALUES (
                'alpha1','cid-001','htsc_stock_01','STOCK','20261202',
                'SH','600000.SH','BUY','OPEN_LONG','BUY','LIMIT',
                102300,1000,23,1101,11,102300,102300000,
                'Q11Y700001G','100001','PARTIALLY_FILLED','BROKER',55,
                500,51150000,102300,500,51150000,500,51150000,
                'NONE','209d4644e1dce621c0d52b28aea1b119','htsc-01','5f0c1e8a9b0123456789abcdef012345',1,
                1,10,1,1,
                ?,?,?,?,?,2
            )
            """,
            (TS_US, TS_US, TS_US + 100, TS_US + 200, TS_US + 1000),
        )
        repo.insert_trade_or_ignore(
            uow,
            account_id="htsc_stock_01",
            trading_day="20261202",
            exchange="SH",
            broker_trade_id="T500001",
            broker_order_id="100001",
            order_uid=1,
            link_state="LINKED",
            symbol="600000.SH",
            side=Side.BUY,
            biz=OrderBiz.BUY,
            price_e4=102300,
            qty=500,
            amount_e4=51150000,
            commission_e4=15345,
            remark="Q11Y700001G",
            trade_time="093005",
            source="CALLBACK",
            recv_us=TS_US + 1000,
        )
        uow.execute(
            "INSERT INTO account_events("
            "account_id,seq,owner_strategy_id,owner_prev_seq,type,order_uid,trading_day,ts_us,payload_json"
            ") VALUES('htsc_stock_01',1,'alpha1',0,'ack',1,'20261202',?,?)",
            (TS_US, msgspec.json.encode(ack).decode("utf-8")),
        )
        uow.execute(
            "INSERT INTO account_events("
            "account_id,seq,owner_strategy_id,owner_prev_seq,type,order_uid,trading_day,ts_us,payload_json"
            ") VALUES('htsc_stock_01',2,'alpha1',1,'trade',1,'20261202',?,?)",
            (TS_US + 1000, msgspec.json.encode(trade).decode("utf-8")),
        )
        uow.execute(
            "INSERT INTO account_events("
            "account_id,seq,owner_strategy_id,owner_prev_seq,type,order_uid,trading_day,ts_us,payload_json"
            ") VALUES('htsc_stock_01',3,'alpha1',2,'order_update',1,'20261202',?,?)",
            (TS_US + 1000, msgspec.json.encode(snap).decode("utf-8")),
        )
        repo.insert_cancel_request(
            uow,
            order_uid=1,
            strategy_id="alpha1",
            client_cancel_id="ccid-1",
            source="CALLER",
            state="SENT",
            now_us=TS_US + 2000,
        )
        repo.upsert_external_order(
            uow,
            account_id="htsc_stock_01",
            trading_day="20261202",
            exchange="SH",
            broker_order_id="EXT999",
            symbol="600519.SH",
            remark="MANUAL",
            status=50,
            volume=100,
            traded_volume=0,
            price_e4=15000000,
            op_name="证券买入",
            conflict=False,
            last_obs_json="{}",
            now_us=TS_US + 3000,
        )
        repo.upsert_risk_switch(
            uow,
            scope="GLOBAL",
            scope_id="*",
            paused=False,
            reason=None,
            actor="internal:golden",
            now_us=TS_US,
        )
        repo.insert_recon_run(
            uow,
            account_id="htsc_stock_01",
            trigger="register",
            query_seq=1,
            started_us=TS_US,
            finished_us=TS_US + 500,
            result="OK",
            stats={"total_orders": 1, "changed_orders": 1},
        )
        repo.insert_audit(
            uow,
            now_us=TS_US,
            actor="internal:golden",
            action="INIT",
            target="sample.db",
            detail={"version": PROTOCOL_VERSION},
        )
        repo.upsert_discovered_account(
            uow,
            agent_id="htsc-01",
            provider="htsc",
            broker_account_id="8880003",
            reported_types="CREDIT",
            instance_id="5f0c1e8a9b0123456789abcdef012345",
            now_us=TS_US + 4000,
        )

    db.checkpoint("TRUNCATE")
    db.close()


def generate_configs() -> None:
    cfg_dir = OUT_DIR / "config"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    (cfg_dir / "valid_special_token.yaml").write_text(
        """node_id: "1"
timezone: Asia/Shanghai
database:
  path: /tmp/golden.db
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
agents:
  htsc-01: {provider: htsc, auth_token: "${ENV:GOLDEN_SPECIAL_TOKEN}"}
accounts:
  htsc_stock_01: {agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}
quotes:
  source_agents: [htsc-01]
""",
        encoding="utf-8",
    )
    (cfg_dir / "invalid_shared_token.yaml").write_text(
        """node_id: "1"
shared_token: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
agents: {}
accounts: {}
""",
        encoding="utf-8",
    )
    (cfg_dir / "invalid_phase2_admin.yaml").write_text(
        """node_id: "1"
admin:
  bind: "127.0.0.1:8080"
agent_listen:
  endpoints: ["tcp://127.0.0.1:7101"]
agents: {}
accounts: {}
""",
        encoding="utf-8",
    )


# ---------------------------------------------------------------------------------------------------------------
# Northbound vectors (tests/fixtures/wire_golden/northbound/, design D2/D9/D17/D18, doc §12.8/§20.8/§20.9)
# ---------------------------------------------------------------------------------------------------------------

NB_TS_US = 1765000000000001
NB_ACC = "htsc_stock_01"
NB_CREDIT = "htsc_credit_01"
NB_EPOCH = "db-3b9e0c4f6a7d4e1fb2c3d4e5f6a7b8c9"
NB_SECRET = "qgw-golden-synthetic-secret_0123456789ABCDEFabcdef-_xyz"
# Synthetic channel-binding bytes only: SHA-256 of fixed labels, never derived from a real certificate.
NB_CB_A = hashlib.sha256(b"qgw-test-cert-A").digest()
NB_CB_B = hashlib.sha256(b"qgw-test-cert-B").digest()
NB_CB_C = hashlib.sha256(b"qgw-test-cert-C").digest()

NB_README = """# 北向黄金向量（`northbound/`）

由 `tools/gen_golden_vectors.py` 确定性生成（`uv run python tools/gen_golden_vectors.py`，重复运行无差异），
是 `qgw-nb/1` 北向线协议（doc/design.md §20.8–§20.9，设计 D2/D4/D9/D17/D18）的语言中立回归基线。
任何改变本目录内容的修改都必须同时提交重新生成的文件，并按协议版本规则评审。

目录内容（括号内为比对方式）：

- `frames/<name>.json` + `frames/<name>.msgpack`（**结构比对**）：会话期消息成对样本——事件帧
  （`ack`/`order_update`/`trade`，含 `own`/`pseq`）、`quote`、`account_status`、`replay_done`、`resync`、
  双向 `hb`、全部 `bye` 组合、29 个 RPC 方法各一对 `rpc_req`/`rpc_resp`、截断的 `cancel_all`、
  服务端发起的 `sys.ping` 与典型错误应答。
- `handshake/<name>.json`（严格解码 + 结构比对）：握手帧 JSON 正向样本（`challenge`/`hello`/`hello_ack`/
  `auth_fail` 及其错误 `data` 形状）；`hello.proof` 与 `hello_ack.server_proof` 是 `nb_auth_vectors.json`
  基准用例的真实值。
- `handshake/neg_*`（必须得到 `E_BAD_FRAME`）：MessagePack 编码的握手帧、任意深度重复键、嵌套深度 33。
- `manifest.json`：每个帧样本的方向、`t`/`m`、`p` 与 `e.data` 对应的 schema `$defs` 名称与期望结果。
- `nb_auth_vectors.json`（**逐字节**）：握手转录 `T_c`/`T_s`、`params`、`K`、`proof`/`server_proof`——
  全部转录字段单点变异、`null`≡省略、空纪元、`-1`/`-2` 游标、两个合成通道绑定候选、base64url 正负例。
- `ws_vectors.json`（**逐字节**）：RFC 6455 示例帧（掩码、分片、控制帧、126/127 长度头）、关闭帧、
  `Sec-WebSocket-Accept` 与 101 响应。
- `nb_wire.schema.json`（文件逐字节）：全部北向线上类型的 JSON Schema（draft 2020-12）。

## 比对方式

- **逐字节**：转录、HMAC 证明、base64url 文本、WebSocket 成帧与 Accept 不允许任何实现差异；以十六进制
  （`*_hex`）或无填充 base64url 给出。独立实现必须按 `inputs` 重算并与 `outputs` 完全相等。
- **结构比对**：常规 map 帧（JSON 与 MessagePack）按解码后的结构比较——键集合与取值相同即通过，不要求键序、
  空白或 MessagePack 整数宽度相同。同名 `.json` 与 `.msgpack` 解码结果必须相等。接收方忽略未知字段；
  带默认值的键可省略（`omit_defaults`），`null` 与省略在 schema 标注为可空的键上等价。
- **严格解码**：Gateway 对北向入站帧（握手与会话期）拒绝任意深度的重复键与超过 32 层的嵌套（顶层信封 map
  计 1 层）；握手帧只接受 JSON。

## `nb_auth_vectors.json` 用法

每个 `cases[i]` 给出 `inputs`（口令、`challenge.p`、客户端所见 `cb_data_hex`、去掉 `proof` 的 `hello.p`
原文——键缺失表示省略、`null` 表示显式 `null`——以及去掉 `server_proof` 的 `hello_ack.p`）与 `outputs`
（`key_hex`、`params`、`t_c_hex`、`proof`、`t_s_hex`、`server_proof`）。`expect` 说明该用例与基准的关系
（`equals_base`、`differs_from_base:<输出字段>` 等，见文件内 `expect_legend`）。`cb_candidates` 给出服务端
两个候选指纹与客户端分别看到 A/B/C 时的匹配下标（`-1` 表示失败）与绑定到匹配候选的 `server_proof`。
`b64url_32` 的负例（非零尾比特、长度、填充、标准字母表、16 字节随机数、空白）必须被拒绝。
全部通道绑定字节都是合成值（固定标签的 SHA-256），本目录不含任何证书或私钥。

## `nb_wire.schema.json` 用法

- `$defs`：每个北向 DTO 及其嵌套复用的领域类型；`properties` 给出键与类型，`required` 为必填键，
  `default` 为省略时的取值，可空键为 `anyOf [..., {"type": "null"}]`，整数上下界为 `minimum`/`maximum`，
  值域为 `enum`。
- `x-qgw-methods`：方法名 → `params`/`result` 的 `$ref`（29 个方法，与 `northbound/rpc.py` 方法表一致）。
- `x-qgw-messages`：消息类型 → `p` 的 `$ref`（`hb.server`/`hb.client` 区分方向；`null` 表示无 `p`；
  `rpc_req`/`rpc_resp` 的 `p` 见 `x-qgw-methods`）。
- `x-qgw-envelope`：信封级约束（`rpc_req` 的 `id ∈ [1, 2^53-1]` 与 `m`）。
- `x-qgw-error-data`：错误码 → `e.data` 的 `$ref`；未列出的错误码不带 `data`。
- 正则以 `$(?!\\\\n)` 结尾：Python 的 `$` 也匹配结尾换行之前的位置，后行断言堵住该缺口；在 ECMA-262 正则中
  它是空操作。`EventRecordDTO.payload` 为 `{}`（任意 JSON 值），按同级 `type` 解释为 `AckPayload`、
  `OrderSnapshot` 或 `TradeReport`。
"""


def _nb_dir() -> Path:
    return OUT_DIR / "northbound"


def _dump_json(path: Path, obj: Any) -> None:
    path.write_text(json.dumps(obj, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def _nb_struct_name(t: Any) -> str | None:
    return None if t is None else str(t.__name__)


def _nb_challenge_p() -> dict[str, Any]:
    return {
        "proto": NB_PROTO,
        "gateway_id": "qgw-1",
        "server_nonce": nb_auth.b64url_encode(bytes(range(32))),
        "codecs": ["msgpack", "json"],
        "cb_type": "qgw-cert-sha256",
        "auth": ["hmac-sha256"],
    }


def _nb_hello_p() -> dict[str, Any]:
    """Wire ``hello.p`` without ``proof`` (key order as the ``Hello`` DTO)."""
    return {
        "strategy_id": "alpha1",
        "client_instance_id": "c2a9f0e1b3d4a5f6",
        "client_nonce": nb_auth.b64url_encode(bytes(range(32, 64))),
        "accounts": [NB_ACC, NB_CREDIT],
        "last_seq_map": {NB_ACC: 1203, NB_CREDIT: -1},
        "seq_epoch": NB_EPOCH,
        "codecs": ["msgpack", "json"],
        "channel_mode": "multiplexed",
        "max_frame_bytes": 33554432,
        "sdk": "qgw-sdk-py/0.2.0",
    }


def _nb_ack_p() -> dict[str, Any]:
    """``hello_ack.p`` without ``server_proof``; ``server_us`` is display-only and outside ``T_s``."""
    return {
        "session_id": "s-9f1c2a7b0d3e4f56",
        "codec": "msgpack",
        "gateway_id": "qgw-1",
        "seq_epoch": NB_EPOCH,
        "accounts": [NB_CREDIT, NB_ACC],
        "can_trade": True,
        "observe_all": False,
        "hb_interval_ms": 1000,
        "hb_timeout_ms": 10000,
        "max_frame_bytes": 1048576,
        "server_us": NB_TS_US + 449,
    }


def _nb_auth_compute(
    secret: str, challenge: dict[str, Any], cb_data: bytes, hello: dict[str, Any], ack: dict[str, Any]
) -> dict[str, Any]:
    key = nb_auth.derive_key(secret)
    params = nb_auth.params_string(
        accounts=hello.get("accounts"),
        last_seq_map=hello.get("last_seq_map"),
        seq_epoch=hello.get("seq_epoch"),
        codecs=hello["codecs"],
        channel_mode=hello.get("channel_mode"),
        max_frame_bytes=hello.get("max_frame_bytes"),
    )
    t_c = nb_auth.client_transcript(
        proto=challenge["proto"],
        gateway_id=challenge["gateway_id"],
        server_nonce=nb_auth.b64url_decode_32(challenge["server_nonce"]),
        server_codecs=challenge["codecs"],
        auth=challenge["auth"],
        cb_type=challenge["cb_type"],
        cb_data=cb_data,
        client_nonce=nb_auth.b64url_decode_32(hello["client_nonce"]),
        strategy_id=hello["strategy_id"],
        client_instance_id=hello["client_instance_id"],
        params=params,
    )
    t_s = nb_auth.server_transcript(
        t_c=t_c,
        session_id=ack["session_id"],
        codec=ack["codec"],
        gateway_id=ack["gateway_id"],
        seq_epoch=ack["seq_epoch"],
        accounts=ack["accounts"],
        can_trade=ack["can_trade"],
        observe_all=ack["observe_all"],
        hb_interval_ms=ack["hb_interval_ms"],
        hb_timeout_ms=ack["hb_timeout_ms"],
        max_frame_bytes=ack["max_frame_bytes"],
    )
    return {
        "key_hex": key.hex(),
        "params": params.decode("utf-8"),
        "t_c_hex": t_c.hex(),
        "proof": nb_auth.b64url_encode(nb_auth.client_proof(key, t_c)),
        "t_s_hex": t_s.hex(),
        "server_proof": nb_auth.b64url_encode(nb_auth.server_proof(key, t_s)),
    }


def _nb_auth_case(
    name: str,
    *,
    expect: str,
    note: str,
    secret: str = NB_SECRET,
    challenge: dict[str, Any] | None = None,
    cb_data: bytes = NB_CB_A,
    hello: dict[str, Any] | None = None,
    ack: dict[str, Any] | None = None,
) -> dict[str, Any]:
    ch = challenge if challenge is not None else _nb_challenge_p()
    he = hello if hello is not None else _nb_hello_p()
    ak = ack if ack is not None else _nb_ack_p()
    return {
        "name": name,
        "expect": expect,
        "note": note,
        "inputs": {"secret": secret, "challenge": ch, "cb_data_hex": cb_data.hex(), "hello": he, "hello_ack": ak},
        "outputs": _nb_auth_compute(secret, ch, cb_data, he, ak),
    }


def _with(base: dict[str, Any], **changes: Any) -> dict[str, Any]:
    out = dict(base)
    out.update(changes)
    return out


def _without(base: dict[str, Any], key: str) -> dict[str, Any]:
    return {k: v for k, v in base.items() if k != key}


def _nb_auth_vectors() -> dict[str, Any]:
    ch, he, ak = _nb_challenge_p(), _nb_hello_p(), _nb_ack_p()
    tc = "differs_from_base:t_c_hex,proof,t_s_hex,server_proof"
    ts = "differs_from_base:t_s_hex,server_proof"
    same = "equals_base"
    cases = [_nb_auth_case("base", expect="base", note="reference handshake (cb candidate A)")]
    # Single-point mutations of every T_c input.
    t_c_mutations: list[tuple[str, dict[str, Any], bytes, dict[str, Any]]] = [
        ("tc_proto", _with(ch, proto="qgw-nb/2"), NB_CB_A, he),
        ("tc_gateway_id", _with(ch, gateway_id="qgw-2"), NB_CB_A, he),
        ("tc_server_nonce", _with(ch, server_nonce=nb_auth.b64url_encode(bytes(range(100, 132)))), NB_CB_A, he),
        ("tc_server_codecs", _with(ch, codecs=["json"]), NB_CB_A, he),
        ("tc_auth", _with(ch, auth=["hmac-sha256", "x-future"]), NB_CB_A, he),
        ("tc_cb_type_none", _with(ch, cb_type="none"), b"", he),
        ("tc_cb_type_curve", _with(ch, cb_type="qgw-curve-server-key"), NB_CB_A, he),
        ("tc_cb_data_candidate_b", ch, NB_CB_B, he),
        ("tc_client_nonce", ch, NB_CB_A, _with(he, client_nonce=nb_auth.b64url_encode(bytes(range(200, 232))))),
        ("tc_strategy_id", ch, NB_CB_A, _with(he, strategy_id="alpha2")),
        ("tc_client_instance_id", ch, NB_CB_A, _with(he, client_instance_id="c2a9f0e1b3d4a5f7")),
        ("tc_accounts", ch, NB_CB_A, _with(he, accounts=[NB_ACC])),
        ("tc_last_seq_map", ch, NB_CB_A, _with(he, last_seq_map={NB_ACC: 1204, NB_CREDIT: -1})),
        ("tc_seq_epoch", ch, NB_CB_A, _with(he, seq_epoch="db-" + "0" * 32)),
        ("tc_seq_epoch_empty", ch, NB_CB_A, _with(he, seq_epoch="")),
        ("tc_client_codecs_order", ch, NB_CB_A, _with(he, codecs=["json", "msgpack"])),
        ("tc_channel_mode", ch, NB_CB_A, _with(he, channel_mode="split")),
        ("tc_max_frame_bytes", ch, NB_CB_A, _with(he, max_frame_bytes=1048576)),
    ]
    for name, c, cb, h in t_c_mutations:
        cases.append(_nb_auth_case(name, expect=tc, note="single-point T_c mutation", challenge=c, cb_data=cb, hello=h))
    cases.append(
        _nb_auth_case(
            "key_secret",
            expect="differs_from_base:key_hex,proof,server_proof",
            note="different secret => different K, same transcripts",
            secret=NB_SECRET + "2",
        )
    )
    # Single-point mutations of every T_s input (hello_ack fields except server_us).
    t_s_mutations: list[tuple[str, dict[str, Any]]] = [
        ("ts_session_id", _with(ak, session_id="s-0000000000000000")),
        ("ts_codec", _with(ak, codec="json")),
        ("ts_gateway_id", _with(ak, gateway_id="qgw-2")),
        ("ts_seq_epoch", _with(ak, seq_epoch="db-" + "f" * 32)),
        ("ts_accounts", _with(ak, accounts=[NB_ACC])),
        ("ts_can_trade", _with(ak, can_trade=False)),
        ("ts_observe_all", _with(ak, observe_all=True)),
        ("ts_hb_interval_ms", _with(ak, hb_interval_ms=60000)),
        ("ts_hb_timeout_ms", _with(ak, hb_timeout_ms=20000)),
        ("ts_max_frame_bytes", _with(ak, max_frame_bytes=2097152)),
    ]
    for name, a in t_s_mutations:
        cases.append(_nb_auth_case(name, expect=ts, note="single-point T_s mutation", ack=a))
    cases.append(
        _nb_auth_case("ts_server_us_ignored", expect=same, note="server_us is outside T_s", ack=_with(ak, server_us=1))
    )
    cases.append(
        _nb_auth_case(
            "ts_accounts_order_ignored",
            expect=same,
            note="hello_ack.accounts enter T_s UTF-8 sorted",
            ack=_with(ak, accounts=[NB_ACC, NB_CREDIT]),
        )
    )
    cases.append(
        _nb_auth_case(
            "hello_accounts_order_ignored",
            expect=same,
            note="hello.accounts enter params UTF-8 sorted",
            hello=_with(he, accounts=[NB_CREDIT, NB_ACC]),
        )
    )
    cases.append(
        _nb_auth_case(
            "hello_sdk_ignored", expect=same, note="hello.sdk is outside T_c", hello=_with(he, sdk="other-sdk/9")
        )
    )
    # null == omitted normalization: each optional field, null and omitted, against an explicit canonical value.
    minimal = {k: he[k] for k in ("strategy_id", "client_instance_id", "client_nonce", "codecs")}
    cases.append(
        _nb_auth_case("min_all_omitted", expect="base_min", note="every optional field omitted", hello=minimal)
    )
    for fld in ("accounts", "last_seq_map", "seq_epoch", "channel_mode", "max_frame_bytes"):
        cases.append(
            _nb_auth_case(
                f"min_{fld}_null",
                expect="equals_base_min",
                note=f"{fld}: null == omitted",
                hello=_with(minimal, **{fld: None}),
            )
        )
    for fld, canon in (
        ("last_seq_map", {}),
        ("seq_epoch", ""),
        ("channel_mode", "multiplexed"),
        ("max_frame_bytes", 33554432),
    ):
        cases.append(
            _nb_auth_case(
                f"min_{fld}_explicit_default",
                expect="equals_base_min",
                note=f"{fld}: explicit canonical value == omitted",
                hello=_with(minimal, **{fld: canon}),
            )
        )
    cases.append(
        _nb_auth_case(
            "min_accounts_explicit",
            expect="differs_from_base_min:params,t_c_hex,proof,t_s_hex,server_proof",
            note="explicit accounts differ from '*' even when equal to all allowed accounts",
            hello=_with(minimal, accounts=[NB_ACC, NB_CREDIT]),
        )
    )
    cases.append(
        _nb_auth_case(
            "cursor_minus1_minus2",
            expect=tc,
            note="last_seq_map values -2 (reset) and -1 (live only)",
            hello=_with(he, last_seq_map={NB_ACC: -2, NB_CREDIT: -1}),
        )
    )
    cases.append(
        _nb_auth_case(
            "cursor_zero_and_max",
            expect=tc,
            note="last_seq_map values 0 and 2^63-1",
            hello=_with(he, last_seq_map={NB_ACC: 0, NB_CREDIT: 2**63 - 1}),
        )
    )
    # Two synthetic server-side cb candidates (proxy certificate rotation overlap); server_proof binds T_c*.
    cb_hello = _with(he)
    key = nb_auth.derive_key(NB_SECRET)
    cand_cases = []
    for client_cb, label in ((NB_CB_A, "A"), (NB_CB_B, "B"), (NB_CB_C, "C")):
        out = _nb_auth_compute(NB_SECRET, ch, client_cb, cb_hello, ak)
        transcripts = [
            bytes.fromhex(_nb_auth_compute(NB_SECRET, ch, cb, cb_hello, ak)["t_c_hex"]) for cb in (NB_CB_A, NB_CB_B)
        ]
        idx = nb_auth.verify_client_proof(key, transcripts, nb_auth.b64url_decode_32(out["proof"]))
        cand_cases.append(
            {
                "name": f"client_sees_{label}",
                "client_cb_data_hex": client_cb.hex(),
                "proof": out["proof"],
                "expected_match_index": idx,
                "server_proof": out["server_proof"] if idx >= 0 else None,
            }
        )
    valid = nb_auth.b64url_encode(bytes(range(32)))
    tail = valid[-1]
    alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
    bad_tail = valid[:-1] + alphabet[alphabet.index(tail) + 1]
    b64_negative = [
        {"value": bad_tail, "reason": "non-zero tail bits (43 chars, decodes to 32 bytes)"},
        {"value": valid[:-1] + alphabet[alphabet.index(tail) | 3], "reason": "non-zero tail bits (both low bits set)"},
        {"value": valid[:-1], "reason": "42 characters"},
        {"value": valid + "A", "reason": "44 characters"},
        {"value": valid + "=", "reason": "padding"},
        {"value": valid[:-2] + "+/", "reason": "standard base64 alphabet"},
        {"value": nb_auth.b64url_encode(bytes(16)), "reason": "16-byte nonce"},
        {"value": " " + valid[1:], "reason": "whitespace"},
    ]
    b64_positive = [
        {"value": valid, "hex": bytes(range(32)).hex()},
        {"value": nb_auth.b64url_encode(b"\xff" * 32), "hex": (b"\xff" * 32).hex()},
        {"value": nb_auth.b64url_encode(bytes(32)), "hex": bytes(32).hex()},
    ]
    return {
        "description": "qgw-nb/1 handshake transcript and proof vectors (design D9, doc §20.8). Byte-exact.",
        "encoding": {
            "t_c_hex/t_s_hex": "lower-case hex of the transcript bytes",
            "proof/server_proof": "unpadded base64url of HMAC-SHA256(K, T)",
            "key_hex": "K = HMAC-SHA256(UTF8(secret), 'qgw-nb/1 key')",
            "cb_data_hex": "synthetic channel-binding bytes (SHA-256 of a fixed label), empty when cb_type=none",
            "inputs.hello": "hello.p exactly as on the wire minus proof; absent key = omitted, null = null",
        },
        "expect_legend": {
            "base": "reference case",
            "base_min": "reference case for minimal hello (all optional fields omitted)",
            "equals_base": "all outputs equal the 'base' case",
            "equals_base_min": "all outputs equal the 'min_all_omitted' case",
            "differs_from_base:<fields>": "listed outputs differ from 'base'",
            "differs_from_base_min:<fields>": "listed outputs differ from 'min_all_omitted'",
        },
        "cases": cases,
        "cb_candidates": {
            "server_candidates_hex": [NB_CB_A.hex(), NB_CB_B.hex()],
            "inputs": {"secret": NB_SECRET, "challenge": ch, "hello": cb_hello, "hello_ack": ak},
            "cases": cand_cases,
        },
        "b64url_32": {"positive": b64_positive, "negative": b64_negative},
    }


def _nb_ws_vectors() -> dict[str, Any]:
    hello = b"Hello"
    mask = bytes.fromhex("37fa213d")
    frames: list[dict[str, Any]] = []

    def add(name: str, opcode: int, payload: bytes, *, mask_b: bytes | None = None, fin: bool = True) -> None:
        frame = ws_mod.encode_ws_frame(opcode, payload, mask=mask_b, fin=fin)
        frames.append(
            {
                "name": name,
                "opcode": opcode,
                "fin": fin,
                "mask_hex": None if mask_b is None else mask_b.hex(),
                "payload_hex": payload.hex(),
                "frame_hex": frame.hex(),
            }
        )

    add("rfc6455_text_unmasked_hello", ws_mod.OP_TEXT, hello)
    add("rfc6455_text_masked_hello", ws_mod.OP_TEXT, hello, mask_b=mask)
    add("rfc6455_fragment_1_unmasked", ws_mod.OP_TEXT, b"Hel", fin=False)
    add("rfc6455_fragment_2_unmasked", ws_mod.OP_CONT, b"lo")
    add("rfc6455_ping_unmasked_hello", ws_mod.OP_PING, hello)
    add("rfc6455_pong_masked_hello", ws_mod.OP_PONG, hello, mask_b=mask)
    add("rfc6455_binary_256_unmasked", ws_mod.OP_BINARY, bytes(i % 256 for i in range(256)))
    add("binary_256_masked", ws_mod.OP_BINARY, bytes(i % 256 for i in range(256)), mask_b=mask)
    for code in (ws_mod.CLOSE_NORMAL, ws_mod.CLOSE_GOING_AWAY, ws_mod.CLOSE_POLICY, ws_mod.CLOSE_TOO_BIG):
        add(f"close_{code}_unmasked", ws_mod.OP_CLOSE, ws_mod.close_payload(code))
        add(f"close_{code}_masked", ws_mod.OP_CLOSE, ws_mod.close_payload(code), mask_b=mask)
    big_head = ws_mod.encode_ws_frame(ws_mod.OP_BINARY, bytes(65536))[:10]
    key = "dGhlIHNhbXBsZSBub25jZQ=="
    return {
        "description": "RFC 6455 example frames and handshake values (design D4, doc §20.5). Byte-exact.",
        "accept": [
            {"key": key, "accept": ws_mod.ws_accept(key), "source": "RFC 6455 section 1.3"},
            {"key": "AAAAAAAAAAAAAAAAAAAAAA==", "accept": ws_mod.ws_accept("AAAAAAAAAAAAAAAAAAAAAA==")},
        ],
        "upgrade_response": [
            {"key": key, "subprotocol": NB_WS_SUBPROTOCOL, "response": ws_mod.upgrade_response(key).decode("ascii")}
        ],
        "frames": frames,
        "large_frames": [
            {
                "name": "rfc6455_binary_65536_unmasked",
                "opcode": ws_mod.OP_BINARY,
                "fin": True,
                "mask_hex": None,
                "payload_len": 65536,
                "payload_byte": "0x00 (all zero)",
                "frame_head_hex": big_head.hex(),
            }
        ],
    }


def _nb_samples() -> dict[str, Any]:
    """Shared sample DTOs for northbound frames."""
    snap, trade, ack, q_snap, stock_asset, _credit = _sample_events()
    return {"snap": snap, "trade": trade, "ack": ack, "quote": q_snap, "stock_asset": stock_asset}


def _nb_rpc_examples(sm: dict[str, Any]) -> dict[str, tuple[msgspec.Struct, msgspec.Struct]]:
    snap: OrderSnapshot = sm["snap"]
    trade: TradeReport = sm["trade"]
    ack: AckPayload = sm["ack"]
    status = [
        nbw.AccountStatusDTO(
            account_id=NB_CREDIT,
            account_type=AccountType.CREDIT,
            readiness=AccountReadiness.RECONCILING,
            state_ver=2,
            ts_us=NB_TS_US,
        ),
        nbw.AccountStatusDTO(
            account_id=NB_ACC,
            account_type=AccountType.STOCK,
            readiness=AccountReadiness.READY,
            state_ver=5,
            ts_us=NB_TS_US,
        ),
    ]
    events = [
        nbw.EventRecordDTO(
            account_id=NB_ACC,
            seq=1204,
            pseq=1199,
            own="alpha1",
            type="ack",
            order_uid=1,
            ts_us=NB_TS_US,
            payload=msgspec.Raw(msgspec.json.encode(ack)),
        ),
        nbw.EventRecordDTO(
            account_id=NB_ACC,
            seq=1206,
            pseq=1204,
            own="alpha1",
            type="trade",
            order_uid=1,
            ts_us=NB_TS_US + 1000,
            payload=msgspec.Raw(msgspec.json.encode(trade)),
        ),
    ]
    job = nbw.NbDownloadJob(
        job_id="dl-0001",
        state="RUNNING",
        total=2,
        done=1,
        failed=[["000001.SZ", "E_QMT_DATA_NOT_READY"]],
        queued_us=NB_TS_US,
        started_us=NB_TS_US + 10,
    )
    return {
        "place_order": (
            nbw.PlaceOrderParams(
                account_id=NB_ACC,
                client_order_id="cid-001",
                biz=OrderBiz.BUY,
                symbol="600000.SH",
                qty=1000,
                price_e4=102300,
                tags={"desk": "quant"},
            ),
            nbw.PlaceOrderResultDTO(order=snap, ack_seq=1204, duplicate=False),
        ),
        "cancel_order": (
            nbw.CancelOrderParams(account_id=NB_ACC, order_uid=1, client_cancel_id="ccid-1"),
            nbw.CancelOrderResultDTO(cancel_uid=1, order=snap, cancel_state=CancelState.SENT, ack_seq=1207),
        ),
        "cancel_all": (
            nbw.CancelAllParams(account_id=NB_ACC, symbol="600000.SH"),
            nbw.CancelAllResultDTO(
                cancelled=[
                    nbw.CancelSummaryDTO(order_uid=1, cancel_uid=2, cancel_state=CancelState.SENT),
                    nbw.CancelSummaryDTO(order_uid=3, cancel_uid=4, cancel_state=CancelState.DEFERRED),
                ],
                cancelled_count=2,
                skipped=1,
                truncated=False,
            ),
        ),
        "get_order": (nbw.GetOrderParams(order_uid=1), nbw.GetOrderResultDTO(order=snap)),
        "query_orders": (
            nbw.QueryOrdersParams(
                account_id=NB_ACC,
                symbol="600000.SH",
                trading_day="20261202",
                states=[OrderState.ACCEPTED, OrderState.PARTIALLY_FILLED],
                limit=50,
            ),
            nbw.QueryOrdersResultDTO(orders=[snap]),
        ),
        "query_trades": (
            nbw.QueryTradesParams(account_id=NB_ACC, order_uid=1, trading_day="20261202", limit=50, offset=0),
            nbw.QueryTradesResultDTO(trades=[trade]),
        ),
        "get_asset": (
            nbw.GetAssetParams(account_id=NB_ACC, max_age_ms=500),
            nbw.GetAssetResultDTO(account_type=AccountType.STOCK, stock=sm["stock_asset"]),
        ),
        "get_positions": (
            nbw.GetPositionsParams(account_id=NB_ACC),
            nbw.GetPositionsResultDTO(
                positions=[
                    Position(
                        account_id=NB_ACC,
                        symbol="600000.SH",
                        name="浦发银行",
                        total_qty=1500,
                        available_qty=1000,
                        cost_price_e4=101000,
                        last_price_e4=102300,
                        market_value_e4=153450000,
                        obs_us=NB_TS_US,
                    )
                ]
            ),
        ),
        "get_debts": (
            nbw.GetDebtsParams(account_id=NB_CREDIT, max_age_ms=0),
            nbw.GetDebtsResultDTO(
                debts=[
                    CreditDebt(
                        compact_id="C0001",
                        kind="FIN",
                        symbol="600000.SH",
                        open_date="20261101",
                        due_date="20270501",
                        orig_amount_e4=100000000,
                        remaining_amount_e4=50000000,
                        interest_e4=12345,
                    )
                ]
            ),
        ),
        "get_account_status": (nbw.GetAccountStatusParams(), nbw.GetAccountStatusResultDTO(accounts=status)),
        "read_events": (
            nbw.ReadEventsParams(account_id=NB_ACC, after_seq=1199, limit=100, owner="alpha1"),
            nbw.ReadEventsResultDTO(events=events),
        ),
        "subscribe_quotes": (
            nbw.SubscribeQuotesParams(symbols=["600000.SH", "000001.SZ"]),
            nbw.SubscribeQuotesResultDTO(
                subscribed=["600000.SH"], newly_subscribed=["600000.SH"], failed={"000001.SZ": "E_QMT_REJECTED"}
            ),
        ),
        "unsubscribe_quotes": (
            nbw.UnsubscribeQuotesParams(symbols=["600000.SH"]),
            nbw.UnsubscribeQuotesResultDTO(unsubscribed=["600000.SH"]),
        ),
        "get_snapshot": (
            nbw.GetSnapshotParams(symbols=["600000.SH", "000001.SZ"], fallback=True),
            nbw.GetSnapshotResultDTO(
                entries={
                    "600000.SH": nbw.SnapshotEntryDTO(q=sm["quote"], age_ms=12, stale=False),
                    "000001.SZ": nbw.SnapshotEntryDTO(stale=True),
                }
            ),
        ),
        "get_instrument_detail": (
            nbw.GetInstrumentDetailParams(symbol="600000.SH", max_age_s=600),
            nbw.GetInstrumentDetailResultDTO(
                detail=nbw.NbInstrumentDetail(
                    symbol="600000.SH",
                    exchange="SH",
                    name="浦发银行",
                    instrument_class="MAIN",
                    price_tick_e4=100,
                    up_limit_e4=111300,
                    down_limit_e4=91100,
                    pre_close_e4=101200,
                    total_volume=29352000000,
                    open_date="19991110",
                    suspended=False,
                )
            ),
        ),
        "get_market_data": (
            nbw.GetMarketDataParams(
                symbols=["600000.SH"],
                period="1d",
                start_time="20261101",
                end_time="20261202",
                fields=["open", "close"],
                dividend_type="front",
            ),
            nbw.NbMarketData(
                data={
                    "600000.SH": nbw.NbMarketTable(
                        columns=["open", "close"], index=["20261201", "20261202"], rows=[[10.1, 10.23], [10.2, None]]
                    )
                }
            ),
        ),
        "download_history_data": (
            nbw.DownloadHistoryDataParams(
                symbols=["600000.SH", "000001.SZ"], period="1m", start_date="20261101", end_date="20261202"
            ),
            nbw.DownloadJobResultDTO(job=job),
        ),
        "download_status": (nbw.DownloadStatusParams(job_id="dl-0001"), nbw.DownloadJobResultDTO(job=job)),
        "get_etf_info": (
            nbw.GetEtfInfoParams(symbol="510300.SH"),
            nbw.GetEtfInfoResultDTO(
                etf=nbw.NbEtfInfo(
                    symbol="510300.SH",
                    exchange="SH",
                    stocks_count=300,
                    pr_code="510301",
                    pre_trading_day="20261201",
                    nav_per_cu_e4=39876543210,
                    report_unit_qty=900000,
                    enable_creation=True,
                    enable_redemption=True,
                )
            ),
        ),
        "get_etf_valuation": (
            nbw.GetEtfValuationParams(symbols=["510300.SH"]),
            nbw.GetEtfValuationResultDTO(
                valuations={
                    "510300.SH": EtfValuation(
                        symbol="510300.SH",
                        exch_ts_ms=1764639000500,
                        recv_us=NB_TS_US,
                        last_e4=44310,
                        iopv_e4=44302,
                        iopv_premium_ratio_bp=2,
                    )
                }
            ),
        ),
        "get_bond_info": (
            nbw.GetBondInfoParams(symbol="113050.SH"),
            nbw.GetBondInfoResultDTO(
                bond=BondDetail(
                    symbol="113050.SH",
                    exchange="SH",
                    obs_us=NB_TS_US,
                    cb_state="TRADING",
                    face_value_e4=1000000,
                    conv_price_e4=63600,
                    bond_last_e4=1185000,
                    conv_premium_ratio_bp=1520,
                    due_date="20270615",
                )
            ),
        ),
        "get_sector_list": (
            nbw.GetSectorListParams(category="index"),
            nbw.GetSectorListResultDTO(sectors=["沪深300", "上证50"]),
        ),
        "get_sector_stocks": (
            nbw.GetSectorStocksParams(sector="沪深300"),
            nbw.GetSectorStocksResultDTO(symbols=["600000.SH", "000001.SZ"]),
        ),
        "get_divid_factors": (
            nbw.GetDividFactorsParams(symbol="600000.SH", start_date="20250101"),
            nbw.GetDividFactorsResultDTO(
                factors=[
                    DividendFactor(
                        ex_date="20250717",
                        ex_ts_ms=1752681600000,
                        interest_e4=4100,
                        allot_price_e4=0,
                        stock_bonus_bp=0,
                        stock_gift_bp=0,
                        allot_num_bp=0,
                        dr_e8=99600000,
                    )
                ]
            ),
        ),
        "get_trading_dates": (
            nbw.GetTradingDatesParams(market="SH", start_date="20261201", end_date="20261204"),
            nbw.GetTradingDatesResultDTO(dates=["20261201", "20261202", "20261203", "20261204"]),
        ),
        "get_quote_channel": (
            nbw.GetQuoteChannelParams(),
            nbw.GetQuoteChannelResultDTO(
                url="zmqpub+tcp://127.0.0.1:7311",
                server_curve_public_key="rq:rM>}U?@Lns47E1%kR.o@n%FcmmsL/@{H8]yf7",
                topic_prefix="q.0123456789abcdef012345.",
                hb_topic="h.0123456789abcdef012345|",
                codec="msgpack",
                hb_interval_ms=1000,
            ),
        ),
        "sys.ping": (nbw.SysPingParams(), nbw.SysPingResultDTO(server_us=NB_TS_US + 5)),
        "get_account_mappings": (
            nbw.GetAccountMappingsParams(include_revoked=False, agent_id="htsc-01"),
            nbw.GetAccountMappingsResultDTO(
                mappings=[
                    nbw.AccountMappingDTO(
                        account_id="htsc_stock_01",
                        account_type=AccountType.STOCK,
                        provider="htsc",
                        agent_id="htsc-01",
                        broker_account_mask="****0001",
                        source="CONFIG",
                        state=None,
                        effective=True,
                        pending_restart=False,
                        readiness=AccountReadiness.READY,
                        risk_configured=True,
                        in_scope=True,
                        updated_us=None,
                    ),
                ],
                server_us=NB_TS_US + 6,
            ),
        ),
        "get_discovered_accounts": (
            nbw.GetDiscoveredAccountsParams(status="pending", agent_id="htsc-01"),
            nbw.GetDiscoveredAccountsResultDTO(
                agents=[
                    nbw.DiscoveryAgentDTO(
                        agent_id="htsc-01",
                        provider="htsc",
                        connected=False,
                        register_state="REJECTED_ACCOUNT_MISMATCH",
                        last_register_us=NB_TS_US,
                        missing=0,
                        unexpected=1,
                    ),
                ],
                items=[
                    nbw.DiscoveredAccountDTO(
                        discovery_id=1,
                        agent_id="htsc-01",
                        provider="htsc",
                        broker_account_mask="****0003",
                        trust="UNVERIFIED",
                        declared_account_types=[AccountType.CREDIT],
                        present=True,
                        stale=False,
                        first_seen_us=NB_TS_US,
                        last_reported_us=NB_TS_US,
                        status="PENDING",
                        effective_status="PENDING",
                        mapped_account_id=None,
                        mapped_account_type=None,
                        mapping_source=None,
                        type_report_mismatch=False,
                    ),
                ],
                server_us=NB_TS_US + 7,
            ),
        ),
        "get_session_policy": (
            nbw.GetSessionPolicyParams(with_config=False),
            nbw.GetSessionPolicyResultDTO(
                cancel_on_disconnect=True,
                disconnect_grace_ms=30000,
                duplicate_session="reject",
                takeover_required=True,
                managed=False,
                session_guard="off",
                account_modes={
                    "htsc_stock_01": nbw.AccountPolicyDTO(
                        mode="shared",
                        self_trade=True,
                        daily_actions_limited=False,
                    )
                },
                daily_actions_limited={"htsc_stock_01": False},
                effective_calendar=nbw.EffectiveCalendarDTO(
                    trading_day="20260410",
                    is_trading_day=True,
                    order_windows=["09:15-11:30", "13:00-15:00"],
                    no_cancel_windows=["09:20-09:25", "14:57-15:00"],
                    ts_us=NB_TS_US + 8,
                ),
                config_rev=1,
            ),
        ),
        "get_allocation": (
            nbw.GetAllocationParams(account_id="htsc_stock_01"),
            nbw.GetAllocationResultDTO(
                account_id="htsc_stock_01",
                owner="alpha1",
                owner_version=2,
                owner_seq=10,
                ts_us=NB_TS_US + 9,
                account_day="20260410",
                ready=True,
                cash_e4=1_000_000_000,
                reserved_cash_e4=10_000_000,
                free_cash_e4=990_000_000,
                frozen=[],
                unproven=[],
                positions=[
                    nbw.AllocPositionDTO(
                        symbol="600000.SH",
                        total_qty=1000,
                        sellable_qty=1000,
                        reserved_sell_qty=0,
                        free_sellable_qty=1000,
                        cost_e4=100_000_000,
                    )
                ],
            ),
        ),
        "confirm_takeover": (
            nbw.ConfirmTakeoverParams(
                session_id="s-0123456789abcdef",
                takeover_id="tk-round-1",
                run_id="run-1",
                basis={"effective_rev": 1, "owner_seq": {"htsc_stock_01": 10}},
                adopt_uids=[101],
                unresolved=[],
                unresolved_total=0,
                batch_seq=1,
            ),
            nbw.ConfirmTakeoverResultDTO(
                accepted=True,
                takeover_id="tk-round-1",
                round=1,
                missing_uids=[],
                missing_count=0,
                intents=[],
                collected_unresolved=0,
                unresolved_total=0,
                replayed=False,
            ),
        ),
    }


def generate_northbound() -> None:
    nb_dir = _nb_dir()
    frames_dir = nb_dir / "frames"
    hs_dir = nb_dir / "handshake"
    for sub in (frames_dir, hs_dir):
        if sub.exists():
            shutil.rmtree(sub)
        sub.mkdir(parents=True)
    manifest_frames: list[dict[str, Any]] = []
    manifest_hs: list[dict[str, Any]] = []

    def pair(name: str, direction: str, p_type: Any, env: dict[str, Any], *, m: str | None = None) -> None:
        j_bytes = encode_envelope(codec=CODEC_JSON, **env)
        m_bytes = encode_envelope(codec=CODEC_MSGPACK, **env)
        (frames_dir / f"{name}.json").write_bytes(j_bytes)
        (frames_dir / f"{name}.msgpack").write_bytes(m_bytes)
        err = env.get("e")
        entry: dict[str, Any] = {"name": name, "dir": direction, "t": env["t"]}
        if m is not None:
            entry["m"] = m
        entry["p"] = _nb_struct_name(p_type)
        if err is not None:
            entry["e_code"] = err.code
            entry["e_data"] = _nb_struct_name(nbw.ERROR_DATA_TYPES.get(err.code)) if err.data is not None else None
        manifest_frames.append(entry)

    sm = _nb_samples()
    snap: OrderSnapshot = sm["snap"]
    trade: TradeReport = sm["trade"]
    ack: AckPayload = sm["ack"]
    acc = NB_ACC
    pair(
        "ack",
        "s2c",
        AckPayload,
        {"t": "ack", "ts_us": NB_TS_US, "acc": acc, "seq": 1204, "pseq": 1199, "own": "alpha1", "p": ack},
    )
    pair(
        "order_update",
        "s2c",
        OrderSnapshot,
        {
            "t": "order_update",
            "ts_us": NB_TS_US + 500,
            "acc": acc,
            "seq": 1205,
            "pseq": 1204,
            "own": "alpha1",
            "p": snap,
        },
    )
    pair(
        "trade",
        "s2c",
        TradeReport,
        {"t": "trade", "ts_us": NB_TS_US + 1000, "acc": acc, "seq": 1206, "pseq": 1205, "own": "alpha1", "p": trade},
    )
    unowned = TradeReport(
        trade_uid=2,
        account_id=acc,
        symbol="600519.SH",
        exchange="SH",
        trading_day="20261202",
        price_e4=15000000,
        qty=100,
        amount_e4=1500000000,
        broker_trade_id="T500002",
        broker_order_id="EXT999",
        trade_time="093100",
        source="QUERY",
        recv_us=NB_TS_US + 2000,
    )
    pair(
        "trade_no_owner",
        "s2c",
        TradeReport,
        {"t": "trade", "ts_us": NB_TS_US + 2000, "acc": acc, "seq": 1207, "pseq": 0, "p": unowned},
    )
    pair("quote", "s2c", QuoteSnapshot, {"t": "quote", "ts_us": NB_TS_US, "p": sm["quote"]})
    pair(
        "account_status",
        "s2c",
        nbw.AccountStatusDTO,
        {
            "t": MSG_ACCOUNT_STATUS,
            "ts_us": NB_TS_US,
            "p": nbw.AccountStatusDTO(
                account_id=acc,
                account_type=AccountType.STOCK,
                readiness=AccountReadiness.READY,
                state_ver=5,
                ts_us=NB_TS_US,
            ),
        },
    )
    pair(
        "replay_done",
        "s2c",
        nbw.ReplayDoneP,
        {"t": MSG_REPLAY_DONE, "ts_us": NB_TS_US, "acc": acc, "seq": 1207, "p": nbw.ReplayDoneP(owner_head=1206)},
    )
    pair("resync", "s2c", None, {"t": MSG_RESYNC, "ts_us": NB_TS_US, "acc": acc, "seq": 1300})
    pair(
        "hb_server",
        "s2c",
        nbw.HbServer,
        {
            "t": MSG_HB,
            "ts_us": NB_TS_US,
            "p": nbw.HbServer(owner_heads={acc: 1206, NB_CREDIT: 0}, account_heads={acc: 1207, NB_CREDIT: 0}),
        },
    )
    pair(
        "hb_server_owner_only",
        "s2c",
        nbw.HbServer,
        {"t": MSG_HB, "ts_us": NB_TS_US, "p": nbw.HbServer(owner_heads={acc: 1206})},
    )
    pair(
        "hb_client",
        "c2s",
        nbw.HbClient,
        {"t": MSG_HB, "ts_us": NB_TS_US, "p": nbw.HbClient(last_seq_map={acc: 1206, NB_CREDIT: -1})},
    )
    pair("hb_client_empty", "c2s", nbw.HbClient, {"t": MSG_HB, "ts_us": NB_TS_US, "p": nbw.HbClient()})
    for code, reason in (
        (E_SESSION_REPLACED, "replaced"),
        (E_SESSION_CLOSED, "superseded"),
        (E_SESSION_CLOSED, "server_stop"),
        (E_SESSION_CLOSED, "revoked"),
    ):
        pair(f"bye_{reason}", "s2c", nbw.Bye, {"t": MSG_BYE, "ts_us": NB_TS_US, "p": nbw.Bye(code=code, reason=reason)})
    pair(
        "bye_event_too_large",
        "s2c",
        nbw.Bye,
        {
            "t": MSG_BYE,
            "ts_us": NB_TS_US,
            "p": nbw.Bye(
                code="E_PAYLOAD_TOO_LARGE",
                reason="event_too_large",
                data=nbw.ByeEventTooLargeData(acc=acc, seq=1208),
            ),
        },
    )
    examples = _nb_rpc_examples(sm)
    assert list(examples) == list(NB_METHODS), "golden RPC examples must follow the northbound method table"
    for rid, (method, (params, result)) in enumerate(examples.items(), start=1):
        spec = NB_METHODS[method]
        assert isinstance(params, spec.params) and isinstance(result, spec.result)
        fname = method.replace(".", "_")
        pair(
            f"rpc_req_{fname}",
            "c2s",
            spec.params,
            {"t": MSG_RPC_REQ, "ts_us": NB_TS_US, "id": rid, "m": method, "p": params},
            m=method,
        )
        pair(
            f"rpc_resp_{fname}",
            "s2c",
            spec.result,
            {"t": MSG_RPC_RESP, "ts_us": NB_TS_US, "id": rid, "p": result},
            m=method,
        )
    pair(
        "rpc_resp_cancel_all_truncated",
        "s2c",
        nbw.CancelAllResultDTO,
        {
            "t": MSG_RPC_RESP,
            "ts_us": NB_TS_US,
            "id": 3,
            "p": nbw.CancelAllResultDTO(
                cancelled=[nbw.CancelSummaryDTO(order_uid=1, cancel_uid=2, cancel_state=CancelState.SENT)],
                cancelled_count=5000,
                skipped=0,
                truncated=True,
            ),
        },
        m="cancel_all",
    )
    pair(
        "rpc_req_sys_ping_server",
        "s2c",
        nbw.SysPingParams,
        {"t": MSG_RPC_REQ, "ts_us": NB_TS_US, "id": 1, "m": "sys.ping", "p": nbw.SysPingParams()},
        m="sys.ping",
    )
    pair(
        "rpc_resp_sys_ping_server",
        "c2s",
        nbw.SysPingResultDTO,
        {"t": MSG_RPC_RESP, "ts_us": NB_TS_US, "id": 1, "p": nbw.SysPingResultDTO(server_us=NB_TS_US)},
        m="sys.ping",
    )
    errors: list[tuple[str, str, ErrorBody]] = [
        (
            "invalid_param_period",
            "get_market_data",
            ErrorBody(
                code=E_INVALID_PARAM,
                msg="invalid parameter",
                data=nbw.InvalidParamData(field="period", supported=list(nbw.PERIODS)),
            ),
        ),
        (
            "idempotency_conflict",
            "place_order",
            ErrorBody(
                code=E_IDEMPOTENCY_CONFLICT,
                msg="idempotency conflict",
                data=nbw.IdempotencyConflictData(reason="conflict", existing=snap),
            ),
        ),
        (
            "idempotency_conflict_out_of_scope",
            "place_order",
            ErrorBody(
                code=E_IDEMPOTENCY_CONFLICT,
                msg="idempotency conflict",
                data=nbw.IdempotencyConflictData(reason="conflict_out_of_scope"),
            ),
        ),
        (
            "cancel_idempotency_conflict",
            "cancel_order",
            ErrorBody(
                code=E_IDEMPOTENCY_CONFLICT,
                msg="idempotency conflict",
                data=nbw.IdempotencyConflictData(reason="conflict", existing_order_uid=1, cancel_uid=2),
            ),
        ),
        ("busy_inflight", "get_market_data", ErrorBody(code=E_BUSY, msg="busy", data=nbw.BusyData(reason="inflight"))),
        (
            "forbidden_quote_quota",
            "subscribe_quotes",
            ErrorBody(code=E_FORBIDDEN, msg="forbidden", data=nbw.ForbiddenData(reason="max_quote_symbols")),
        ),
        ("order_not_found", "get_order", ErrorBody(code=E_ORDER_NOT_FOUND, msg="order not found")),
        ("payload_too_large", "query_orders", ErrorBody(code=E_PAYLOAD_TOO_LARGE, msg="payload too large")),
        ("method_not_found", "fetch_ticks", ErrorBody(code=E_METHOD_NOT_FOUND, msg="method not found")),
    ]
    for i, (name, method, body) in enumerate(errors, start=100):
        pair(f"rpc_resp_err_{name}", "s2c", None, {"t": MSG_RPC_RESP, "ts_us": NB_TS_US, "id": i, "e": body}, m=method)

    # Handshake frames: JSON positive samples (real proofs from the nb_auth base case) + rejected variants.
    ch, he, ak = _nb_challenge_p(), _nb_hello_p(), _nb_ack_p()
    base = _nb_auth_compute(NB_SECRET, ch, NB_CB_A, he, ak)
    hello_p = dict(he, proof=base["proof"])
    ack_p = dict(ak, server_proof=base["server_proof"])
    hs_frames: list[tuple[str, str, Any, dict[str, Any]]] = [
        (
            "challenge",
            "s2c",
            nbw.Challenge,
            {"t": MSG_CHALLENGE, "ts_us": NB_TS_US, "p": msgspec.convert(ch, nbw.Challenge)},
        ),
        (
            "hello",
            "c2s",
            nbw.Hello,
            {"t": MSG_HELLO, "ts_us": NB_TS_US + 122, "p": msgspec.convert(hello_p, nbw.Hello)},
        ),
        (
            "hello_ack",
            "s2c",
            nbw.HelloAck,
            {"t": MSG_HELLO_ACK, "ts_us": NB_TS_US + 455, "p": msgspec.convert(ack_p, nbw.HelloAck)},
        ),
        (
            "auth_fail",
            "s2c",
            None,
            {
                "t": MSG_AUTH_FAIL,
                "ts_us": NB_TS_US + 300000,
                "e": ErrorBody(code=E_AUTH_FAILED, msg="authentication failed"),
            },
        ),
        (
            "auth_fail_forbidden",
            "s2c",
            None,
            {
                "t": MSG_AUTH_FAIL,
                "ts_us": NB_TS_US,
                "e": ErrorBody(code=E_FORBIDDEN, msg="forbidden", data=nbw.ForbiddenData(unexpected=["gj_stock_01"])),
            },
        ),
        (
            "auth_fail_channel_mode",
            "s2c",
            None,
            {
                "t": MSG_AUTH_FAIL,
                "ts_us": NB_TS_US,
                "e": ErrorBody(
                    code=E_INVALID_PARAM,
                    msg="invalid parameter",
                    data=nbw.InvalidParamData(supported=list(nbw.SUPPORTED_CHANNEL_MODES)),
                ),
            },
        ),
        (
            "auth_fail_quarantined",
            "s2c",
            None,
            {
                "t": MSG_AUTH_FAIL,
                "ts_us": NB_TS_US,
                "e": ErrorBody(
                    code=E_SESSION_QUARANTINED,
                    msg="session quarantined",
                    data=nbw.SessionQuarantinedData(retry_after_ms=45000),
                ),
            },
        ),
        (
            "auth_fail_duplicate_session",
            "s2c",
            None,
            {"t": MSG_AUTH_FAIL, "ts_us": NB_TS_US, "e": ErrorBody(code=E_DUPLICATE_SESSION, msg="duplicate session")},
        ),
        (
            "auth_fail_unauthenticated",
            "s2c",
            None,
            {"t": MSG_AUTH_FAIL, "ts_us": NB_TS_US, "e": ErrorBody(code=E_UNAUTHENTICATED, msg="unauthenticated")},
        ),
    ]
    for name, direction, p_type, env in hs_frames:
        raw = encode_envelope(codec=CODEC_JSON, **env)
        (hs_dir / f"{name}.json").write_bytes(raw)
        entry: dict[str, Any] = {
            "name": name,
            "file": f"{name}.json",
            "dir": direction,
            "t": env["t"],
            "expect": "accept",
        }
        entry["p"] = _nb_struct_name(p_type)
        if "e" in env:
            entry["e_code"] = env["e"].code
            entry["e_data"] = (
                _nb_struct_name(nbw.ERROR_DATA_TYPES.get(env["e"].code)) if env["e"].data is not None else None
            )
        manifest_hs.append(entry)
    for name, _direction, _p_type, env in hs_frames[:4]:
        (hs_dir / f"neg_{name}.msgpack").write_bytes(encode_envelope(codec=CODEC_MSGPACK, **env))
        manifest_hs.append(
            {"name": f"neg_{name}_msgpack", "file": f"neg_{name}.msgpack", "t": env["t"], "expect": E_BAD_FRAME}
        )
    hello_json = (hs_dir / "hello.json").read_bytes()
    negatives_json = {
        "neg_hello_dup_key": hello_json.replace(b'"p":{', b'"p":{"strategy_id":"beta",', 1),
        "neg_hello_dup_top_level": hello_json.replace(b'"t":"hello",', b'"t":"hello","t":"hello",', 1),
        "neg_hello_dup_nested": hello_json.replace(b'"last_seq_map":{', b'"last_seq_map":{"htsc_stock_01":0,', 1),
        "neg_hello_depth_33": hello_json.replace(b'"sdk":', b'"x":' + b"[" * 31 + b"]" * 31 + b',"sdk":', 1),
    }
    for name, raw in negatives_json.items():
        assert raw != hello_json
        (hs_dir / f"{name}.json").write_bytes(raw)
        manifest_hs.append({"name": name, "file": f"{name}.json", "t": MSG_HELLO, "expect": E_BAD_FRAME})

    _dump_json(
        nb_dir / "manifest.json",
        {
            "description": "Index of northbound golden frames: direction, message type, p/e.data schema $defs name",
            "frames": manifest_frames,
            "handshake": manifest_hs,
        },
    )
    _dump_json(nb_dir / "nb_auth_vectors.json", _nb_auth_vectors())
    _dump_json(nb_dir / "ws_vectors.json", _nb_ws_vectors())
    (nb_dir / "nb_wire.schema.json").write_bytes(nbw.nb_wire_schema_json())
    (nb_dir / "README.md").write_text(NB_README, encoding="utf-8")


def main(argv: list[str] | None = None) -> int:
    global OUT_DIR
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--out", type=Path, default=None, help="output root (default: tests/fixtures/wire_golden)")
    parser.add_argument("--northbound-only", action="store_true", help="only regenerate northbound/")
    args = parser.parse_args(argv)
    if args.out is not None:
        OUT_DIR = args.out.resolve()
    if not args.northbound_only:
        generate_frames()
        snap, trade, ack = generate_events()
        generate_csvs()
        generate_sample_db(snap, trade, ack)
        generate_configs()
    generate_northbound()
    print(f"Generated golden vectors in {OUT_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
