#!/usr/bin/env python3
"""Generate language-neutral golden test vectors under tests/fixtures/wire_golden/ (§12.8)."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
from typing import Any

import msgspec

from qmt_gateway.constants import (
    MSG_EV_ACK,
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
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.broker_tag import make_tag
from qmt_gateway.domain.enums import (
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
    CreditAsset,
    OrderSnapshot,
    QuoteSnapshot,
    StockAsset,
    TradeReport,
)
from qmt_gateway.domain.money import float_to_e4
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
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.migrate import migrate
from qmt_gateway.storage.repos import GatewayRepo

TS_US = 1764633600123456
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


def generate_events() -> tuple[OrderSnapshot, TradeReport, AckPayload]:
    events_dir = OUT_DIR / "events"
    events_dir.mkdir(parents=True, exist_ok=True)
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


def main() -> int:
    generate_frames()
    snap, trade, ack = generate_events()
    generate_csvs()
    generate_sample_db(snap, trade, ack)
    generate_configs()
    print(f"Generated golden vectors in {OUT_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
