"""Gateway <-> Agent wire DTOs (§12.4, §12.6).

All structs are map-encoded and ignore unknown fields for forward compatibility.
Protocol layer stays independent of domain layer (import-linter `protocol | domain`).
"""

from __future__ import annotations

from typing import Any

import msgspec


class RegisterAccountDTO(msgspec.Struct, kw_only=True):
    broker_account_id: str
    account_type: str


class RegisterDTO(msgspec.Struct, kw_only=True):
    agent_id: str
    provider: str
    instance_id: str
    auth_token: str
    accounts: list[RegisterAccountDTO]
    codecs: list[str]
    agent_version: str
    py_version: str
    dispatch_mode: str
    caps: list[str]
    missing_api: list[str]
    aseq_head: int
    retx_low_aseq: int
    retx_overflow: bool
    active_quote_subs: list[str]
    whole_quote_active: bool
    boot_us: int
    host: str


class RegisterAckDTO(msgspec.Struct, kw_only=True):
    session_id: str
    link_epoch: int
    instance_gen: int
    codec: str
    last_aseq: int
    hb_interval_ms: int
    hb_timeout_ms: int
    max_frame_bytes: int
    server_us: int
    node_id: str


class HbAgentDTO(msgspec.Struct, kw_only=True):
    aseq_head: int
    retx_len: int
    retx_overflow: bool
    disp_q: int
    disp_busy_ms: int
    gil_lag_p99_ms: float
    last_cb_us: int
    mode: str
    degraded: bool


class HbGatewayDTO(msgspec.Struct, kw_only=True):
    ack_aseq: int


class EvAckDTO(msgspec.Struct, kw_only=True):
    aseq: int


class AlertDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    code: str
    level: str
    msg: str
    data: dict[str, Any] | None = None


class DispatchStatusEntryDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    state: str
    sid: int
    t_recv_us: int
    t_done_us: int | None = None
    err_code: str | None = None
    err_msg: str | None = None


class DispatchStatusDTO(msgspec.Struct, kw_only=True):
    instance_id: str
    evicted: int
    boot_us: int
    entries: dict[str, DispatchStatusEntryDTO]


class BrokerOrderDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    broker_account_id: str
    account_type: str | None = None
    order_sys_id: str | None = None
    exchange: str | None = None
    instrument: str | None = None
    symbol: str | None = None
    name: str | None = None
    status: int | None = None
    price: float | None = None
    volume: int | None = None
    traded_volume: int | None = None
    left_volume: int | None = None
    traded_price: float | None = None
    traded_amount: float | None = None
    price_type: int | None = None
    op_type: int | None = None
    broker_op_type: int | None = None
    op_name: str | None = None
    side: str | None = None
    remark: str | None = None
    cancel_info: str | None = None
    insert_date: str | None = None
    insert_time: str | None = None
    raw: dict[str, Any] | None = None


class BrokerTradeDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    broker_account_id: str
    trade_id: str
    price: float
    volume: int
    account_type: str | None = None
    order_sys_id: str | None = None
    exchange: str | None = None
    instrument: str | None = None
    symbol: str | None = None
    name: str | None = None
    amount: float | None = None
    commission: float | None = None
    trade_date: str | None = None
    trade_time: str | None = None
    remark: str | None = None
    op_type: int | None = None
    broker_op_type: int | None = None
    op_name: str | None = None
    side: str | None = None
    raw: dict[str, Any] | None = None


class BrokerOrderErrorDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    err_msg: str
    raw: dict[str, Any]
    broker_account_id: str | None = None
    account_type: str | None = None
    symbol: str | None = None
    remark: str | None = None
    op_type: int | None = None
    broker_op_type: int | None = None
    volume: int | float | None = None
    price: float | None = None


class BrokerPositionDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    broker_account_id: str
    exchange: str
    instrument: str
    symbol: str
    volume: int
    can_use_volume: int
    name: str | None = None
    account_type: str | None = None
    frozen_volume: int | None = None
    yesterday_volume: int | None = None
    on_road_volume: int | None = None
    open_price: float | None = None
    position_cost: float | None = None
    market_value: float | None = None
    last_price: float | None = None
    position_profit: float | None = None


class BrokerAccountDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    broker_account_id: str
    account_type: str
    total_asset: float | None = None
    available: float | None = None
    frozen: float | None = None
    market_value: float | None = None
    withdrawable: float | None = None
    position_profit: float | None = None
    commission: float | None = None
    # CREDIT extensions (§12.5)
    net_asset: float | None = None
    total_debt: float | None = None
    fin_debt: float | None = None
    slo_debt: float | None = None
    slo_market_value: float | None = None
    maintenance_ratio: float | None = None
    available_margin: float | None = None
    fin_quota_max: float | None = None
    fin_quota_enable: float | None = None
    fin_quota_used: float | None = None
    slo_quota_max: float | None = None
    slo_quota_enable: float | None = None
    slo_quota_used: float | None = None
    slo_sell_balance: float | None = None
    used_slo_sell_balance: float | None = None
    surplus_slo_sell_balance: float | None = None
    assure_enbuy_balance: float | None = None
    fin_fee: float | None = None
    slo_fee: float | None = None
    fin_interest: float | None = None
    slo_interest: float | None = None


class BrokerDebtDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    compact_id: str | None = None
    compact_type: int | None = None
    compact_status: int | None = None
    exchange: str | None = None
    instrument: str | None = None
    symbol: str | None = None
    name: str | None = None
    open_date: str | None = None
    due_date: str | None = None
    business_vol: int | None = None
    real_compact_vol: int | None = None
    business_balance: float | None = None
    real_compact_balance: float | None = None
    real_compact_interest: float | None = None
    year_rate: float | None = None
    repaid_balance: float | None = None
    repaid_interest: float | None = None
    business_interest: float | None = None
    renewal_status: int | None = None
    defer_times: int | None = None


class QuoteBatchDTO(msgspec.Struct, kw_only=True):
    f: int
    rows: list[list[Any]]


class FullTickRespDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    f: int
    rows: list[list[Any]]
    missing: list[str] = msgspec.field(default_factory=list)
    aseq_at: int = 0


class EtfIopvItemDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    iopv: float | None = None
    tick: list[Any] | None = None
    nav: float | None = None
    nav_trading_day: str | None = None


class EtfIopvRespDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    items: dict[str, EtfIopvItemDTO]
    missing: list[str] = msgspec.field(default_factory=list)
    errors: dict[str, str] | None = None
    nav_errors: dict[str, str] | None = None
    aseq_at: int = 0


class EtfInfoRespDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    info: dict[str, Any]
    aseq_at: int = 0


class SectorListRespDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    sectors: list[str]
    aseq_at: int = 0


class SectorStocksRespDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    sector: str
    symbols: list[str]
    names: dict[str, str] | None = None
    aseq_at: int = 0


class TableRespDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    symbol: str
    columns: list[str]
    rows: list[list[Any]]
    aseq_at: int = 0


class TradingDatesRespDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    market: str
    dates: list[str]
    aseq_at: int = 0


class BondCbDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    conv_price: float | None = None
    underlying_symbol: str | None = None
    raw: dict[str, Any] | None = None


class BondInfoRespDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    bond: dict[str, Any]
    errors: dict[str, str] = msgspec.field(default_factory=dict)
    cb: BondCbDTO | None = None
    cb_state: str = "UNAVAILABLE"
    aseq_at: int = 0


class DownloadJobDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
    job_id: str
    state: str
    total: int = 0
    done: int = 0
    failed: list[list[Any]] = msgspec.field(default_factory=list)
    current_symbol: str | None = None
    queued_us: int = 0
    started_us: int | None = None
    finished_us: int | None = None
    deduped: bool = False
    aseq_at: int = 0
