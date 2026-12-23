"""Domain models and event payload DTOs (§6.8, §7.2, §12.3, §12.6)."""

from __future__ import annotations

from dataclasses import dataclass, field, replace
from typing import Any

import msgspec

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
from qmt_gateway.domain.money import avg_price_e4


@dataclass(frozen=True, order=True, slots=True)
class ObsKey:
    """Lexicographic observation precedence key: (instance_gen, aseq, query_seq)."""

    instance_gen: int
    aseq: int
    query_seq: int


class OrderSnapshot(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Language-neutral order snapshot serialized into account_events.payload_json (§12.3)."""

    order_uid: int
    version: int
    strategy_id: str
    client_order_id: str
    account_id: str
    account_type: AccountType
    symbol: str
    exchange: str
    biz: OrderBiz
    risk_class: RiskClass
    side: Side
    price_type: PriceType
    price_e4: int
    protect_price_e4: int | None = None
    qty: int
    amount_e4: int | None = None
    state: OrderState
    state_source: StateSource
    cancel_state: CancelState
    filled_qty: int
    filled_amount_e4: int
    avg_price_e4: int | None = None
    broker_tag: str
    broker_order_id: str | None = None
    broker_status: int | None = None
    reject_code: str | None = None
    reject_msg: str | None = None
    recon_flag: str | None = None
    created_us: int
    updated_us: int
    tags: dict[str, str] | None = None


class TradeReport(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Language-neutral trade report (§12.3)."""

    trade_uid: int
    order_uid: int | None = None
    strategy_id: str | None = None
    client_order_id: str | None = None
    account_id: str
    symbol: str
    exchange: str
    trading_day: str
    side: Side | None = None
    biz: OrderBiz | None = None
    price_e4: int
    qty: int
    amount_e4: int
    commission_e4: int | None = None
    broker_trade_id: str
    broker_order_id: str
    trade_time: str | None = None
    source: str
    recv_us: int


class AckPayload(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Language-neutral ack event payload (§12.3)."""

    kind: str  # "PLACE" | "CANCEL"
    accepted: bool
    order: OrderSnapshot
    cancel_uid: int | None = None
    reason_code: str | None = None
    reason_msg: str | None = None

    @classmethod
    def place(cls, accepted: bool, order: Order) -> AckPayload:
        return cls(
            kind="PLACE",
            accepted=accepted,
            order=order.snapshot(),
            reason_code=order.reject_code if not accepted else None,
            reason_msg=order.reject_msg if not accepted else None,
        )

    @classmethod
    def cancel(
        cls,
        accepted: bool,
        order: Order,
        cancel_uid: int | None = None,
        reason_code: str | None = None,
        reason_msg: str | None = None,
    ) -> AckPayload:
        return cls(
            kind="CANCEL",
            accepted=accepted,
            order=order.snapshot(),
            cancel_uid=cancel_uid,
            reason_code=reason_code,
            reason_msg=reason_msg,
        )


class Position(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: str
    symbol: str
    name: str | None = None
    total_qty: int
    available_qty: int
    frozen_qty: int | None = None
    yesterday_qty: int | None = None
    today_qty: int | None = None
    on_road_qty: int | None = None
    cost_price_e4: int | None = None
    last_price_e4: int | None = None
    market_value_e4: int | None = None
    unrealized_pnl_e4: int | None = None
    obs_us: int


class StockAsset(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: str
    account_type: str
    total_asset_e4: int | None = None
    available_cash_e4: int | None = None
    frozen_cash_e4: int | None = None
    market_value_e4: int | None = None
    withdrawable_e4: int | None = None
    position_pnl_e4: int | None = None
    obs_us: int


class CreditAsset(msgspec.Struct, kw_only=True, omit_defaults=True):
    account_id: str
    account_type: str
    total_asset_e4: int | None = None
    available_cash_e4: int | None = None
    frozen_cash_e4: int | None = None
    market_value_e4: int | None = None
    net_asset_e4: int | None = None
    total_debt_e4: int | None = None
    fin_debt_e4: int | None = None
    slo_debt_e4: int | None = None
    slo_market_value_e4: int | None = None
    maintenance_ratio_bp: int | None = None
    available_margin_e4: int | None = None
    fin_quota_max_e4: int | None = None
    fin_quota_available_e4: int | None = None
    fin_quota_used_e4: int | None = None
    slo_quota_max_e4: int | None = None
    slo_quota_available_e4: int | None = None
    slo_quota_used_e4: int | None = None
    slo_sell_balance_e4: int | None = None
    used_slo_sell_balance_e4: int | None = None
    surplus_slo_sell_balance_e4: int | None = None
    collateral_buy_available_e4: int | None = None
    # m_dFinFee/m_dSloFee (CCreditDetail 查柜台口径) only; "ACCOUNT" rows lack them -> None
    fin_fee_e4: int | None = None
    slo_fee_e4: int | None = None
    fin_interest_e4: int | None = None
    slo_interest_e4: int | None = None
    withdrawable_e4: int | None = None
    obs_us: int


class CreditDebt(msgspec.Struct, kw_only=True, omit_defaults=True):
    compact_id: str | None = None
    kind: str  # "FIN" | "SLO"
    symbol: str | None = None
    name: str | None = None
    open_date: str | None = None
    due_date: str | None = None
    orig_qty: int | None = None
    remaining_qty: int | None = None
    orig_amount_e4: int | None = None
    remaining_amount_e4: int | None = None
    interest_e4: int | None = None
    repaid_amount_e4: int | None = None
    total_interest_e4: int | None = None
    repaid_interest_e4: int | None = None
    rate_bp: int | None = None
    renewal_status: int | None = None  # raw QMT m_eCompactRenewalStatus (48..54); independent of compact status
    defer_times: int | None = None


class QuoteSnapshot(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Level-1 quote snapshot DTO (map-encoded, §12.6)."""

    symbol: str
    level: str
    exch_ts_ms: int
    recv_us: int
    last_e4: int | None = None
    open_e4: int | None = None
    high_e4: int | None = None
    low_e4: int | None = None
    pre_close_e4: int | None = None
    volume: int | None = None
    amount_e4: int | None = None
    bid_px_e4: list[int]
    bid_vol: list[int]
    ask_px_e4: list[int]
    ask_vol: list[int]
    status: int | None = None
    stale: bool
    level2_ext: dict[str, Any] | None = msgspec.field(name="l2", default=None)


class InstrumentDetail(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Instrument detail DTO (§12.6)."""

    symbol: str
    exchange: str
    name: str | None = None
    instrument_class: str | None = None
    price_tick_e4: int | None = None
    up_limit_e4: int | None = None
    down_limit_e4: int | None = None
    pre_close_e4: int | None = None
    float_volume: int | None = None
    total_volume: int | None = None
    open_date: str | None = None
    expire_date: str | None = None
    suspended: bool | None = None
    raw: dict[str, Any]


class EtfValuation(msgspec.Struct, kw_only=True, omit_defaults=True):
    """ETF real-time IOPV and dual-basis premium valuation (§5.3.3)."""

    symbol: str
    exch_ts_ms: int
    recv_us: int
    last_e4: int | None = None
    iopv_e4: int | None = None
    nav_e4: int | None = None
    iopv_premium_ratio_bp: int | None = None
    nav_premium_ratio_bp: int | None = None
    nav_trading_day: str | None = None


class EtfInfo(msgspec.Struct, kw_only=True, omit_defaults=True):
    """ETF PCF / creation-redemption info (§5.3.3)."""

    symbol: str
    exchange: str
    stocks_count: int
    pr_code: str | None = None
    pre_trading_day: str | None = None
    nav_e4: int | None = None
    nav_per_cu_e4: int | None = None
    cash_balance_e4: int | None = None
    est_cash_e4: int | None = None
    max_cash_ratio_bp: int | None = None
    report_unit_qty: int | None = None
    creation_limit_qty: int | None = None
    redemption_limit_qty: int | None = None
    enable_creation: bool | None = None
    enable_redemption: bool | None = None
    constituents_raw: dict[str, Any] | None = None


class DividendFactor(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Corporate action / ex-dividend factor record (D-27, §5.3.3)."""

    ex_date: str
    ex_ts_ms: int
    interest_e4: int
    allot_price_e4: int
    stock_bonus_bp: int
    stock_gift_bp: int
    allot_num_bp: int
    dr_e8: int | None = None
    gugai_e8: int | None = None


class BondDetail(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Bond static profile and real-time convertible bond valuation (D-26, §5.3.3)."""

    symbol: str
    exchange: str
    obs_us: int
    cb_state: str
    face_value_e4: int | None = None
    issue_price_e4: int | None = None
    conv_price_e4: int | None = None
    bond_last_e4: int | None = None
    underlying_last_e4: int | None = None
    conv_value_e4: int | None = None
    conv_premium_ratio_bp: int | None = None
    due_date: str | None = None
    ipo_date: str | None = None
    rating: str | None = None
    bond_type: str | None = None
    industry: str | None = None
    exch_city: str | None = None
    underlying_symbol: str | None = None
    payments_per_year: int | None = None
    circulation: int | None = None
    is_municipal: bool | None = None
    field_errors: dict[str, str] | None = None


class DownloadJob(msgspec.Struct, kw_only=True, omit_defaults=True):
    """Asynchronous history data download job status (§5.3.3)."""

    job_id: str
    agent_id: str
    state: str
    total: int
    done: int
    failed: list[list[str]]
    queued_us: int
    started_us: int | None = None
    finished_us: int | None = None


@dataclass(slots=True)
class Order:
    """In-memory mutable aggregate representing a row in the `orders` table."""

    order_uid: int
    strategy_id: str
    client_order_id: str
    account_id: str
    account_type: AccountType
    trading_day: str
    exchange: str
    symbol: str
    biz: OrderBiz
    risk_class: RiskClass
    side: Side
    price_type: PriceType
    price_e4: int
    protect_price_e4: int | None
    qty: int
    amount_e4: int | None
    op_type: int
    order_type: int
    pr_type: int
    ref_price_e4: int | None
    notional_e4: int
    broker_tag: str
    broker_order_id: str | None
    state: OrderState
    state_source: StateSource
    broker_status: int | None
    filled_qty: int
    filled_amount_e4: int
    avg_price_e4: int | None
    status_filled_qty: int
    status_filled_amount_e4: int
    trade_qty_sum: int
    trade_amount_sum_e4: int
    cancel_state: CancelState
    reject_code: str | None
    reject_msg: str | None
    recon_flag: str | None
    grace_enter_gen: int | None
    grace_enter_aseq: int | None
    grace_deadline_us: int | None
    grace_misses: int
    req_fingerprint: str
    agent_id: str
    agent_instance_id: str | None
    link_epoch: int | None
    agent_req_id: int | None
    last_obs_gen: int
    last_obs_aseq: int
    last_obs_qseq: int
    ack_seq: int | None
    tags: dict[str, str] | None
    created_us: int
    sent_us: int | None
    dispatched_us: int | None
    broker_ack_us: int | None
    updated_us: int
    terminal_us: int | None
    version: int
    unpriced_qty: int = 0
    unproven_qty: int = 0
    unproven_reason: str | None = None
    manual_qty: int = 0
    manual_amount_e4: int = 0
    fee_ver: int | None = None
    breaker_mark: int = 0
    credit_terms_json: str | None = None
    credit_phase: str | None = None
    settle_fact_id: int | None = None
    proved_debit_e4: int = 0
    proved_not_exec_e4: int = 0
    proved_financed_e4: int = 0
    proved_financed_qty: int = 0
    alerts: list[str] = field(default_factory=list)

    @property
    def uid(self) -> int:
        return self.order_uid

    @property
    def is_terminal(self) -> bool:
        return self.state.is_terminal

    @property
    def last_obs(self) -> ObsKey:
        return ObsKey(self.last_obs_gen, self.last_obs_aseq, self.last_obs_qseq)

    @last_obs.setter
    def last_obs(self, key: ObsKey) -> None:
        self.last_obs_gen = key.instance_gen
        self.last_obs_aseq = key.aseq
        self.last_obs_qseq = key.query_seq

    def evolve(self) -> Order:
        clone = replace(
            self,
            tags=dict(self.tags) if self.tags is not None else None,
            alerts=[],
        )
        return clone

    def recompute_fills(self) -> None:
        self.filled_qty = max(self.trade_qty_sum, self.status_filled_qty)
        gap = order_price_gap(self)
        if gap == 0 and self.trade_qty_sum >= self.status_filled_qty:
            self.filled_amount_e4 = self.trade_amount_sum_e4
        elif self.status_filled_amount_e4 > self.trade_amount_sum_e4:
            # Keep broker status amount while a price gap exists (unpriced_qty > 0 or status > trades)
            # so visible filled_amount_e4 never regresses to 0 before repricing.
            self.filled_amount_e4 = self.status_filled_amount_e4
        else:
            self.filled_amount_e4 = self.trade_amount_sum_e4
        self.avg_price_e4 = avg_price_e4(self.filled_amount_e4, self.filled_qty)

    def set_state(self, new_state: OrderState, source: StateSource, now_us: int | None = None) -> None:
        self.state = new_state
        self.state_source = source
        if new_state.is_terminal:
            if self.terminal_us is None and now_us is not None:
                self.terminal_us = now_us
        else:
            self.terminal_us = None

    def mark_resurrected(self) -> None:
        self.recon_flag = "RESURRECTED"
        self.reject_code = None
        self.reject_msg = None
        if "ORDER_RESURRECTED" not in self.alerts:
            self.alerts.append("ORDER_RESURRECTED")

    def visible_diff(self, other: Order) -> bool:
        return (
            self.state != other.state
            or self.state_source != other.state_source
            or self.broker_order_id != other.broker_order_id
            or self.filled_qty != other.filled_qty
            or self.filled_amount_e4 != other.filled_amount_e4
            or self.avg_price_e4 != other.avg_price_e4
            or self.cancel_state != other.cancel_state
            or self.reject_code != other.reject_code
            or self.reject_msg != other.reject_msg
            or self.recon_flag != other.recon_flag
            or self.unpriced_qty != other.unpriced_qty
            or self.unproven_qty != other.unproven_qty
            or self.unproven_reason != other.unproven_reason
            or self.manual_qty != other.manual_qty
            or self.manual_amount_e4 != other.manual_amount_e4
        )

    def snapshot(self) -> OrderSnapshot:
        return OrderSnapshot(
            order_uid=self.order_uid,
            version=self.version,
            strategy_id=self.strategy_id,
            client_order_id=self.client_order_id,
            account_id=self.account_id,
            account_type=self.account_type,
            symbol=self.symbol,
            exchange=self.exchange,
            biz=self.biz,
            risk_class=self.risk_class,
            side=self.side,
            price_type=self.price_type,
            price_e4=self.price_e4,
            protect_price_e4=self.protect_price_e4,
            qty=self.qty,
            amount_e4=self.amount_e4,
            state=self.state,
            state_source=self.state_source,
            cancel_state=self.cancel_state,
            filled_qty=self.filled_qty,
            filled_amount_e4=self.filled_amount_e4,
            avg_price_e4=self.avg_price_e4,
            broker_tag=self.broker_tag,
            broker_order_id=self.broker_order_id,
            broker_status=self.broker_status,
            reject_code=self.reject_code,
            reject_msg=self.reject_msg,
            recon_flag=self.recon_flag,
            created_us=self.created_us,
            updated_us=self.updated_us,
            tags=dict(self.tags) if self.tags is not None else None,
        )


# ---- Deterministic integer order & fee pure functions (shared-account-allocation §4.1) ----


def ceil_div_ppm(amount_e4: int, ppm: int) -> int:
    """Deterministic integer ceiling division: ``ceil(amount_e4 * ppm / 1_000_000)``."""
    if amount_e4 <= 0 or ppm <= 0:
        return 0
    return (amount_e4 * ppm + 999_999) // 1_000_000


def fee_est_e4(
    side: Side,
    amount_e4: int,
    *,
    commission_ppm: int = 250,
    min_commission_e4: int = 50_000,
    stamp_duty_ppm: int = 500,
    transfer_fee_ppm: int = 10,
) -> int:
    """Deterministic fee formula (§4.1): zero fill => 0 fee; min commission applied once per order."""
    if amount_e4 <= 0:
        return 0
    comm = max(min_commission_e4, ceil_div_ppm(amount_e4, commission_ppm))
    xfer = ceil_div_ppm(amount_e4, transfer_fee_ppm)
    stamp = ceil_div_ppm(amount_e4, stamp_duty_ppm) if side is Side.SELL else 0
    return comm + xfer + stamp


def order_filled_qty(o: Order) -> int:
    return max(o.trade_qty_sum, o.status_filled_qty)


def order_price_gap(o: Order) -> int:
    """Filled quantity whose principal amount is currently unknown."""
    return o.unpriced_qty + max(0, o.status_filled_qty - o.trade_qty_sum)


def order_broker_amount_e4(o: Order) -> int:
    """Conservative broker-reported principal: BUY holds ref_price for missing gap; SELL never over-credits."""
    gap = order_price_gap(o)
    if gap == 0:
        return o.trade_amount_sum_e4
    if o.status_filled_qty >= o.trade_qty_sum and o.status_filled_amount_e4 > o.trade_amount_sum_e4:
        return o.status_filled_amount_e4
    if o.side is Side.BUY:
        return o.trade_amount_sum_e4 + gap * (o.ref_price_e4 or 0)
    return o.trade_amount_sum_e4


def order_eff_qty(o: Order) -> int:
    return max(order_filled_qty(o), o.manual_qty)


def order_eff_amount_e4(o: Order) -> int:
    filled = order_filled_qty(o)
    gap = order_price_gap(o)
    bamt = order_broker_amount_e4(o)
    if filled >= o.manual_qty and gap == 0:
        return bamt
    return max(o.manual_amount_e4, bamt)


def order_rem_qty(o: Order) -> int:
    return max(0, o.qty - order_eff_qty(o))


def order_open_qty(o: Order) -> int:
    rem = order_rem_qty(o)
    if not o.is_terminal:
        return rem
    return min(o.unproven_qty, rem)


def order_day_buy_e4(o: Order) -> int:
    """Total daily buy notional for Rule 7 (both account & per-strategy limits, §4.1)."""
    return (o.ref_price_e4 or 0) * order_open_qty(o) + order_eff_amount_e4(o)

