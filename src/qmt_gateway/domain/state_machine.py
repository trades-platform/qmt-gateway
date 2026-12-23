"""Pure order state machine functions (apply_order_obs, apply_trade, §7.3)."""

from __future__ import annotations

from collections.abc import Collection
from dataclasses import dataclass

from qmt_gateway.constants import (
    DEFAULT_SYSID_PLACEHOLDERS,
    E_EOD_EXPIRED,
    E_QMT_REJECTED,
    E_RECON_NOT_FOUND_EOD,
    STATUS_CANCELED,
    STATUS_JUNK,
    STATUS_PART_CANCEL,
    STATUS_PART_SUCC,
    STATUS_PARTSUCC_CANCEL,
    STATUS_REPORTED,
    STATUS_REPORTED_CANCEL,
    STATUS_SUCCEEDED,
    STATUS_UNREPORTED,
    STATUS_WAIT_REPORTING,
)
from qmt_gateway.domain.enums import (
    CancelState,
    OrderBiz,
    OrderState,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import ObsKey, Order, order_rem_qty
from qmt_gateway.errors import TagConflict

_EOD_EXPIRED_CODES = frozenset({E_EOD_EXPIRED, E_RECON_NOT_FOUND_EOD})
_CLEARABLE_RECON_FLAGS = frozenset({"PROBE", "GRACE", "NOT_FOUND", "SUSPECT"})

STATUS_MAP: dict[int, OrderState] = {
    STATUS_UNREPORTED: OrderState.SUBMITTED,
    STATUS_WAIT_REPORTING: OrderState.SUBMITTED,
    STATUS_REPORTED: OrderState.ACCEPTED,
    STATUS_REPORTED_CANCEL: OrderState.CANCEL_PENDING,
    STATUS_PARTSUCC_CANCEL: OrderState.CANCEL_PENDING,
    STATUS_PART_CANCEL: OrderState.CANCELLED,
    STATUS_CANCELED: OrderState.CANCELLED,
    STATUS_PART_SUCC: OrderState.PARTIALLY_FILLED,
    STATUS_SUCCEEDED: OrderState.FILLED,
    STATUS_JUNK: OrderState.REJECTED,
}


@dataclass(frozen=True, slots=True)
class BrokerOrderObs:
    order_sys_id: str | None = None
    exchange: str | None = None
    symbol: str | None = None
    status: int | None = None
    price_e4: int | None = None
    volume: int | None = None
    traded_volume: int | None = None
    traded_price_e4: int | None = None
    traded_amount_e4: int | None = None
    side: Side | None = None
    broker_op_type: int | None = None
    remark: str | None = None
    cancel_info: str | None = None


@dataclass(frozen=True, slots=True)
class BrokerTradeObs:
    trade_id: str
    order_sys_id: str | None = None
    exchange: str | None = None
    symbol: str | None = None
    price_e4: int = 0
    volume: int = 0
    amount_e4: int = 0
    commission_e4: int | None = None
    side: Side | None = None
    broker_op_type: int | None = None
    remark: str | None = None
    trade_time: str | None = None


def clean_sysid(
    raw: str | None,
    placeholders: Collection[str] = DEFAULT_SYSID_PLACEHOLDERS,
) -> str | None:
    if raw is None:
        return None
    s = raw.strip()
    if not s or s in placeholders:
        return None
    return s


def check_claim_consistency(o: Order, b: BrokerOrderObs) -> None:
    """Validate broker observation matches claimed order by business category (§6.7)."""
    if o.biz is OrderBiz.DIRECT_REPAY:
        if b.side is not None and b.side is not Side.NONE:
            raise TagConflict(o.order_uid, f"DIRECT_REPAY side mismatch: {b.side}", b)
        return

    if o.biz is OrderBiz.RETURN_STOCK:
        if b.symbol is not None and b.symbol.upper() != o.symbol:
            raise TagConflict(o.order_uid, f"symbol mismatch: {b.symbol} != {o.symbol}", b)
        if b.volume is not None and b.volume != o.qty:
            raise TagConflict(o.order_uid, f"volume mismatch: {b.volume} != {o.qty}", b)
        return

    # Standard trade orders
    if b.symbol is not None and b.symbol.upper() != o.symbol:
        raise TagConflict(o.order_uid, f"symbol mismatch: {b.symbol} != {o.symbol}", b)
    if b.side is not None and b.side is not o.side:
        raise TagConflict(o.order_uid, f"side mismatch: {b.side} != {o.side}", b)
    if b.volume is not None and b.volume != o.qty:
        raise TagConflict(o.order_uid, f"volume mismatch: {b.volume} != {o.qty}", b)


def check_trade_claim_consistency(
    o: Order,
    t: BrokerTradeObs,
    *,
    sysid_placeholders: Collection[str] = DEFAULT_SYSID_PLACEHOLDERS,
) -> None:
    """Validate broker trade observation matches tag-claimed order (§6.7, Opus P2-9)."""
    sysid = clean_sysid(t.order_sys_id, sysid_placeholders)
    if o.broker_order_id is not None and sysid is not None and o.broker_order_id != sysid:
        raise TagConflict(o.order_uid, f"trade broker_order_id mismatch: {o.broker_order_id} != {sysid}", t)
    if o.biz is OrderBiz.DIRECT_REPAY:
        if t.side is not None and t.side is not Side.NONE:
            raise TagConflict(o.order_uid, f"DIRECT_REPAY trade side mismatch: {t.side}", t)
        return
    if t.symbol and t.symbol.upper() != o.symbol:
        raise TagConflict(o.order_uid, f"trade symbol mismatch: {t.symbol} != {o.symbol}", t)
    if o.biz is not OrderBiz.RETURN_STOCK and t.side is not None and t.side is not o.side:
        raise TagConflict(o.order_uid, f"trade side mismatch: {t.side} != {o.side}", t)


def _clear_recon_flag(n: Order) -> None:
    if n.recon_flag in _CLEARABLE_RECON_FLAGS:
        if n.recon_flag == "GRACE":
            n.grace_misses = 0
            n.grace_deadline_us = None
            n.grace_enter_gen = None
            n.grace_enter_aseq = None
        n.recon_flag = None


def apply_order_obs_ex(
    o: Order,
    b: BrokerOrderObs,
    obs: ObsKey,
    *,
    now_us: int = 0,
    sysid_placeholders: Collection[str] = DEFAULT_SYSID_PLACEHOLDERS,
) -> tuple[Order | None, list[str]]:
    """Apply broker order observation; returns (updated_order_or_none, alerts)."""
    tgt = STATUS_MAP.get(b.status) if b.status is not None else None

    # PM ruling (Opus P1-3): EOD EXPIRED/GATEWAY orders must NOT resurrect on non-terminal
    # broker snapshots (48..55) unless traded_volume > o.filled_qty (new fill fact) or a true
    # terminal status (53/54/56/57) is reported.
    if (
        o.state is OrderState.EXPIRED
        and o.state_source is StateSource.GATEWAY
        and o.reject_code in _EOD_EXPIRED_CODES
        and tgt is not None
        and not tgt.is_terminal
        and (b.traded_volume is None or b.traded_volume <= o.filled_qty)
    ):
        return None, []

    n = o.evolve()
    sysid = clean_sysid(b.order_sys_id, sysid_placeholders)
    if sysid is not None:
        if n.broker_order_id is None:
            n.broker_order_id = sysid
            if now_us > 0:
                n.broker_ack_us = now_us
            _clear_recon_flag(n)
        elif n.broker_order_id != sysid:
            raise TagConflict(o.order_uid, f"broker_order_id conflict: {n.broker_order_id} != {sysid}", b)

    if o.credit_terms_json is not None and b.broker_op_type is not None and b.broker_op_type != o.op_type:
        n.alerts.append("CREDIT_OP_TYPE_MISMATCH")

    if b.traded_volume is not None and b.traded_volume >= 0:
        amt = b.traded_amount_e4 if (b.traded_amount_e4 is not None and b.traded_amount_e4 > 0) else 0
        if amt == 0 and b.traded_price_e4 is not None and b.traded_price_e4 > 0 and b.traded_volume > 0:
            amt = b.traded_price_e4 * b.traded_volume
        if b.traded_volume > n.status_filled_qty:
            n.status_filled_qty = b.traded_volume
            n.status_filled_amount_e4 = amt
        elif b.traded_volume == n.status_filled_qty and n.status_filled_amount_e4 == 0 and amt > 0:
            n.status_filled_amount_e4 = amt

    n.recompute_fills()
    newer = obs > o.last_obs

    if tgt is None:
        n.alerts.append("UNKNOWN_BROKER_STATUS")
    elif o.is_terminal and o.state_source is StateSource.BROKER:
        if tgt.is_terminal and tgt is not o.state:
            n.alerts.append("STATE_CONFLICT")
        elif tgt is o.state:
            # Post-terminal evidence is monotonically non-increasing (§4.2): explicit traded_volume (incl. 0)
            # releases unproven_qty; missing traded_volume never re-freezes an already-released order.
            if o.state in (OrderState.CANCELLED, OrderState.REJECTED) and b.traded_volume is not None:
                n.unproven_qty = 0
                n.unproven_reason = None
            elif o.state is OrderState.FILLED:
                new_rem = order_rem_qty(n)
                if new_rem < n.unproven_qty:
                    n.unproven_qty = new_rem
                if n.unproven_qty == 0:
                    n.unproven_reason = None
    elif tgt.is_terminal:
        was_terminal = o.is_terminal
        n.set_state(tgt, StateSource.BROKER, now_us=now_us or None)
        if tgt is OrderState.REJECTED:
            n.reject_code = E_QMT_REJECTED
            n.reject_msg = b.cancel_info or ""
        # Compute unproven_qty on transition into broker terminal state (§4.2)
        rem_now = order_rem_qty(n)
        if tgt is OrderState.FILLED:
            if rem_now > 0:
                n.unproven_qty = rem_now
                n.unproven_reason = "FILL_QTY_MISSING"
            else:
                n.unproven_qty = 0
                n.unproven_reason = None
        elif tgt in (OrderState.CANCELLED, OrderState.REJECTED):
            if b.traded_volume is not None:
                n.unproven_qty = 0
                n.unproven_reason = None
            elif rem_now > 0:
                n.unproven_qty = rem_now
                n.unproven_reason = "FILL_QTY_MISSING"
            else:
                n.unproven_qty = 0
                n.unproven_reason = None
        if was_terminal:
            n.mark_resurrected()
            if tgt is OrderState.REJECTED:
                n.reject_code = E_QMT_REJECTED
                n.reject_msg = b.cancel_info or ""
        else:
            _clear_recon_flag(n)
    elif tgt is OrderState.CANCEL_PENDING:
        if o.is_terminal:
            n.set_state(OrderState.CANCEL_PENDING, StateSource.BROKER, now_us=now_us or None)
            n.unproven_qty = 0
            n.unproven_reason = None
            n.mark_resurrected()
        elif o.cancel_state is CancelState.FAILED and not newer:
            _clear_recon_flag(n)
        elif newer or o.state is OrderState.UNKNOWN:
            n.set_state(OrderState.CANCEL_PENDING, StateSource.BROKER, now_us=now_us or None)
            _clear_recon_flag(n)
        else:
            _clear_recon_flag(n)
    else:
        # SUBMITTED / ACCEPTED / PARTIALLY_FILLED
        t2 = OrderState.PARTIALLY_FILLED if n.filled_qty > 0 and tgt.rank < 4 else tgt
        if o.is_terminal:
            n.set_state(t2, StateSource.BROKER, now_us=now_us or None)
            n.unproven_qty = 0
            n.unproven_reason = None
            n.mark_resurrected()
        elif o.state is OrderState.CANCEL_PENDING:
            if newer:
                n.set_state(t2, StateSource.BROKER, now_us=now_us or None)
                n.cancel_state = CancelState.FAILED
                n.alerts.append("CANCEL_REJECTED")
            _clear_recon_flag(n)
        elif o.state is OrderState.UNKNOWN or t2.rank > o.state.rank:
            n.set_state(t2, StateSource.BROKER, now_us=now_us or None)
            _clear_recon_flag(n)
        else:
            # Confirmed by broker (e.g. status 48/49 with sysid="0" while in GRACE/PROBE/SUSPECT)
            _clear_recon_flag(n)

    if not n.is_terminal and n.qty > 0 and n.filled_qty >= n.qty:
        n.set_state(OrderState.FILLED, StateSource.BROKER, now_us=now_us or None)
        n.unproven_qty = 0
        n.unproven_reason = None
        _clear_recon_flag(n)

    if newer:
        n.last_obs = obs
        if b.status is not None and tgt is not None and not (o.is_terminal and o.state_source is StateSource.BROKER):
            n.broker_status = b.status

    if n.state is OrderState.CANCELLED and n.cancel_state in (
        CancelState.SENT,
        CancelState.ACCEPTED,
        CancelState.DEFERRED,
        CancelState.FAILED,
    ):
        n.cancel_state = CancelState.DONE
    if n.state is OrderState.FILLED and n.cancel_state in (
        CancelState.SENT,
        CancelState.ACCEPTED,
        CancelState.DEFERRED,
    ):
        n.cancel_state = CancelState.FAILED

    alerts = list(n.alerts)
    if n.visible_diff(o):
        n.version = o.version + 1
        if now_us > 0:
            n.updated_us = now_us
        return n, alerts
    return None, alerts


def apply_order_obs(
    o: Order,
    b: BrokerOrderObs,
    obs: ObsKey,
    *,
    now_us: int = 0,
    sysid_placeholders: Collection[str] = DEFAULT_SYSID_PLACEHOLDERS,
) -> Order | None:
    """Pure state transition for a broker order observation (§7.3.4)."""
    updated, _alerts = apply_order_obs_ex(o, b, obs, now_us=now_us, sysid_placeholders=sysid_placeholders)
    return updated


def apply_trade(
    o: Order,
    t: BrokerTradeObs,
    *,
    now_us: int = 0,
    sysid_placeholders: Collection[str] = DEFAULT_SYSID_PLACEHOLDERS,
) -> Order:
    """Pure state transition for a deduplicated broker trade (§7.3.5)."""
    n = o.evolve()
    sysid = clean_sysid(t.order_sys_id, sysid_placeholders)
    if n.broker_order_id is None and sysid is not None:
        n.broker_order_id = sysid
        if now_us > 0:
            n.broker_ack_us = now_us
    _clear_recon_flag(n)
    if o.credit_terms_json is not None and t.broker_op_type is not None and t.broker_op_type != o.op_type:
        n.alerts.append("CREDIT_OP_TYPE_MISMATCH")

    amt = t.amount_e4
    if amt <= 0 and t.price_e4 > 0 and t.volume > 0:
        amt = t.price_e4 * t.volume

    n.trade_qty_sum += t.volume
    n.trade_amount_sum_e4 += amt
    if t.price_e4 == 0 and amt == 0 and t.volume > 0:
        n.unpriced_qty += t.volume
    n.recompute_fills()
    if n.qty > 0 and n.trade_qty_sum > n.qty:
        n.alerts.append("OVERFILL")

    resurrect = o.is_terminal and o.state_source is StateSource.GATEWAY
    if o.is_terminal and o.state_source is StateSource.BROKER:
        new_rem = order_rem_qty(n)
        if new_rem < n.unproven_qty:
            n.unproven_qty = new_rem
        if n.unproven_qty == 0:
            n.unproven_reason = None
    elif n.qty > 0 and n.filled_qty >= n.qty:
        n.set_state(OrderState.FILLED, StateSource.BROKER, now_us=now_us or None)
        n.unproven_qty = 0
        n.unproven_reason = None
        _clear_recon_flag(n)
    elif o.state is OrderState.CANCEL_PENDING:
        pass
    elif resurrect or o.state is OrderState.UNKNOWN or o.state.rank < OrderState.PARTIALLY_FILLED.rank:
        n.set_state(OrderState.PARTIALLY_FILLED, StateSource.BROKER, now_us=now_us or None)
        _clear_recon_flag(n)

    if resurrect:
        n.unproven_qty = 0
        n.unproven_reason = None
        n.mark_resurrected()

    if n.state is OrderState.FILLED and n.cancel_state in (
        CancelState.SENT,
        CancelState.ACCEPTED,
        CancelState.DEFERRED,
    ):
        n.cancel_state = CancelState.FAILED

    n.version = o.version + 1
    if now_us > 0:
        n.updated_us = now_us
    return n


def apply_trade_reprice(
    o: Order,
    *,
    qty: int,
    price_e4: int,
    amount_e4: int,
    now_us: int = 0,
) -> Order:
    """Pure state transition for a conditional ``unpriced -> priced`` trade update (invoked at most once per trade)."""
    n = o.evolve()
    eff_amt = amount_e4 if amount_e4 > 0 else (price_e4 * qty if price_e4 > 0 and qty > 0 else 0)
    n.trade_amount_sum_e4 += eff_amt
    if qty > 0 and n.unpriced_qty > 0:
        n.unpriced_qty = max(0, n.unpriced_qty - qty)
    n.recompute_fills()
    n.version = o.version + 1
    if now_us > 0:
        n.updated_us = now_us
    return n

