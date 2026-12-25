"""Unit & Hypothesis tests for _e4 money, req_fingerprint v1, and zero-drift risk accumulators (T-FIX-01..04)."""

from __future__ import annotations

from decimal import Decimal

from hypothesis import given, settings
from hypothesis import strategies as st
import pytest

from qmt_gateway.core.risk import ZERO_CONTRIB, order_risk_contrib
from qmt_gateway.domain.accounts import AccountRef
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
from qmt_gateway.domain.fingerprint import fingerprint_v1, fingerprint_v1_from_str
from qmt_gateway.domain.mapping import OrderValidationPolicy, PlaceOrderCmd, normalize_and_validate_order
from qmt_gateway.domain.models import Order
from qmt_gateway.domain.money import avg_price_e4, e4_to_float, float_ratio_to_bp, float_to_e4, float_to_e8, to_e4
from qmt_gateway.errors import GatewayError
from datetime import date
from qmt_gateway.domain.broker_tag import B36, TAG_LEN, make_tag, parse_tag


def test_fix_01_to_e4_and_float_to_e4() -> None:
    assert to_e4("10.23") == 102300
    assert to_e4(Decimal("0.0001")) == 1
    assert to_e4("500000") == 5_000_000_000
    assert float_to_e4(0.30000000000000004) == 3000
    assert float_to_e4(3.14159) == 31416
    assert float_to_e4(float("nan")) is None
    assert float_to_e4(float("inf")) is None
    assert e4_to_float(102300) == 10.23
    # Host DBL_MAX "unset" sentinel from older Agents never becomes a 309-digit integer (#6)
    assert float_to_e4(1.7976931348623157e308) is None
    assert float_ratio_to_bp(1.7976931348623157e308) is None
    assert float_ratio_to_bp(-1.7976931348623157e308) is None
    assert float_ratio_to_bp(2.35) == 23500
    # Huge ints / non-finite scale never raise, and DBL_MAX-scale results are range-checked before int()
    assert float_ratio_to_bp(10**400) is None
    assert float_ratio_to_bp(-(10**400)) is None
    assert float_ratio_to_bp(2) == 20000
    assert float_ratio_to_bp(235, scale=0.01) == 23500
    assert float_ratio_to_bp(1.0, scale=float("inf")) is None
    assert float_ratio_to_bp(1.0, scale=float("nan")) is None
    assert float_to_e8(1.7976931348623157e308) is None
    assert float_to_e8(-1.7976931348623157e308) is None
    assert float_to_e8(10**400) is None
    assert float_to_e4(9.2e14) == 9_200_000_000_000_000_000
    assert float_to_e4(9.3e14) is None  # just past INT64_MAX in _e4

    # >4 decimals or float rejected by to_e4
    with pytest.raises(GatewayError):
        to_e4("10.12345")
    with pytest.raises(GatewayError):
        to_e4(10.23)  # type: ignore[arg-type]


def test_fix_02_avg_price_half_up() -> None:
    assert avg_price_e4(0, 0) is None
    assert avg_price_e4(1000, 10) == 100
    assert avg_price_e4(5, 2) == 3  # 2.5 -> 3 (half up)
    assert avg_price_e4(10005, 10) == 1001  # 1000.5 -> 1001
    assert avg_price_e4(10004, 10) == 1000


def test_fix_03_fingerprint_golden_and_credit_alias() -> None:
    assert (
        fingerprint_v1_from_str("v1|htsc_credit_01|600000.SH|MARGIN_BUY|LIMIT|1000|102300|0|0")
        == "209d4644e1dce621c0d52b28aea1b119"
    )
    assert (
        fingerprint_v1_from_str("v1|htsc_credit_01||DIRECT_REPAY|LIMIT|0|0|0|123456700")
        == "d2fea7b0cdee549a3dc27fc9900e9c36"
    )

    credit = AccountRef("htsc_credit_01", "htsc", "htsc-01", "8880002", AccountType.CREDIT)
    pol = OrderValidationPolicy(credit_alias_plain_buy_sell=True)
    n1 = normalize_and_validate_order(
        credit, PlaceOrderCmd("s1", "c1", credit.account_id, OrderBiz.BUY, "600000.SH", qty=100, price_e4=102300), pol
    )
    n2 = normalize_and_validate_order(
        credit,
        PlaceOrderCmd("s1", "c1", credit.account_id, OrderBiz.COLLATERAL_BUY, "600000.SH", qty=100, price_e4=102300),
        pol,
    )
    assert fingerprint_v1(n1) == fingerprint_v1(n2)


def _make_dummy_order(uid: int, biz: OrderBiz, rc: RiskClass, qty: int, ref_px: int, day: str) -> Order:
    return Order(
        order_uid=uid,
        strategy_id="s1",
        client_order_id=f"c{uid}",
        account_id="acc1",
        account_type=AccountType.CREDIT,
        trading_day=day,
        exchange="SH",
        symbol="600000.SH",
        biz=biz,
        risk_class=rc,
        side=Side.BUY if rc is RiskClass.OPEN_LONG else Side.SELL,
        price_type=PriceType.LIMIT,
        price_e4=ref_px,
        protect_price_e4=None,
        qty=qty,
        amount_e4=None,
        op_type=23,
        order_type=1101,
        pr_type=11,
        ref_price_e4=ref_px,
        notional_e4=ref_px * qty,
        broker_tag=f"Q11Y7{uid:05d}G",
        broker_order_id=None,
        state=OrderState.SUBMITTING,
        state_source=StateSource.GATEWAY,
        broker_status=None,
        filled_qty=0,
        filled_amount_e4=0,
        avg_price_e4=None,
        status_filled_qty=0,
        status_filled_amount_e4=0,
        trade_qty_sum=0,
        trade_amount_sum_e4=0,
        cancel_state=CancelState.NONE,
        reject_code=None,
        reject_msg=None,
        recon_flag=None,
        grace_enter_gen=None,
        grace_enter_aseq=None,
        grace_deadline_us=None,
        grace_misses=0,
        req_fingerprint="fp",
        agent_id="a1",
        agent_instance_id="i1",
        link_epoch=1,
        agent_req_id=1,
        last_obs_gen=0,
        last_obs_aseq=0,
        last_obs_qseq=0,
        ack_seq=1,
        tags=None,
        created_us=1,
        sent_us=1,
        dispatched_us=None,
        broker_ack_us=None,
        updated_us=1,
        terminal_us=None,
        version=0,
    )


@settings(max_examples=80, deadline=None)
@given(
    events=st.lists(
        st.tuples(
            st.integers(min_value=0, max_value=4),  # order index
            st.sampled_from(list(OrderState)),
            st.integers(min_value=0, max_value=1000),  # fill delta
            st.integers(min_value=50_000, max_value=200_000),  # fill px
        ),
        min_size=1,
        max_size=40,
    )
)
def test_fix_04_hypothesis_risk_accumulator_zero_drift(
    events: list[tuple[int, OrderState, int, int]],
) -> None:
    today = "20261202"
    specs = [
        (OrderBiz.BUY, RiskClass.OPEN_LONG),
        (OrderBiz.SHORT_SELL, RiskClass.OPEN_SHORT),
        (OrderBiz.BUY_TO_RETURN, RiskClass.REDUCE),
        (OrderBiz.MARGIN_BUY, RiskClass.OPEN_LONG),
        (OrderBiz.SELL_TO_REPAY, RiskClass.REDUCE),
    ]
    orders: dict[int, Order] = {}
    incremental = ZERO_CONTRIB

    for idx, (oid, next_state, fill_qty, fill_px) in enumerate(events):
        old = orders.get(oid)
        if old is None:
            biz, rc = specs[oid]
            new = _make_dummy_order(oid + 1, biz, rc, 1000, 100_000, today)
        else:
            new = old.evolve()
            new.filled_qty = min(new.qty, fill_qty)
            new.filled_amount_e4 = new.filled_qty * fill_px
            new.set_state(next_state, StateSource.BROKER if next_state.is_terminal else StateSource.GATEWAY)
        incremental = incremental + (order_risk_contrib(new, today) - order_risk_contrib(old, today))
        orders[oid] = new

        # Verify exact equality with from-scratch recomputation at every step
        recomputed = ZERO_CONTRIB
        for o in orders.values():
            recomputed = recomputed + order_risk_contrib(o, today)
        assert incremental == recomputed, f"drift at step {idx}"


# --- Merged from tests/unit/test_broker_tag.py ---

def test_tag_01_format_and_exhaustive_error_detection() -> None:
    tag = make_tag("Q", "1", date(2026, 12, 2), 1)
    assert tag == "Q11Y700001G"
    assert len(tag) == TAG_LEN

    parsed = parse_tag(tag, "Q", node_id="1")
    assert parsed is not None
    assert parsed.counter == 1
    assert parsed.trading_date == date(2026, 12, 2)

    # Exhaustive single-character substitutions across all 11 positions -> 0 misses
    for pos in range(TAG_LEN):
        for ch in B36:
            if ch == tag[pos]:
                continue
            corrupted = tag[:pos] + ch + tag[pos + 1 :]
            assert parse_tag(corrupted, "Q") is None, f"missed single-char substitution at {pos}: {corrupted}"

    # Exhaustive adjacent transpositions across all 10 adjacent pairs -> 0 misses
    samples = [
        make_tag("Q", "1", date(2026, 12, 2), 1),
        make_tag("Q", "A", date(2026, 12, 2), 123456),
        make_tag("Q", "Z", date(2030, 5, 19), 9876543),
    ]
    for sample in samples:
        for pos in range(TAG_LEN - 1):
            if sample[pos] == sample[pos + 1]:
                continue
            swapped = sample[:pos] + sample[pos + 1] + sample[pos] + sample[pos + 2 :]
            assert parse_tag(swapped, "Q") is None, f"missed adjacent transposition at {pos}: {swapped}"


def test_tag_05_parse_normalization_and_rejections() -> None:
    tag = make_tag("Q", "1", date(2026, 12, 2), 42)
    # Whitespace & lowercase normalized
    p = parse_tag(f"  {tag.lower()} \n", "Q", node_id="1")
    assert p is not None and p.raw == tag and p.counter == 42

    # Wrong prefix, wrong node, wrong length, invalid alphabet, counter=0
    assert parse_tag(tag, "X") is None
    assert parse_tag(tag, "Q", node_id="2") is None
    assert parse_tag(tag[:-1], "Q") is None
    assert parse_tag(tag + "0", "Q") is None
    assert parse_tag("Q11Y700001!", "Q") is None
    assert parse_tag(None, "Q") is None
    assert parse_tag("", "Q") is None
