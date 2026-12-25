"""Unit tests for domain mapping, PriceType matrix, lot/tick rules, DIRECT_REPAY, and limit sanity (T-MAP-01..05)."""

from __future__ import annotations

import pytest

from qmt_gateway.constants import (
    E_INVALID_PARAM,
    OP_BUY,
    OP_BUY_TO_RETURN,
    OP_COLLATERAL_BUY,
    OP_COLLATERAL_SELL,
    OP_DIRECT_REPAY,
    OP_MARGIN_BUY,
    OP_RETURN_STOCK,
    OP_SELL,
    OP_SELL_TO_REPAY,
    OP_SHORT_SELL,
    ORDER_TYPE_AMOUNT,
    ORDER_TYPE_VOLUME,
)
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import AccountType, FeeClass, InstrumentClass, OrderBiz, PriceType, RiskClass, Side
from qmt_gateway.domain.mapping import (
    OrderValidationPolicy,
    PlaceOrderCmd,
    normalize_and_validate_order,
    resolve_biz,
    resolve_direct_repay_params,
)
from qmt_gateway.domain.symbols import classify_symbol, fee_class, match_fee_class, sanitize_limit_prices
from qmt_gateway.errors import GatewayError

STOCK_ACC = AccountRef("htsc_stock_01", "htsc", "htsc-01", "8880001", AccountType.STOCK)
CREDIT_ACC = AccountRef("htsc_credit_01", "htsc", "htsc-01", "8880002", AccountType.CREDIT)


def test_map_01_biz_x_account_type_full_table() -> None:
    expected = [
        (AccountType.STOCK, OrderBiz.BUY, OrderBiz.BUY, OP_BUY, Side.BUY, RiskClass.OPEN_LONG),
        (AccountType.STOCK, OrderBiz.SELL, OrderBiz.SELL, OP_SELL, Side.SELL, RiskClass.REDUCE),
        (AccountType.CREDIT, OrderBiz.BUY, OrderBiz.COLLATERAL_BUY, OP_COLLATERAL_BUY, Side.BUY, RiskClass.OPEN_LONG),
        (AccountType.CREDIT, OrderBiz.SELL, OrderBiz.COLLATERAL_SELL, OP_COLLATERAL_SELL, Side.SELL, RiskClass.REDUCE),
        (
            AccountType.CREDIT,
            OrderBiz.COLLATERAL_BUY,
            OrderBiz.COLLATERAL_BUY,
            OP_COLLATERAL_BUY,
            Side.BUY,
            RiskClass.OPEN_LONG,
        ),
        (
            AccountType.CREDIT,
            OrderBiz.COLLATERAL_SELL,
            OrderBiz.COLLATERAL_SELL,
            OP_COLLATERAL_SELL,
            Side.SELL,
            RiskClass.REDUCE,
        ),
        (AccountType.CREDIT, OrderBiz.MARGIN_BUY, OrderBiz.MARGIN_BUY, OP_MARGIN_BUY, Side.BUY, RiskClass.OPEN_LONG),
        (AccountType.CREDIT, OrderBiz.SHORT_SELL, OrderBiz.SHORT_SELL, OP_SHORT_SELL, Side.SELL, RiskClass.OPEN_SHORT),
        (
            AccountType.CREDIT,
            OrderBiz.BUY_TO_RETURN,
            OrderBiz.BUY_TO_RETURN,
            OP_BUY_TO_RETURN,
            Side.BUY,
            RiskClass.REDUCE,
        ),
        (
            AccountType.CREDIT,
            OrderBiz.RETURN_STOCK,
            OrderBiz.RETURN_STOCK,
            OP_RETURN_STOCK,
            Side.NONE,
            RiskClass.NON_TRADE,
        ),
        (
            AccountType.CREDIT,
            OrderBiz.SELL_TO_REPAY,
            OrderBiz.SELL_TO_REPAY,
            OP_SELL_TO_REPAY,
            Side.SELL,
            RiskClass.REDUCE,
        ),
        (
            AccountType.CREDIT,
            OrderBiz.DIRECT_REPAY,
            OrderBiz.DIRECT_REPAY,
            OP_DIRECT_REPAY,
            Side.NONE,
            RiskClass.NON_TRADE,
        ),
    ]
    for atype, biz, exp_biz, exp_op, exp_side, exp_rc in expected:
        rbiz, spec = resolve_biz(atype, biz)
        assert (rbiz, spec.op_type, spec.side, spec.risk_class) == (exp_biz, exp_op, exp_side, exp_rc)

    # STOCK rejects all credit businesses
    for credit_biz in (
        OrderBiz.COLLATERAL_BUY,
        OrderBiz.COLLATERAL_SELL,
        OrderBiz.MARGIN_BUY,
        OrderBiz.SHORT_SELL,
        OrderBiz.BUY_TO_RETURN,
        OrderBiz.RETURN_STOCK,
        OrderBiz.SELL_TO_REPAY,
        OrderBiz.DIRECT_REPAY,
    ):
        with pytest.raises(GatewayError) as exc:
            resolve_biz(AccountType.STOCK, credit_biz)
        assert exc.value.code == E_INVALID_PARAM


def test_map_02_price_type_matrix() -> None:
    policy = OrderValidationPolicy()

    # Convertible bond: LIMIT allowed, all market types rejected
    assert classify_symbol("113050.SH") is InstrumentClass.CB
    assert classify_symbol("123001.SZ") is InstrumentClass.CB
    ok_cb = normalize_and_validate_order(
        STOCK_ACC,
        PlaceOrderCmd("s1", "c1", STOCK_ACC.account_id, OrderBiz.BUY, "113050.SH", qty=10, price_e4=1000100),
        policy,
    )
    assert ok_cb.pr_type == 11
    with pytest.raises(GatewayError) as exc:
        normalize_and_validate_order(
            STOCK_ACC,
            PlaceOrderCmd(
                "s1",
                "c2",
                STOCK_ACC.account_id,
                OrderBiz.BUY,
                "113050.SH",
                qty=10,
                price_type=PriceType.SH_BEST5_IOC,
                protect_price_e4=1000100,
            ),
            policy,
        )
    assert exc.value.code == E_INVALID_PARAM

    # STAR market requires protect_price_e4
    assert classify_symbol("688001.SH") is InstrumentClass.STAR
    with pytest.raises(GatewayError):
        normalize_and_validate_order(
            STOCK_ACC,
            PlaceOrderCmd(
                "s1", "c3", STOCK_ACC.account_id, OrderBiz.BUY, "688001.SH", qty=200, price_type=PriceType.SH_BEST5_IOC
            ),
            policy,
        )
    ok_star = normalize_and_validate_order(
        STOCK_ACC,
        PlaceOrderCmd(
            "s1",
            "c4",
            STOCK_ACC.account_id,
            OrderBiz.BUY,
            "688001.SH",
            qty=200,
            price_type=PriceType.SH_BEST5_IOC,
            protect_price_e4=500000,
        ),
        policy,
    )
    assert ok_star.pr_type == 42 and ok_star.protect_price_e4 == 500000

    # Cross-exchange market types rejected
    with pytest.raises(GatewayError):
        normalize_and_validate_order(
            STOCK_ACC,
            PlaceOrderCmd(
                "s1", "c5", STOCK_ACC.account_id, OrderBiz.BUY, "000001.SZ", qty=100, price_type=PriceType.SH_BEST5_IOC
            ),
            policy,
        )
    with pytest.raises(GatewayError):
        normalize_and_validate_order(
            STOCK_ACC,
            PlaceOrderCmd(
                "s1", "c6", STOCK_ACC.account_id, OrderBiz.BUY, "600000.SH", qty=100, price_type=PriceType.SZ_FOK
            ),
            policy,
        )

    # SZ_FOK valid on SZ
    ok_sz = normalize_and_validate_order(
        STOCK_ACC,
        PlaceOrderCmd(
            "s1", "c7", STOCK_ACC.account_id, OrderBiz.BUY, "000001.SZ", qty=100, price_type=PriceType.SZ_FOK
        ),
        policy,
    )
    assert ok_sz.pr_type == 48 and ok_sz.price_e4 == 0

    # .BJ rejected in Phase 1
    with pytest.raises(GatewayError):
        normalize_and_validate_order(
            STOCK_ACC,
            PlaceOrderCmd("s1", "c8", STOCK_ACC.account_id, OrderBiz.BUY, "430047.BJ", qty=100, price_e4=100000),
            policy,
        )


def test_map_03_lot_and_tick_alignment() -> None:
    policy = OrderValidationPolicy()
    # MAIN buy must be multiple of 100
    with pytest.raises(GatewayError):
        normalize_and_validate_order(
            STOCK_ACC,
            PlaceOrderCmd("s1", "c1", STOCK_ACC.account_id, OrderBiz.BUY, "600000.SH", qty=150, price_e4=100000),
            policy,
        )
    # MAIN sell allows odd lots
    ok_sell = normalize_and_validate_order(
        STOCK_ACC,
        PlaceOrderCmd("s1", "c2", STOCK_ACC.account_id, OrderBiz.SELL, "600000.SH", qty=37, price_e4=100000),
        policy,
    )
    assert ok_sell.qty == 37

    # STAR buy >=200 step 1
    ok_star = normalize_and_validate_order(
        STOCK_ACC,
        PlaceOrderCmd("s1", "c3", STOCK_ACC.account_id, OrderBiz.BUY, "688001.SH", qty=201, price_e4=500000),
        policy,
    )
    assert ok_star.qty == 201
    with pytest.raises(GatewayError):
        normalize_and_validate_order(
            STOCK_ACC,
            PlaceOrderCmd("s1", "c4", STOCK_ACC.account_id, OrderBiz.BUY, "688001.SH", qty=199, price_e4=500000),
            policy,
        )

    # Tick alignment: stock 100 (0.01), ETF 10 (0.001)
    with pytest.raises(GatewayError):
        normalize_and_validate_order(
            STOCK_ACC,
            PlaceOrderCmd("s1", "c5", STOCK_ACC.account_id, OrderBiz.BUY, "600000.SH", qty=100, price_e4=100050),
            policy,
        )
    ok_etf = normalize_and_validate_order(
        STOCK_ACC,
        PlaceOrderCmd("s1", "c6", STOCK_ACC.account_id, OrderBiz.BUY, "510300.SH", qty=100, price_e4=41230),
        policy,
    )
    assert ok_etf.price_e4 == 41230


def test_map_04_direct_repay_encodings_no_truncation() -> None:
    assert resolve_direct_repay_params("amount_float_1102", 123456700) == (ORDER_TYPE_AMOUNT, 12345.67)
    assert resolve_direct_repay_params("amount_float_1101", 123456700) == (ORDER_TYPE_VOLUME, 12345.67)
    assert resolve_direct_repay_params("amount_int_1101", 123450000) == (ORDER_TYPE_VOLUME, 12345)

    # Sub-cent rejected
    with pytest.raises(GatewayError) as exc:
        resolve_direct_repay_params("amount_float_1102", 123456750)
    assert exc.value.code == E_INVALID_PARAM

    # Non-whole yuan strictly rejected under amount_int_1101 (never silently truncated!)
    with pytest.raises(GatewayError) as exc2:
        resolve_direct_repay_params("amount_int_1101", 123456700)
    assert exc2.value.code == E_INVALID_PARAM

    # RETURN_STOCK exempts price>0 & tick
    ok_ret = normalize_and_validate_order(
        CREDIT_ACC,
        PlaceOrderCmd("s1", "c-ret", CREDIT_ACC.account_id, OrderBiz.RETURN_STOCK, "600000.SH", qty=100, price_e4=0),
        OrderValidationPolicy(),
    )
    assert ok_ret.op_type == OP_RETURN_STOCK and ok_ret.price_e4 == 0


def test_map_05_new_stock_limit_price_sanity() -> None:
    assert sanitize_limit_prices(0, 100000) == (None, None)
    assert sanitize_limit_prices(90000, 10**12) == (None, None)
    assert sanitize_limit_prices(110000, 90000) == (None, None)
    assert sanitize_limit_prices(90000, 110000) == (90000, 110000)


def test_fee_class_exchange_prefixes_fallback_and_classify_symbol_invariance() -> None:
    cases = [
        ("600519.SH", FeeClass.STOCK),
        ("688001.SH", FeeClass.STOCK),
        ("000001.SZ", FeeClass.STOCK),
        ("300750.SZ", FeeClass.STOCK),
        ("302001.SZ", FeeClass.STOCK),
        ("501018.SH", FeeClass.FUND),
        ("508001.SH", FeeClass.FUND),
        ("510300.SH", FeeClass.FUND),
        ("511880.SH", FeeClass.FUND),
        ("520990.SH", FeeClass.FUND),
        ("588000.SH", FeeClass.FUND),
        ("159915.SZ", FeeClass.FUND),
        ("161005.SZ", FeeClass.FUND),
        ("180101.SZ", FeeClass.FUND),
        ("113050.SH", FeeClass.BOND),
        ("132018.SH", FeeClass.BOND),
        ("120003.SZ", FeeClass.BOND),
        ("123001.SZ", FeeClass.BOND),
    ]
    for sym, expected in cases:
        assert match_fee_class(sym) is expected, sym
        assert fee_class(sym) is expected, sym

    # Exchange-scoped prefixes must NOT cross-match; unknown falls back to STOCK
    for unknown_sym in ("120001.SH", "132001.SZ", "900901.SH", "204001.SH"):
        assert match_fee_class(unknown_sym) is None, unknown_sym
        assert fee_class(unknown_sym) is FeeClass.STOCK, unknown_sym

    # classify_symbol (lot/tick rules) remains untouched
    assert classify_symbol("520990.SH") is InstrumentClass.MAIN
