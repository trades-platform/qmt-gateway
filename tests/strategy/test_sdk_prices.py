"""Unit and property tests for strategy SDK yuan price conversion and tick alignment."""

from __future__ import annotations

import decimal
import inspect
import math
import sys
from decimal import Decimal
from typing import Any, Literal

import msgspec
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import qgw_strategy
from qgw_strategy import _money, api
from qgw_strategy._money import e4_to_yuan, observed_yuan, round_price, yuan_to_e4
from qgw_strategy.config import (
    MAX_PAPER_INITIAL_CASH_E4,
    ConfigValidationError,
    expand_and_validate_params,
    runtime_config_from_dict,
)
from qgw_strategy.testing import FakeBroker, PaperBroker
from qmt_gateway.domain.money import INT64_MAX, float_to_e4

MAX_COMMITTED_E4 = 10**14  # 100 亿元


class _OffsetParams(api.Params, frozen=True):
    account: str
    symbol: api.Symbol
    price_offset: float = 0.0


class _FloatLikeNumpy64(float):
    """Float subclass with a non-decimal repr, matching numpy 2.x float64."""

    def __repr__(self) -> str:
        return f"np.float64({super().__repr__()})"


def _exact_scaled_ratio(value: float | int) -> tuple[int, int]:
    if isinstance(value, int):
        return value * 10_000, 1
    num, den = Decimal(repr(float(value))).as_integer_ratio()
    return num * 10_000, den


def _round_half_away(a: int, d: int) -> int:
    return (2 * a + d) // (2 * d) if a >= 0 else -((2 * (-a) + d) // (2 * d))


def test_yuan_to_e4_and_round_price_spec_examples() -> None:
    for val, expected in (
        (1.3, 13_000),
        (1.268, 12_680),
        (10, 100_000),
        (1.1 * 3, 33_000),
        (_FloatLikeNumpy64(1.3), 13_000),
        (e4_to_yuan(3), 3),
        (e4_to_yuan(6), 6),
        (e4_to_yuan(12), 12),
        (e4_to_yuan(MAX_COMMITTED_E4), MAX_COMMITTED_E4),
    ):
        assert yuan_to_e4(val) == expected, f"val={val!r}"

    for zero in (0, 0.0, -0.0):
        assert yuan_to_e4(zero, allow_zero=True) == 0, f"zero={zero!r}"
    for rejected in (-1, -0.0001, 1e-8):
        with pytest.raises(ValueError):
            yuan_to_e4(rejected, allow_zero=True)

    for args, expected_px in (
        ((1.26829, 0.001, "down"), 1.268),
        ((1.26829, 0.001, "up"), 1.269),
        ((0.043, 0.001, "down"), 0.043),
        ((3.3000000000000003, 0.001, "up"), 3.3),
        ((1.3 * 1.025, 0.001, "up"), 1.333),
        ((1.3 / 1.025, 0.001, "down"), 1.268),
    ):
        assert round_price(*args) == expected_px, f"args={args!r}"


def test_invalid_inputs_raise_value_error_only() -> None:
    bad_prices: list[Any] = [
        True,
        False,
        "1.3",
        None,
        Decimal("1.3"),
        float("nan"),
        float("inf"),
        float("-inf"),
        0,
        0.0,
        -0.0,
        -1,
        -0.01,
        1.23456,
        1e-8,
        5e-324,
        1e308,
        10**400,
        INT64_MAX // 10_000 + 1,
    ]
    for bad in bad_prices:
        with pytest.raises(ValueError):
            yuan_to_e4(bad)

    bad_round_calls: list[tuple[Any, Any, Any]] = [
        (1.3, 0.01, "nearest"),
        (1.3, 0.01, ""),
        (1.3, 0.01, None),
        (True, 0.01, "up"),
        (1.3, True, "up"),
        ("1.3", 0.01, "up"),
        (0.0, 0.01, "up"),
        (-1.0, 0.01, "up"),
        (float("nan"), 0.01, "up"),
        (float("inf"), 0.01, "up"),
        (1e308, 0.01, "up"),
        (10**400, 0.01, "up"),
        (0.004, 0.01, "down"),
        (1.3, 0.0, "up"),
        (1.3, 0.00001, "up"),
        (922337203685477.5, 1.0, "up"),
    ]
    for p, t, d in bad_round_calls:
        with pytest.raises(ValueError):
            round_price(p, t, d)


def test_round_price_tiny_price_boundaries() -> None:
    for tiny in (1e-8, 0.00001, 0.0000499999):
        with pytest.raises(ValueError):
            round_price(tiny, 0.01, "up")
    assert round_price(0.00005, 0.01, "up") == 0.01
    with pytest.raises(ValueError):
        round_price(0.00005, 0.01, "down")


def test_decimal_context_isolation() -> None:
    def _probe() -> tuple[Any, ...]:
        results: list[Any] = [
            yuan_to_e4(12.3456),
            yuan_to_e4(1.1 * 3),
            round_price(1.3 * 1.025, 0.001, "up"),
            round_price(0.00005, 0.01, "up"),
            observed_yuan(1.23445),
            observed_yuan(1e25),
        ]
        for bad in (1e-8, 1e308, 1.23456):
            try:
                yuan_to_e4(bad)
                results.append("ok")
            except ValueError:
                results.append("ValueError")
        return tuple(results)

    baseline = _probe()

    with decimal.localcontext() as ctx:
        ctx.prec = 4
        assert _probe() == baseline

    with decimal.localcontext() as ctx:
        ctx.prec = 1
        for sig in list(ctx.traps):
            ctx.traps[sig] = True
        assert _probe() == baseline


def test_observed_yuan_total_function_and_rounding() -> None:
    for raw in (None, True, False, float("nan"), float("inf"), float("-inf"), "bad", object(), 10**400):
        out = observed_yuan(raw)
        assert out == 0.0 and not math.isnan(out), f"raw={raw!r}"

    assert observed_yuan(1.2999999523) == 1.3
    assert observed_yuan(1.23445) == 1.2345
    assert observed_yuan(-1.23445) == -1.2345
    assert observed_yuan("-0.0") == 0.0
    assert observed_yuan(1e25) == 1e25
    assert observed_yuan(sys.float_info.max) == sys.float_info.max
    assert observed_yuan(-sys.float_info.max) == -sys.float_info.max


@settings(max_examples=500, deadline=None)
@given(e4=st.integers(min_value=0, max_value=MAX_COMMITTED_E4))
def test_e4_roundtrip_property(e4: int) -> None:
    yuan = e4_to_yuan(e4)
    assert yuan_to_e4(yuan, allow_zero=(e4 == 0)) == e4


@settings(max_examples=400, deadline=None)
@given(
    e4=st.integers(min_value=1, max_value=MAX_COMMITTED_E4),
    q=st.integers(min_value=2, max_value=99),
)
def test_arithmetic_noise_classification_property(e4: int, q: int) -> None:
    noisy = e4_to_yuan(e4) * q / q
    a, d = _exact_scaled_ratio(noisy)
    n = _round_half_away(a, d)
    if abs(a - n * d) * 1_000 <= d and n > 0:
        assert yuan_to_e4(noisy) == n
    else:
        with pytest.raises(ValueError):
            yuan_to_e4(noisy)


@settings(max_examples=400, deadline=None)
@given(
    price=st.floats(min_value=0.00005, max_value=10**10, allow_nan=False, allow_infinity=False),
    tick=st.sampled_from((0.001, 0.01)),
    direction=st.sampled_from(("down", "up")),
)
def test_round_price_bounds_idempotence_and_valid_for_yuan_to_e4_property(
    price: float,
    tick: float,
    direction: Literal["down", "up"],
) -> None:
    tick_e4 = yuan_to_e4(tick)
    a, d = _exact_scaled_ratio(price)
    n = _round_half_away(a, d)
    if abs(a - n * d) * 1_000 <= d:
        a, d = n, 1

    if direction == "down" and a < tick_e4 * d:
        with pytest.raises(ValueError):
            round_price(price, tick, direction)
        return

    aligned = round_price(price, tick, direction)
    aligned_e4 = yuan_to_e4(aligned)
    assert aligned_e4 % tick_e4 == 0
    if direction == "down":
        assert aligned_e4 * d <= a < (aligned_e4 + tick_e4) * d
    else:
        assert (aligned_e4 - tick_e4) * d < a <= aligned_e4 * d
    assert round_price(aligned, tick, direction) == aligned


@settings(max_examples=300, deadline=None)
@given(e4=st.integers(min_value=0, max_value=MAX_COMMITTED_E4))
def test_yuan_to_e4_matches_gateway_float_to_e4(e4: int) -> None:
    yuan = e4_to_yuan(e4)
    assert yuan_to_e4(yuan, allow_zero=(e4 == 0)) == float_to_e4(yuan)
    if e4 > 0 and e4 % 10_000 == 0:
        whole = e4 // 10_000
        assert yuan_to_e4(whole) == float_to_e4(whole)


def test_public_exports_and_round_price_error_messages() -> None:
    assert api.round_price is _money.round_price
    assert qgw_strategy.round_price is _money.round_price
    assert "round_price" in api.__all__ and "round_price" in qgw_strategy.__all__

    for hidden in ("yuan_to_e4", "e4_to_yuan", "observed_yuan"):
        assert hidden not in api.__all__
        assert hidden not in qgw_strategy.__all__
        assert not hasattr(api, hidden)
        assert not hasattr(qgw_strategy, hidden)
    assert "_money" not in api.__all__ and "_money" not in qgw_strategy.__all__
    assert not hasattr(api, "_money")

    err_cases: list[tuple[Any, Any, Any]] = [
        (1.3, 0.01, "nearest"),
        (1.3, 0.0, "up"),
        (1.3, 0.00001, "up"),
        (0.0, 0.01, "up"),
        (float("nan"), 0.01, "up"),
        (1e-8, 0.01, "up"),
        (1e308, 0.01, "up"),
        (0.004, 0.01, "down"),
        (922337203685477.5, 1.0, "up"),
    ]
    for p, t, d in err_cases:
        with pytest.raises(ValueError) as exc_info:
            round_price(p, t, d)
        msg = str(exc_info.value).lower()
        assert "e4" not in msg and "10000" not in msg, f"leaked internal unit in {msg!r}"

    # Full public contract audit (Task 2.6): zero "e4" in exported names, DTO fields, or broker params.
    for mod in (api, qgw_strategy):
        for name in mod.__all__:
            assert "e4" not in name.lower(), f"leaked public name {mod.__name__}.{name}"

    for name in api.__all__:
        obj = getattr(api, name)
        if isinstance(obj, type) and issubclass(obj, msgspec.Struct):
            for field in msgspec.structs.fields(obj):
                assert "e4" not in field.name.lower(), f"leaked DTO field {obj.__name__}.{field.name}"

    for cls in (api.BrokerAdapter, FakeBroker, PaperBroker):
        for mname, fn in inspect.getmembers(cls, predicate=inspect.isfunction):
            if mname.startswith("_") and mname != "__init__":
                continue
            for pname in inspect.signature(fn).parameters:
                assert "e4" not in pname.lower(), f"leaked param {cls.__name__}.{mname}({pname})"


async def test_place_rejects_positional_and_legacy_price_e4_and_config_caps() -> None:
    fb = FakeBroker()
    pb = PaperBroker(accounts=("acc_p",))
    for broker, acc in ((fb, "acc_sim"), (pb, "acc_p")):
        with pytest.raises(TypeError):
            await broker.place(acc, "600000.SH", "BUY", 100, 13_000)  # type: ignore[misc]
        with pytest.raises(TypeError):
            await broker.place(acc, "600000.SH", "BUY", 100, price_e4=13_000)  # type: ignore[call-arg]
    assert fb.placed_orders == [] and await pb.open_orders() == []

    # A saved config containing legacy price_offset_e4 must fail validation naming the field.
    with pytest.raises(ConfigValidationError) as exc_info:
        expand_and_validate_params(
            _OffsetParams,
            {"account": "acc_sim", "symbol": "600000.SH", "price_offset_e4": 100},
        )
    assert "price_offset_e4" in str(exc_info.value)
    assert exc_info.value.field == "params.price_offset_e4"

    # paper_initial_cash_e4 keeps its name/default and caps at 10**14 (100 亿元).
    base_cfg = {"entry": "strategies.grid:GridStrategy", "mode": "paper"}
    rc_default = runtime_config_from_dict(
        sid="s_p", gateway_url="tcp://127.0.0.1:7201", gateway_id=None, managed=False, config_rev=1, cfg=base_cfg
    )
    assert rc_default.paper_initial_cash_e4 == 1_000_000_000
    pb_default = PaperBroker(accounts=("a",), initial_cash=_money.e4_to_yuan(rc_default.paper_initial_cash_e4))
    assert (await pb_default.asset("a")).cash == 100_000.0

    rc_max = runtime_config_from_dict(
        sid="s_p",
        gateway_url="tcp://127.0.0.1:7201",
        gateway_id=None,
        managed=False,
        config_rev=1,
        cfg={**base_cfg, "paper_initial_cash_e4": MAX_PAPER_INITIAL_CASH_E4},
    )
    pb_max = PaperBroker(accounts=("a",), initial_cash=_money.e4_to_yuan(rc_max.paper_initial_cash_e4))
    assert _money.yuan_to_e4((await pb_max.asset("a")).cash) == MAX_PAPER_INITIAL_CASH_E4

    with pytest.raises(ConfigValidationError) as cap_err:
        runtime_config_from_dict(
            sid="s_p",
            gateway_url="tcp://127.0.0.1:7201",
            gateway_id=None,
            managed=False,
            config_rev=1,
            cfg={**base_cfg, "paper_initial_cash_e4": MAX_PAPER_INITIAL_CASH_E4 + 1},
        )
    assert "paper_initial_cash_e4" in str(cap_err.value)
