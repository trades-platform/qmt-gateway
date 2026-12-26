"""Strategy Params semantic types: validation, form schema, and symbol extraction."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Annotated, Any, Literal

import msgspec
import pytest

from qgw_strategy.api import (
    MAX_SYMBOL_LIST,
    BarPeriod,
    Params,
    Symbol,
    SymbolList,
    param_meta,
)
from qgw_strategy.config import (
    ConfigValidationError,
    describe_strategies,
    expand_and_validate_params,
    params_symbols,
)


class Leg(msgspec.Struct, forbid_unknown_fields=True):
    symbol: Symbol
    ratio: int = 1


class DemoParams(Params):
    symbols: Annotated[SymbolList, param_meta(title="标的池", max_length=600)]
    hedge: Symbol | None = None
    period: BarPeriod = "1d"
    side: Literal["short", "long"] = "short"
    legs: tuple[Leg, ...] = ()


class TightParams(Params):
    symbols: Annotated[SymbolList, param_meta(max_length=2)] = ("600519.SH", "000001.SZ")


def _validate(cls: type[Params], **raw: Any) -> Params:
    return expand_and_validate_params(cls, raw)[0]


def _failed_field(cls: type[Params], **raw: Any) -> str | None:
    with pytest.raises(ConfigValidationError) as ei:
        _validate(cls, **raw)
    assert "$" not in str(ei.value)
    return ei.value.field


def test_symbol_fields_accept_only_canonical_codes() -> None:
    p = _validate(DemoParams, symbols=["600519.SH", "000001.SZ"], hedge="510300.SH", period="1mon")
    assert isinstance(p, DemoParams) and p.symbols == ("600519.SH", "000001.SZ")

    for bad in ("600519.sh", "600519", "430047.BJ", "60051.SH", " 600519.SH", "600519.SH\n", "６００５１９.SH"):
        assert _failed_field(DemoParams, symbols=["600519.SH"], hedge=bad) == "params.hedge", repr(bad)
        assert _failed_field(DemoParams, symbols=["600519.SH", bad]) == "params.symbols[1]", repr(bad)
    for bad_period in ("1h", "1M", "2m"):
        assert _failed_field(DemoParams, symbols=["600519.SH"], period=bad_period) == "params.period", bad_period


def test_symbol_list_rejects_empty_duplicate_and_oversized() -> None:
    assert _failed_field(DemoParams, symbols=[]) == "params.symbols"
    assert _failed_field(DemoParams, symbols=["600519.SH", "000001.SZ", "600519.SH"]) == "params.symbols[2]"

    codes = [f"{i:06d}.SZ" for i in range(MAX_SYMBOL_LIST + 1)]
    _validate(DemoParams, symbols=codes[:-1])
    assert _failed_field(DemoParams, symbols=codes) == "params.symbols"
    # A strategy can declare a tighter limit of its own.
    assert _failed_field(TightParams, symbols=codes[:3]) == "params.symbols"


def test_validation_errors_name_the_exact_field_without_echoing_values() -> None:
    ok = {"symbols": ["600519.SH"]}
    cases: list[tuple[dict[str, Any], str]] = [
        ({}, "params.symbols"),
        ({**ok, "extra": 1}, "params.extra"),
        ({**ok, "legs": [{"symbol": "600519.SH"}, {}]}, "params.legs[1].symbol"),
        ({**ok, "legs": [{"symbol": "600519.SH", "ratio": "x"}]}, "params.legs[0].ratio"),
    ]
    for raw, path in cases:
        assert _failed_field(DemoParams, **raw) == path, raw

    # msgspec quotes the rejected enum value, which may itself look like an error path.
    with pytest.raises(ConfigValidationError) as ei:
        _validate(DemoParams, **ok, side="leaked` - at `$.fake`")
    assert ei.value.field == "params.side"
    assert "leaked" not in str(ei.value) and "fake" not in str(ei.value)


def test_symbols_are_collected_from_lists_optionals_nested_structs_and_defaults() -> None:
    p = _validate(
        DemoParams, symbols=["600519.SH", "000001.SZ"], hedge="510300.SH", legs=[{"symbol": "159915.SZ"}]
    )
    assert params_symbols(p) == [
        {"path": "symbols", "kind": "list", "values": ["600519.SH", "000001.SZ"]},
        {"path": "hedge", "kind": "single", "values": ["510300.SH"]},
        {"path": "legs[0].symbol", "kind": "single", "values": ["159915.SZ"]},
    ]
    assert [s["path"] for s in params_symbols(_validate(DemoParams, symbols=["600519.SH"]))] == ["symbols"]
    assert params_symbols(_validate(TightParams))[0]["values"] == ["600519.SH", "000001.SZ"]


STRATEGY_SRC = '''
import enum
from typing import Annotated, Literal
import msgspec
from qgw_strategy.api import BarPeriod, Params, Strategy, Symbol, param_meta

class Mode(enum.StrEnum):
    TREND = "trend"
    MEAN = "mean"

class Level(msgspec.Struct):
    kind: Literal["wide", "narrow"] = "wide"

class GridParams(Params):
    symbol: Annotated[Symbol, param_meta(title="标的", placeholder="600519.SH")]
    period: Annotated[BarPeriod, param_meta(group="primary")] = "1d"
    fast: Literal["5m", "15m", "30m"] | None = None
    mode: Annotated[Mode, param_meta(options=[("trend", "趋势"), ("mean", "均值回归", "震荡市")])] = Mode.TREND
    tags: tuple[Literal["z", "a"], ...] = ()
    levels: tuple[Level, ...] = ()
    qty: Annotated[int, param_meta(unit="股", ge=100, group="advanced")] = 100

class Grid(Strategy):
    Params = GridParams
    two_sided_orders = True
    async def on_start(self, ctx, snapshot): ...

class Plain(Strategy):
    async def on_start(self, ctx, snapshot): ...
'''


def test_describe_keeps_enum_order_and_metadata_and_isolates_broken_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sdir = tmp_path / "strategies"
    sdir.mkdir()
    (sdir / "__init__.py").write_text("", encoding="utf-8")
    (sdir / "form_demo.py").write_text(STRATEGY_SRC, encoding="utf-8")
    (sdir / "broken.py").write_text("import module_that_does_not_exist\n", encoding="utf-8")
    (sdir / "exits.py").write_text("raise SystemExit(0)\n", encoding="utf-8")
    for name in [m for m in sys.modules if m == "strategies" or m.startswith("strategies.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.syspath_prepend(str(tmp_path))
    try:
        described = describe_strategies(sdir)
    finally:
        for name in [m for m in sys.modules if m == "strategies" or m.startswith("strategies.")]:
            del sys.modules[name]

    # Files that cannot be loaded are reported without hiding the working ones.
    assert set(described["errors"]) == {"strategies.broken", "strategies.exits"}
    assert "module_that_does_not_exist" in described["errors"]["strategies.broken"]
    entries = described["strategies"]
    assert entries["strategies.form_demo:Grid"]["two_sided_orders"] is True
    assert entries["strategies.form_demo:Plain"]["two_sided_orders"] is False

    defs = entries["strategies.form_demo:Grid"]["params_schema"]["$defs"]
    props = defs["GridParams"]["properties"]
    assert props["period"]["enum"] == ["1m", "5m", "15m", "30m", "60m", "1d", "1w", "1mon"]
    assert props["fast"]["anyOf"][0]["enum"] == ["5m", "15m", "30m"]
    assert props["tags"]["items"]["enum"] == ["z", "a"]
    assert defs["Mode"]["enum"] == ["trend", "mean"]
    assert defs["Level"]["properties"]["kind"]["enum"] == ["wide", "narrow"]

    # Field metadata merges with the metadata of the semantic type instead of replacing it.
    assert props["symbol"]["x-qgw-widget"] == "symbol"
    assert props["symbol"]["x-qgw-group"] == "primary"
    assert props["symbol"]["x-qgw-placeholder"] == "600519.SH"
    assert (props["period"]["x-qgw-widget"], props["period"]["x-qgw-group"]) == ("period", "primary")
    assert props["mode"]["x-qgw-options"] == [
        {"value": "trend", "label": "趋势"},
        {"value": "mean", "label": "均值回归", "hint": "震荡市"},
    ]
    assert (props["qty"]["x-qgw-unit"], props["qty"]["minimum"]) == ("股", 100)
