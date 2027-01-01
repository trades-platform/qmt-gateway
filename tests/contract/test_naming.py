"""Reflective naming convention check across Gateway DTOs and SQLite DDL (T-CON-03, §12.7)."""

from __future__ import annotations

import importlib
import importlib.util
import re

import msgspec
import pytest

from qmt_gateway.domain import models as domain_models
from qmt_gateway.protocol import dto as proto_dto
from qmt_gateway.protocol import envelope as proto_env
from qmt_gateway.storage.migrate import (
    read_instrument_schema_sql,
    read_pnl_schema_sql,
    read_schema_sql,
    read_worker_schema_sql,
)

def _struct_subclasses(mod: object) -> list[type[msgspec.Struct]]:
    out: list[type[msgspec.Struct]] = []
    for val in vars(mod).values():
        if isinstance(val, type) and issubclass(val, msgspec.Struct) and val is not msgspec.Struct:
            if getattr(val, "__module__", None) == getattr(mod, "__name__", None):
                out.append(val)
    return out


GATEWAY_DOMAIN_DTOS = _struct_subclasses(domain_models)
# Northbound wire DTOs are reflected automatically once qmt_gateway.domain.nb_wire exists (tasks §1.6).
NB_WIRE_DTOS = (
    _struct_subclasses(importlib.import_module("qmt_gateway.domain.nb_wire"))
    if importlib.util.find_spec("qmt_gateway.domain.nb_wire") is not None
    else []
)
PROTOCOL_DTOS = _struct_subclasses(proto_env) + _struct_subclasses(proto_dto)

TIME_KEYWORDS = ("_time", "_at", "timestamp", "created", "updated", "terminal", "sent", "dispatched", "obs", "recv")
MONEY_KEYWORDS = (
    "price",
    "amount",
    "asset",
    "cash",
    "value",
    "pnl",
    "notional",
    "commission",
    "debt",
    "margin",
    "quota",
    "balance",
    "fee",
    "withdrawable",
    "interest",
    "limit",
    "tick",
    "pre_close",
    "last",
    "open",
    "high",
    "low",
)

ALLOWED_NON_SUFFIX_TIME = {"trade_time", "insert_time", "open_date", "due_date", "expire_date", "trading_day"}
ALLOWED_NON_SUFFIX_MONEY = {"price_type", "open_date", "account_type", "limit"}
# Exact northbound exemptions, applied to nb_wire only: `last_seq_map` is not money ("last"), `observe_all` is not
# a timestamp ("obs"). domain.models keeps the unchanged rule set.
NB_WIRE_EXEMPT = {"last_seq_map", "observe_all"}


@pytest.mark.contract
def test_gateway_dto_field_naming() -> None:
    for cls in GATEWAY_DOMAIN_DTOS + NB_WIRE_DTOS:
        for f in msgspec.structs.fields(cls):
            name = f.encode_name
            if cls in NB_WIRE_DTOS and name in NB_WIRE_EXEMPT:
                continue
            # 1) Never bare 'ts'
            assert name != "ts", f"{cls.__name__}.{name} must have _us or _ms suffix"
            # 2) Timestamp fields end with _us or _ms
            if name not in ALLOWED_NON_SUFFIX_TIME and (
                name.startswith(("created", "updated", "recv", "obs", "exch_ts")) or name.endswith(("_ts", "_at"))
            ):
                assert name.endswith(("_us", "_ms")), f"{cls.__name__}.{name} must end with _us or _ms"
            # 3) Ratio fields end with _bp
            if "ratio" in name:
                assert name.endswith("_bp"), f"{cls.__name__}.{name} must end with _bp"
            # 4) Money/price fields end with _e4
            if name not in ALLOWED_NON_SUFFIX_MONEY and any(
                name == k or name.endswith("_" + k) or name.startswith(k + "_") for k in MONEY_KEYWORDS
            ):
                if not name.endswith(("_us", "_ms", "_date", "_day", "_qty", "_volume", "_type", "_bp", "_ext", "_e8")):
                    assert name.endswith("_e4"), f"{cls.__name__}.{name} must end with _e4"


@pytest.mark.contract
def test_protocol_envelope_and_dto_timestamps() -> None:
    assert len(PROTOCOL_DTOS) >= 15
    for cls in PROTOCOL_DTOS:
        for f in msgspec.structs.fields(cls):
            name = f.encode_name
            assert name != "ts", f"{cls.__name__}.{name} must use _us/_ms suffix"
            if name not in ALLOWED_NON_SUFFIX_TIME and name.endswith(("_ts", "_at")):
                if name != "aseq_at":
                    assert name.endswith(("_us", "_ms")), f"{cls.__name__}.{name} must end with _us or _ms"


@pytest.mark.contract
def test_sqlite_ddl_column_naming() -> None:
    sql = read_schema_sql() + read_pnl_schema_sql() + read_worker_schema_sql() + read_instrument_schema_sql()
    # Extract column definitions from CREATE TABLE blocks
    col_re = re.compile(r"^\s+([a-z][a-z0-9_]*)\s+(INTEGER|TEXT|REAL|BLOB)\b", re.MULTILINE)
    for match in col_re.finditer(sql):
        col_name, col_type = match.group(1), match.group(2)
        # Language-neutral SQLite: only INTEGER or TEXT (never REAL/BLOB, §12.1)
        assert col_type in ("INTEGER", "TEXT"), f"SQLite column {col_name} uses forbidden type {col_type}"
        assert col_name != "ts", "SQLite column 'ts' must use _us suffix"
        if col_name not in ALLOWED_NON_SUFFIX_TIME and col_name.endswith(("_ts", "_at")):
            assert col_name.endswith(("_us", "_ms")), f"SQLite column {col_name} must end with _us/_ms"
        if col_name not in ("price_type",) and any(
            col_name.endswith(k) for k in ("_price", "_amount", "_notional", "_commission")
        ):
            assert col_name.endswith("_e4"), f"SQLite column {col_name} must end with _e4"
