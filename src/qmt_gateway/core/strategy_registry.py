"""DB-backed Strategy & Allocation Configuration Registry with immutable ConfigGeneration (§9, B1).

Single runtime source of truth for strategy configs, credentials, limits, desired state, shared-account
parameters/members, and fee schedules. Replaces all direct ``cfg.strategies`` reads across northbound,
account discovery, and redaction.
"""

from __future__ import annotations

import base64
import hashlib
import ipaddress
import json
import logging
import re
import secrets
import sqlite3
from collections.abc import Callable, Collection, Iterable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Literal

from qmt_gateway.clock import Clock
from qmt_gateway.config import (
    STRATEGY_ID_RE,
    WORKBENCH_STRATEGY_PREFIX,
    WORKER_STRATEGY_PREFIX,
    GatewayConfig,
    StrategyConfig,
    YamlStrategiesImportPlan,
    is_windows_reserved_sid,
    normalize_strategy_id,
)
from qmt_gateway.constants import (
    E_CONFLICT,
    E_INVALID_PARAM,
    E_NOT_FOUND,
    E_SAFE_MODE,
    LIVE_MAX_DISCONNECT_GRACE_MS,
)
from qmt_gateway.core.alerts import AlertSink
from qmt_gateway.core.cancel_jobs import enqueue_cancel_job, format_switch_barrier_reason
from qmt_gateway.core.credit_snapshot import DEFAULT_R_MIN_BP, compute_credit_capacity_e4
from qmt_gateway.domain.broker_tag import parse_tag
from qmt_gateway.domain.enums import FeeClass, OrderBiz
from qmt_gateway.domain.symbols import fee_class, normalize_symbol
from qmt_gateway.errors import ConfigError, GatewayError
from qmt_gateway.protocol.nb_auth import derive_key
from qmt_gateway.storage.db import Database, UnitOfWork
from qmt_gateway.storage.fs_perms import tighten_db_files

log = logging.getLogger("qmt_gateway.core.strategy_registry")

StrategyKind = Literal["managed", "external_host", "unmanaged_sdk"]
StrategyState = Literal["ACTIVE", "ARCHIVED"]
AllocAccountState = Literal["ENABLING", "ACTIVE", "DISABLING", "DISABLED"]
AllocOwnerState = Literal["ACTIVE", "RETIRED"]
FeeSource = Literal["OPERATOR", "DEFAULT", "LEGACY"]
DesiredState = Literal["running", "stopped"]
DesiredAction = Literal["none", "start", "stop", "restart", "restart_wait", "switch_wait", "apply"]

STRATEGY_CONFIG_SCHEMA_VERSION = 1
ALLOC_CONFIG_SCHEMA_VERSION = 1
FEE_SCHEDULE_SCHEMA_VERSION = 1
MAX_DISPLAY_NAME_LEN = 64


def normalize_display_name(val: Any) -> str | None:
    """Validate and normalize optional human-readable strategy ``display_name`` (<= 64 chars, no control chars)."""
    if val is None:
        return None
    if not isinstance(val, str):
        raise GatewayError(
            E_INVALID_PARAM,
            "display_name must be a string or null",
            data={"field": "display_name"},
        )
    cleaned = val.strip()
    if not cleaned:
        return None
    if len(cleaned) > MAX_DISPLAY_NAME_LEN:
        raise GatewayError(
            E_INVALID_PARAM,
            f"display_name length must be <= {MAX_DISPLAY_NAME_LEN}",
            data={"field": "display_name"},
        )
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in cleaned):
        raise GatewayError(
            E_INVALID_PARAM,
            "display_name must not contain control characters",
            data={"field": "display_name"},
        )
    return cleaned

ENTRY_RE = re.compile(r"^strategies\.[A-Za-z_][A-Za-z0-9_.]*:[A-Za-z_][A-Za-z0-9_]*$")
_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_Z85_KEY_RE = re.compile(r"^[0-9A-Za-z.\-:+=^!/*?&<>()\[\]{}@%$#]{40}$")
_TERMINAL_STATES = ("FILLED", "CANCELLED", "REJECTED", "EXPIRED")

VALID_KINDS: frozenset[str] = frozenset({"managed", "external_host", "unmanaged_sdk"})
VALID_MODES: frozenset[str] = frozenset({"live", "paper", "observe"})
VALID_ON_START_ORDERS: frozenset[str] = frozenset({"cancel", "adopt"})
VALID_STOP_ORDERS: frozenset[str] = frozenset({"cancel", "leave"})


def canonical_json(obj: Any) -> str:
    """UTF-8 canonical JSON with byte-sorted keys and zero extraneous whitespace (§9.1)."""
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def derived_key_text_forms(key_bytes: bytes) -> tuple[str, ...]:
    """All textual encodings of derived key K that must be redacted from logs and alerts."""
    hx = key_bytes.hex()
    b64u = base64.urlsafe_b64encode(key_bytes).decode("ascii")
    b64 = base64.b64encode(key_bytes).decode("ascii")
    return (hx, hx.upper(), b64u, b64u.rstrip("="), b64, b64.rstrip("="))


def _is_valid_cidr(item: str) -> bool:
    try:
        ipaddress.ip_network(item, strict=True)
    except ValueError:
        return False
    return True


def reject_exclusive_accounts(raw_cfg: Mapping[str, Any]) -> None:
    """Refuse new configs asking for the removed exclusive mode.

    Revisions already in the database may still carry the key; ``StrategyRevConfig.from_json`` ignores it, so they
    stay readable and can run once their accounts use shared allocation.
    """
    if raw_cfg.get("exclusive_accounts"):
        raise GatewayError(
            E_INVALID_PARAM,
            "exclusive_accounts was removed; enable shared allocation on the account instead",
            data={"field": "exclusive_accounts", "reason": "exclusive_mode_removed"},
        )


def validate_strategy_id(sid: str) -> str:
    """Validate the ID of a new strategy: syntax, reserved ``wb_``/``wk_`` prefixes and Windows device names; returns
    ``sid_norm``. Existing ``wk_`` strategies stay usable, so this must not be called for them."""
    if not STRATEGY_ID_RE.fullmatch(sid):
        raise GatewayError(E_INVALID_PARAM, "invalid strategy_id format", data={"field": "sid"})
    if sid.lower().startswith(WORKBENCH_STRATEGY_PREFIX):
        raise GatewayError(E_INVALID_PARAM, "wb_ prefix is reserved for Workbench", data={"field": "sid"})
    if sid.lower().startswith(WORKER_STRATEGY_PREFIX):
        raise GatewayError(E_INVALID_PARAM, "wk_ prefix is reserved for background workers", data={"field": "sid"})
    if is_windows_reserved_sid(sid):
        raise GatewayError(
            E_INVALID_PARAM,
            "strategy_id conflicts with a Windows reserved device name",
            data={"field": "sid"},
        )
    return normalize_strategy_id(sid)


# ------------------------------------------------------------------------------------- models


@dataclass(frozen=True, slots=True)
class StrategyRevConfig:
    """Immutable strategy revision config in ``strategy_config_revs.config_json`` (never holds secret/K)."""

    kind: StrategyKind
    allowed_accounts: tuple[str, ...]
    can_trade: bool
    schema: int = STRATEGY_CONFIG_SCHEMA_VERSION
    observe_all: bool = False
    allowed_ips: tuple[str, ...] | None = None
    tls_client_cert_sha256: tuple[str, ...] = ()
    zmq_curve_public_keys: tuple[str, ...] = ()
    cancel_on_disconnect: bool = False
    disconnect_grace_ms: int = 3000
    duplicate_session: str = "reject"
    max_quote_symbols: int = 2000
    allow_download: bool = False
    takeover_required: bool = False
    entry: str | None = None
    mode: str | None = None
    params: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))
    on_start_orders: str = "cancel"
    stop_orders: str = "cancel"
    env_passthrough: tuple[str, ...] = ()

    @classmethod
    def from_legacy_strategy_config(cls, st: StrategyConfig) -> StrategyRevConfig:
        """Convert a v2 YAML ``StrategyConfig`` into a ``kind='unmanaged_sdk'`` revision preserving exact behavior."""
        return cls(
            kind="unmanaged_sdk",
            allowed_accounts=tuple(st.allowed_accounts),
            can_trade=st.can_trade,
            schema=STRATEGY_CONFIG_SCHEMA_VERSION,
            observe_all=st.observe_all,
            allowed_ips=tuple(st.allowed_ips) if st.allowed_ips is not None else None,
            tls_client_cert_sha256=tuple(st.tls_client_cert_sha256),
            zmq_curve_public_keys=tuple(st.zmq_curve_public_keys),
            cancel_on_disconnect=st.cancel_on_disconnect,
            disconnect_grace_ms=st.disconnect_grace_ms,
            duplicate_session=st.duplicate_session,
            max_quote_symbols=st.max_quote_symbols,
            allow_download=st.allow_download,
            takeover_required=False,
            entry=None,
            mode=None,
            params=MappingProxyType({}),
            on_start_orders="cancel",
            stop_orders="cancel",
            env_passthrough=(),
        )

    def to_dict(self) -> dict[str, Any]:
        """Expand all defaults into the canonical non-sensitive JSON representation (§9.1, §9.6)."""
        return {
            "schema": self.schema,
            "kind": self.kind,
            "allowed_accounts": list(self.allowed_accounts),
            "can_trade": self.can_trade,
            "observe_all": self.observe_all,
            "allowed_ips": list(self.allowed_ips) if self.allowed_ips is not None else None,
            "tls_client_cert_sha256": list(self.tls_client_cert_sha256),
            "zmq_curve_public_keys": list(self.zmq_curve_public_keys),
            "cancel_on_disconnect": self.cancel_on_disconnect,
            "disconnect_grace_ms": self.disconnect_grace_ms,
            "duplicate_session": self.duplicate_session,
            "max_quote_symbols": self.max_quote_symbols,
            "allow_download": self.allow_download,
            "takeover_required": self.takeover_required,
            "entry": self.entry,
            "mode": self.mode,
            "params": dict(self.params),
            "on_start_orders": self.on_start_orders,
            "stop_orders": self.stop_orders,
            "env_passthrough": list(self.env_passthrough),
        }

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_json(cls, raw: str, *, expected_kind: str | None = None) -> StrategyRevConfig:
        try:
            obj = json.loads(raw)
        except Exception as exc:
            raise ValueError(f"invalid strategy config_json: {exc}") from exc
        if not isinstance(obj, dict):
            raise ValueError("strategy config_json must be a JSON object")
        schema = obj.get("schema")
        if schema != STRATEGY_CONFIG_SCHEMA_VERSION:
            raise ValueError(f"unsupported strategy config schema: {schema!r}")
        kind = obj.get("kind")
        if kind not in VALID_KINDS:
            raise ValueError(f"invalid strategy kind: {kind!r}")
        if expected_kind is not None and kind != expected_kind:
            raise ValueError(f"strategy kind mismatch: column={expected_kind!r} vs json={kind!r}")
        allowed = obj.get("allowed_accounts")
        if not isinstance(allowed, list) or not all(isinstance(x, str) for x in allowed):
            raise ValueError("allowed_accounts must be a list of strings")
        can_trade = obj.get("can_trade")
        if not isinstance(can_trade, bool):
            raise ValueError("can_trade must be a bool")
        allowed_ips_raw = obj.get("allowed_ips")
        if allowed_ips_raw is not None:
            if not isinstance(allowed_ips_raw, list) or not all(isinstance(x, str) for x in allowed_ips_raw):
                raise ValueError("allowed_ips must be null or list of strings")
            allowed_ips: tuple[str, ...] | None = tuple(allowed_ips_raw)
        else:
            allowed_ips = None
        params_raw = obj.get("params", {})
        if not isinstance(params_raw, dict):
            raise ValueError("params must be a JSON object")
        return cls(
            schema=STRATEGY_CONFIG_SCHEMA_VERSION,
            kind=kind,
            allowed_accounts=tuple(allowed),
            can_trade=can_trade,
            observe_all=bool(obj.get("observe_all", False)),
            allowed_ips=allowed_ips,
            tls_client_cert_sha256=tuple(str(x) for x in obj.get("tls_client_cert_sha256", ())),
            zmq_curve_public_keys=tuple(str(x) for x in obj.get("zmq_curve_public_keys", ())),
            cancel_on_disconnect=bool(obj.get("cancel_on_disconnect", False)),
            disconnect_grace_ms=int(obj.get("disconnect_grace_ms", 3000)),
            duplicate_session=str(obj.get("duplicate_session", "reject")),
            max_quote_symbols=int(obj.get("max_quote_symbols", 2000)),
            allow_download=bool(obj.get("allow_download", False)),
            takeover_required=bool(obj.get("takeover_required", False)),
            entry=obj.get("entry") if isinstance(obj.get("entry"), str) else None,
            mode=obj.get("mode") if isinstance(obj.get("mode"), str) else None,
            params=MappingProxyType(dict(params_raw)),
            on_start_orders=str(obj.get("on_start_orders", "cancel")),
            stop_orders=str(obj.get("stop_orders", "cancel")),
            env_passthrough=tuple(str(x) for x in obj.get("env_passthrough", ())),
        )


@dataclass(frozen=True, slots=True)
class FeeSchedule:
    """Immutable fee schedule stored in ``alloc_fee_schedules`` (§2, §3.2)."""

    fee_ver: int
    commission_ppm: int = 250
    min_commission_e4: int = 50_000  # ¥5.0000
    stamp_duty_ppm: int = 500  # sell only
    transfer_fee_ppm: int = 10  # both sides
    name: str | None = None

    def params_dict(self) -> dict[str, int]:
        return {
            "schema": FEE_SCHEDULE_SCHEMA_VERSION,
            "commission_ppm": self.commission_ppm,
            "min_commission_e4": self.min_commission_e4,
            "stamp_duty_ppm": self.stamp_duty_ppm,
            "transfer_fee_ppm": self.transfer_fee_ppm,
        }

    def params_json(self) -> str:
        return canonical_json(self.params_dict())

    @classmethod
    def from_row(cls, fee_ver: int, raw: str, *, name: str | None = None) -> FeeSchedule:
        obj = json.loads(raw)
        if not isinstance(obj, dict):
            raise ValueError("fee schedule params_json must be a JSON object")
        return cls(
            fee_ver=fee_ver,
            commission_ppm=int(obj["commission_ppm"]),
            min_commission_e4=int(obj["min_commission_e4"]),
            stamp_duty_ppm=int(obj["stamp_duty_ppm"]),
            transfer_fee_ppm=int(obj["transfer_fee_ppm"]),
            name=name,
        )


@dataclass(frozen=True, slots=True)
class FeeTierParams:
    """Validated 4-field integer fee parameters for one instrument tier."""

    commission_ppm: int
    min_commission_e4: int
    stamp_duty_ppm: int
    transfer_fee_ppm: int

    def to_dict(self) -> dict[str, int]:
        return {
            "commission_ppm": self.commission_ppm,
            "min_commission_e4": self.min_commission_e4,
            "stamp_duty_ppm": self.stamp_duty_ppm,
            "transfer_fee_ppm": self.transfer_fee_ppm,
        }


DEFAULT_FEE_TIERS: Mapping[FeeClass, FeeTierParams] = MappingProxyType(
    {
        FeeClass.STOCK: FeeTierParams(
            commission_ppm=250,
            min_commission_e4=50_000,
            stamp_duty_ppm=500,
            transfer_fee_ppm=10,
        ),
        FeeClass.FUND: FeeTierParams(
            commission_ppm=250,
            min_commission_e4=50_000,
            stamp_duty_ppm=0,
            transfer_fee_ppm=0,
        ),
        FeeClass.BOND: FeeTierParams(
            commission_ppm=250,
            min_commission_e4=50_000,
            stamp_duty_ppm=0,
            transfer_fee_ppm=0,
        ),
    }
)

_REQUIRED_TIER_KEYS = ("stock", "fund", "bond")
_REQUIRED_TIER_FIELDS = ("commission_ppm", "min_commission_e4", "stamp_duty_ppm", "transfer_fee_ppm")


def normalize_fee_tiers(raw_tiers: Mapping[str, Any]) -> dict[str, FeeTierParams]:
    """Validate and normalize ``{stock, fund, bond}`` tier parameters strictly (all required, no unknowns)."""
    if not isinstance(raw_tiers, Mapping):
        raise GatewayError(E_INVALID_PARAM, "tiers must be an object with stock/fund/bond", data={"field": "tiers"})
    keys = set(raw_tiers.keys())
    expected = set(_REQUIRED_TIER_KEYS)
    missing = sorted(expected - keys)
    extra = sorted(keys - expected)
    if missing or extra:
        raise GatewayError(
            E_INVALID_PARAM,
            f"tiers must have exact keys stock/fund/bond (missing={missing}, extra={extra})",
            data={"field": "tiers"},
        )
    out: dict[str, FeeTierParams] = {}
    for tk in _REQUIRED_TIER_KEYS:
        item = raw_tiers[tk]
        if isinstance(item, FeeTierParams):
            validate_fee_params(
                commission_ppm=item.commission_ppm,
                min_commission_e4=item.min_commission_e4,
                stamp_duty_ppm=item.stamp_duty_ppm,
                transfer_fee_ppm=item.transfer_fee_ppm,
            )
            out[tk] = item
            continue
        if not isinstance(item, Mapping):
            raise GatewayError(E_INVALID_PARAM, f"tiers.{tk} must be an object", data={"field": f"tiers.{tk}"})
        fkeys = set(item.keys())
        fexp = set(_REQUIRED_TIER_FIELDS)
        fmiss = sorted(fexp - fkeys)
        fext = sorted(fkeys - fexp)
        if fmiss or fext:
            raise GatewayError(
                E_INVALID_PARAM,
                f"tiers.{tk} must have exact fee fields (missing={fmiss}, extra={fext})",
                data={"field": f"tiers.{tk}"},
            )
        comm = item["commission_ppm"]
        min_c = item["min_commission_e4"]
        stamp = item["stamp_duty_ppm"]
        xfer = item["transfer_fee_ppm"]
        validate_fee_params(
            commission_ppm=comm,
            min_commission_e4=min_c,
            stamp_duty_ppm=stamp,
            transfer_fee_ppm=xfer,
        )
        out[tk] = FeeTierParams(
            commission_ppm=comm,
            min_commission_e4=min_c,
            stamp_duty_ppm=stamp,
            transfer_fee_ppm=xfer,
        )
    return out


@dataclass(frozen=True, slots=True)
class AccountFeeSnapshot:
    """Immutable per-account 3-tier fee revision from ``account_fee_revs``."""

    account_id: str
    rev: int
    agent_id: str
    broker_account_id: str
    account_type: str
    stock_fee_ver: int
    fund_fee_ver: int
    bond_fee_ver: int
    source: FeeSource
    actor: str
    note: str | None
    created_us: int

    def fee_ver_for(self, cls: FeeClass) -> int:
        if cls is FeeClass.FUND:
            return self.fund_fee_ver
        if cls is FeeClass.BOND:
            return self.bond_fee_ver
        return self.stock_fee_ver

    def identity_matches(self, *, agent_id: str, broker_account_id: str, account_type: str) -> bool:
        return (
            self.agent_id == agent_id
            and self.broker_account_id == broker_account_id
            and self.account_type == account_type
        )


@dataclass(frozen=True, slots=True)
class CreditAllocThresholds:
    """Per-account CREDIT maintenance thresholds stored under ``AllocConfig.credit`` (Shared-Account v2)."""

    r_min_bp: int = 15_000
    warn_bp: int = 16_000
    due_warn_days: int = 7

    def to_dict(self) -> dict[str, int]:
        return {
            "r_min_bp": self.r_min_bp,
            "warn_bp": self.warn_bp,
            "due_warn_days": self.due_warn_days,
        }

    @classmethod
    def from_raw(cls, raw: Any) -> CreditAllocThresholds | None:
        if raw is None:
            return None
        if isinstance(raw, CreditAllocThresholds):
            return raw
        if not isinstance(raw, Mapping):
            raise ValueError("invalid alloc config credit thresholds")
        r_min_raw = raw.get("r_min_bp", raw.get("block_bp", 15_000))
        return cls(
            r_min_bp=int(r_min_raw),
            warn_bp=int(raw.get("warn_bp", 16_000)),
            due_warn_days=int(raw.get("due_warn_days", 7)),
        )


@dataclass(frozen=True, slots=True)
class AllocConfig:
    """Per-revision shared-account configuration stored in ``alloc_config_revs.config_json`` (§2)."""

    schema: int = ALLOC_CONFIG_SCHEMA_VERSION
    self_trade: str = "reject_crossable"  # reject_any | reject_crossable (never off)
    drift_confirm_runs: int = 2
    cash_drift_tolerance_e4: int = 500_000  # ¥50.0000
    snapshot_refresh_s: int = 60
    snapshot_max_age_s: int = 180
    workbench: str = "forbid"  # MVP only allowed value
    credit: CreditAllocThresholds | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "schema": self.schema,
            "self_trade": self.self_trade,
            "drift_confirm_runs": self.drift_confirm_runs,
            "cash_drift_tolerance_e4": self.cash_drift_tolerance_e4,
            "snapshot_refresh_s": self.snapshot_refresh_s,
            "snapshot_max_age_s": self.snapshot_max_age_s,
            "workbench": self.workbench,
        }
        if self.credit is not None:
            out["credit"] = self.credit.to_dict()
        return out

    def to_json(self) -> str:
        return canonical_json(self.to_dict())

    @classmethod
    def from_json(cls, raw: str) -> AllocConfig:
        obj = json.loads(raw)
        if not isinstance(obj, dict) or obj.get("schema") != ALLOC_CONFIG_SCHEMA_VERSION:
            raise ValueError("invalid alloc config_json")
        cfg = cls(
            schema=ALLOC_CONFIG_SCHEMA_VERSION,
            # Not the default of new accounts: a stored config without the key keeps the stricter rule it ran with.
            self_trade=str(obj.get("self_trade", "reject_any")),
            drift_confirm_runs=int(obj.get("drift_confirm_runs", 2)),
            cash_drift_tolerance_e4=int(obj.get("cash_drift_tolerance_e4", 500_000)),
            snapshot_refresh_s=int(obj.get("snapshot_refresh_s", 60)),
            snapshot_max_age_s=int(obj.get("snapshot_max_age_s", 180)),
            workbench=str(obj.get("workbench", "forbid")),
            credit=CreditAllocThresholds.from_raw(obj.get("credit")),
        )
        validate_alloc_config(cfg)
        return cfg


@dataclass(frozen=True, slots=True)
class StrategyInitialHolding:
    """Initial holding to assign to a newly created strategy on an ACTIVE shared account."""

    symbol: str
    qty: int
    sellable_qty: int
    cost_e4: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "qty": self.qty,
            "sellable_qty": self.sellable_qty,
            "cost_e4": self.cost_e4,
        }


@dataclass(frozen=True, slots=True)
class StrategyInitialAllocation:
    """Optional atomic initial shared-account membership & cash/holdings on strategy creation."""

    account_id: str
    cash_e4: int = 0
    holdings: tuple[StrategyInitialHolding, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "account_id": self.account_id,
            "cash_e4": self.cash_e4,
            "holdings": [h.to_dict() for h in self.holdings],
        }


def canonical_holding_symbol(raw: Any, account_id: str) -> str:
    """Return ``raw`` if it is a canonical ``600519.SH`` style code; never rewrites what the operator entered."""
    try:
        if isinstance(raw, str) and raw.isascii() and normalize_symbol(raw)[0] == raw:
            return raw
    except GatewayError:
        pass
    raise GatewayError(
        E_INVALID_PARAM,
        f"invalid holding symbol {raw!r} for {account_id}: expected 6 digits with .SH or .SZ, e.g. 600519.SH",
        data={"field": "initial_allocations.holdings", "account_id": account_id, "symbol": raw},
    )


def validate_fee_params(
    *,
    commission_ppm: int,
    min_commission_e4: int,
    stamp_duty_ppm: int,
    transfer_fee_ppm: int,
) -> None:
    for name, val in (
        ("commission_ppm", commission_ppm),
        ("min_commission_e4", min_commission_e4),
        ("stamp_duty_ppm", stamp_duty_ppm),
        ("transfer_fee_ppm", transfer_fee_ppm),
    ):
        if not isinstance(val, int) or isinstance(val, bool) or val < 0:
            raise GatewayError(E_INVALID_PARAM, f"{name} must be a non-negative integer", data={"field": name})
    if commission_ppm > 100_000 or stamp_duty_ppm > 100_000 or transfer_fee_ppm > 100_000:
        raise GatewayError(E_INVALID_PARAM, "fee rate ppm exceeds sane bound (100000)")


def validate_alloc_config(cfg: AllocConfig) -> None:
    if cfg.self_trade not in ("reject_any", "reject_crossable"):
        raise GatewayError(
            E_INVALID_PARAM,
            "shared account self_trade must be reject_any or reject_crossable",
            data={"field": "self_trade"},
        )
    if cfg.drift_confirm_runs < 1 or cfg.drift_confirm_runs > 100:
        raise GatewayError(E_INVALID_PARAM, "drift_confirm_runs must be in [1, 100]")
    if cfg.cash_drift_tolerance_e4 < 0:
        raise GatewayError(E_INVALID_PARAM, "cash_drift_tolerance_e4 must be >= 0")
    if cfg.snapshot_refresh_s < 5 or cfg.snapshot_refresh_s > 3600:
        raise GatewayError(E_INVALID_PARAM, "snapshot_refresh_s must be in [5, 3600]")
    if cfg.snapshot_max_age_s < cfg.snapshot_refresh_s or cfg.snapshot_max_age_s > 86400:
        raise GatewayError(E_INVALID_PARAM, "snapshot_max_age_s must be >= snapshot_refresh_s")
    if cfg.workbench != "forbid":
        raise GatewayError(E_INVALID_PARAM, "workbench must be 'forbid' on shared accounts")
    if cfg.credit is not None:
        ct = cfg.credit
        if ct.r_min_bp < 11_000 or ct.r_min_bp > 100_000:
            raise GatewayError(
                E_INVALID_PARAM,
                "credit.r_min_bp must be in [11000, 100000]",
                data={"field": "config.credit.r_min_bp"},
            )
        if ct.warn_bp < ct.r_min_bp or ct.warn_bp > 100_000:
            raise GatewayError(
                E_INVALID_PARAM,
                "credit.warn_bp must be >= r_min_bp and <= 100000",
                data={"field": "config.credit.warn_bp"},
            )
        if ct.due_warn_days < 0 or ct.due_warn_days > 365:
            raise GatewayError(E_INVALID_PARAM, "credit.due_warn_days must be in [0, 365]")


@dataclass(frozen=True, slots=True)
class AllocOwnerSnapshot:
    account_id: str
    owner: str
    state: AllocOwnerState
    trade_suspended: bool
    cash_e4: int
    version: int


@dataclass(frozen=True, slots=True)
class OwnerExitPosition:
    symbol: str
    total_qty: int
    sellable_qty: int
    cost_e4: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "symbol": self.symbol,
            "total_qty": self.total_qty,
            "sellable_qty": self.sellable_qty,
            "cost_e4": self.cost_e4,
        }


@dataclass(frozen=True, slots=True)
class OwnerExitState:
    """Ledger rows of one owner on one shared account, as seen by both the exit preview and the exit commit."""

    account_id: str
    account_type: str
    account_state: str
    account_day: str
    members_version: int
    owner_version: int
    cash_e4: int
    fin_debt_e4: int
    positions: tuple[OwnerExitPosition, ...]

    def blockers(self) -> list[dict[str, Any]]:
        acc = self.account_id
        out: list[dict[str, Any]] = []
        if self.cash_e4 < 0:
            out.append({"code": "negative_cash", "account_id": acc, "cash_e4": self.cash_e4})
        if self.fin_debt_e4 != 0:
            out.append({"code": "fin_debt", "account_id": acc, "fin_debt_e4": self.fin_debt_e4})
        for p in self.positions:
            if p.total_qty < 0 or p.sellable_qty < 0 or p.sellable_qty > p.total_qty:
                out.append(
                    {
                        "code": "invalid_position",
                        "account_id": acc,
                        "symbol": p.symbol,
                        "total_qty": p.total_qty,
                        "sellable_qty": p.sellable_qty,
                    }
                )
        if self.account_state != "ACTIVE":
            out.append({"code": "account_not_active", "account_id": acc, "account_state": self.account_state})
        return out

    def to_dict(self) -> dict[str, Any]:
        return {
            "account_id": self.account_id,
            "account_type": self.account_type,
            "account_state": self.account_state,
            "members_version": self.members_version,
            "owner_version": self.owner_version,
            "cash_e4": self.cash_e4,
            "fin_debt_e4": self.fin_debt_e4,
            "positions": [p.to_dict() for p in self.positions],
        }


def validate_exit_request(
    *, request_id: str | None, reclaim_versions: Mapping[str, int] | None, field_name: str
) -> None:
    """Validate the idempotency key and the reclaim CAS versions of an archive / retire request."""
    if (request_id is None and reclaim_versions is not None) or (
        request_id is not None and not request_id.strip()
    ):
        raise GatewayError(E_INVALID_PARAM, "request_id must be a non-empty string", data={"field": "request_id"})
    for acc, ver in (reclaim_versions or {}).items():
        if not isinstance(acc, str) or not acc.strip():
            raise GatewayError(
                E_INVALID_PARAM, f"{field_name} account_id must be non-empty", data={"field": field_name}
            )
        if isinstance(ver, bool) or not isinstance(ver, int) or ver < 0:
            raise GatewayError(
                E_INVALID_PARAM, f"{field_name} must be a non-negative integer", data={"field": field_name}
            )


def archive_request_params(
    sid: str,
    *,
    expected_rev: int,
    expected_run_id: str | None,
    reclaim_owner_versions: Mapping[str, int] | None,
) -> dict[str, Any]:
    """Canonical ``archive_strategy`` params shared by the ops-journal and the ``alloc_requests`` digest."""
    params: dict[str, Any] = {"sid": sid, "expected_rev": expected_rev, "expected_run_id": expected_run_id}
    if reclaim_owner_versions is not None:
        params["reclaim_owner_versions"] = dict(reclaim_owner_versions)
    return params


def retire_request_params(
    account_id: str, sid: str, *, expected_members_version: int, reclaim_owner_version: int | None
) -> dict[str, Any]:
    """Canonical ``alloc_retire_owner`` params shared by the ops-journal and the ``alloc_requests`` digest."""
    params: dict[str, Any] = {
        "account_id": account_id,
        "sid": sid,
        "expected_members_version": expected_members_version,
    }
    if reclaim_owner_version is not None:
        params["reclaim_owner_version"] = reclaim_owner_version
    return params


@dataclass(frozen=True, slots=True)
class AllocAccountSnapshot:
    account_id: str
    agent_id: str
    broker_account_id: str
    account_type: str
    state: AllocAccountState
    config_rev: int
    members_version: int
    account_day: str
    last_post_us: int
    enabled_us: int
    fees: AccountFeeSnapshot | None
    config: AllocConfig
    owners: Mapping[str, AllocOwnerSnapshot]

    def resolve_order_fee_ver(self, biz: OrderBiz, symbol: str) -> int:
        """Resolve immutable ``fee_ver`` for one shared-account order at placement time."""
        if self.fees is None:
            raise GatewayError(E_SAFE_MODE, f"shared account {self.account_id} has no active fee configuration")
        if biz is OrderBiz.DIRECT_REPAY:
            return self.fees.stock_fee_ver
        return self.fees.fee_ver_for(fee_class(symbol))


@dataclass(frozen=True, slots=True)
class StrategyLimitsSnapshot:
    sid: str
    max_daily_buy_notional_e4: int | None
    max_open_orders: int | None
    max_consecutive_rejects: int | None
    version: int


@dataclass(frozen=True, slots=True)
class StrategyDesiredSnapshot:
    sid: str
    desired: DesiredState
    action: DesiredAction
    action_rev: int
    target_rev: int | None
    run_id: str | None
    reason: str | None
    actor: str
    updated_us: int


@dataclass(frozen=True, slots=True)
class StrategyCredentialSnapshot:
    sid: str
    state: Literal["ACTIVE", "REVOKED"]
    key_bytes: bytes | None
    version: int

    def __repr__(self) -> str:
        return f"StrategyCredentialSnapshot(sid={self.sid!r}, state={self.state!r}, version={self.version})"


@dataclass(frozen=True, slots=True)
class PublishedStrategy:
    """Published, active, valid strategy entry consumed by northbound handshake/policy/fanout/discovery."""

    sid: str
    kind: StrategyKind
    effective_rev: int
    config: StrategyRevConfig
    key_bytes: bytes | None
    credential_version: int
    limits: StrategyLimitsSnapshot
    desired: StrategyDesiredSnapshot

    # Attribute parity with legacy StrategyConfig for clean consumer wiring
    @property
    def allowed_accounts(self) -> tuple[str, ...]:
        return self.config.allowed_accounts

    @property
    def can_trade(self) -> bool:
        return self.config.can_trade

    @property
    def observe_all(self) -> bool:
        return self.config.observe_all

    @property
    def allowed_ips(self) -> tuple[str, ...] | None:
        return self.config.allowed_ips

    @property
    def tls_client_cert_sha256(self) -> tuple[str, ...]:
        return self.config.tls_client_cert_sha256

    @property
    def zmq_curve_public_keys(self) -> tuple[str, ...]:
        return self.config.zmq_curve_public_keys

    @property
    def cancel_on_disconnect(self) -> bool:
        return self.config.cancel_on_disconnect

    @property
    def disconnect_grace_ms(self) -> int:
        return self.config.disconnect_grace_ms

    @property
    def duplicate_session(self) -> str:
        return self.config.duplicate_session

    @property
    def max_quote_symbols(self) -> int:
        return self.config.max_quote_symbols

    @property
    def allow_download(self) -> bool:
        return self.config.allow_download

    @property
    def takeover_required(self) -> bool:
        return self.config.takeover_required

    def __repr__(self) -> str:
        return (
            f"PublishedStrategy(sid={self.sid!r}, kind={self.kind!r}, "
            f"effective_rev={self.effective_rev}, cred_v={self.credential_version})"
        )


@dataclass(frozen=True, slots=True)
class StrategySnapshot:
    """Full immutable runtime snapshot of one strategy (including archived / draft-only / invalid)."""

    sid: str
    sid_norm: str
    state: StrategyState
    current_rev: int
    effective_rev: int | None
    restorable_rev: int | None
    auto_restore: bool
    auto_restore_version: int
    current_config: StrategyRevConfig | None
    effective_config: StrategyRevConfig | None
    limits: StrategyLimitsSnapshot
    desired: StrategyDesiredSnapshot
    credential: StrategyCredentialSnapshot | None
    invalid_reason: str | None = None
    display_name: str | None = None


@dataclass(frozen=True, slots=True)
class ConfigGeneration:
    """Atomic published generation swapped in ``after_commit_state`` (§9.5)."""

    gen_id: int
    strategies: Mapping[str, StrategySnapshot]
    published_strategies: Mapping[str, PublishedStrategy]
    alloc_accounts: Mapping[str, AllocAccountSnapshot]
    account_fees: Mapping[str, AccountFeeSnapshot]
    fee_schedules: Mapping[int, FeeSchedule]
    tradable_by_account: Mapping[str, frozenset[str]]

    @classmethod
    def empty(cls, gen_id: int = 0) -> ConfigGeneration:
        return cls(
            gen_id=gen_id,
            strategies=MappingProxyType({}),
            published_strategies=MappingProxyType({}),
            alloc_accounts=MappingProxyType({}),
            account_fees=MappingProxyType({}),
            fee_schedules=MappingProxyType({}),
            tradable_by_account=MappingProxyType({}),
        )

    @classmethod
    def from_legacy_config(cls, cfg: GatewayConfig, gen_id: int = 1) -> ConfigGeneration:
        """Read-only fallback generation for isolated unit tests without a DB."""
        snaps: dict[str, StrategySnapshot] = {}
        pub: dict[str, PublishedStrategy] = {}
        tradable: dict[str, set[str]] = {}
        for sid, st in cfg.strategies.items():
            rev_cfg = StrategyRevConfig.from_legacy_strategy_config(st)
            lim = StrategyLimitsSnapshot(sid, None, None, None, 1)
            des = StrategyDesiredSnapshot(sid, "stopped", "none", 0, None, None, None, "legacy", 0)
            key = derive_key(st.secret)
            cred = StrategyCredentialSnapshot(sid, "ACTIVE", key, 1)
            snaps[sid] = StrategySnapshot(
                sid=sid,
                sid_norm=normalize_strategy_id(sid),
                state="ACTIVE",
                current_rev=1,
                effective_rev=1,
                restorable_rev=1,
                auto_restore=False,
                auto_restore_version=1,
                current_config=rev_cfg,
                effective_config=rev_cfg,
                limits=lim,
                desired=des,
                credential=cred,
            )
            pub[sid] = PublishedStrategy(
                sid=sid,
                kind="unmanaged_sdk",
                effective_rev=1,
                config=rev_cfg,
                key_bytes=key,
                credential_version=1,
                limits=lim,
                desired=des,
            )
            if rev_cfg.can_trade:
                for acc in rev_cfg.allowed_accounts:
                    tradable.setdefault(acc, set()).add(sid)
        return cls(
            gen_id=gen_id,
            strategies=MappingProxyType(snaps),
            published_strategies=MappingProxyType(pub),
            alloc_accounts=MappingProxyType({}),
            account_fees=MappingProxyType({}),
            fee_schedules=MappingProxyType({}),
            tradable_by_account=MappingProxyType({k: frozenset(v) for k, v in tradable.items()}),
        )

    def strategies_referencing_account(self, account_id: str) -> tuple[str, ...]:
        """Return sorted active strategy IDs referencing ``account_id`` in effective or current config."""
        out: list[str] = []
        for sid, snap in self.strategies.items():
            if snap.state != "ACTIVE":
                continue
            cfg = snap.effective_config or snap.current_config
            if cfg is not None and account_id in cfg.allowed_accounts:
                out.append(sid)
        out.sort()
        return tuple(out)


# ------------------------------------------------------------------------------------- validation


def validate_strategy_rev_config(
    rev: StrategyRevConfig,
    *,
    sid: str,
    known_accounts: Mapping[str, Any],
    env_allowlist: Iterable[str],
    is_publish: bool = False,
    alloc_accounts: Mapping[str, AllocAccountSnapshot] | None = None,
    other_curve_keys: Mapping[str, str] | None = None,
    joining_shared_accounts: Collection[str] = (),
) -> None:
    """Validate strategy revision configuration (draft = structural; publish = full cross-check, §9.2–§9.3)."""
    if rev.schema != STRATEGY_CONFIG_SCHEMA_VERSION:
        raise GatewayError(E_INVALID_PARAM, "unsupported strategy config schema")
    if rev.kind not in VALID_KINDS:
        raise GatewayError(E_INVALID_PARAM, "invalid strategy kind", data={"field": "kind"})
    if not rev.allowed_accounts:
        raise GatewayError(E_INVALID_PARAM, "allowed_accounts must be non-empty", data={"field": "allowed_accounts"})
    seen_acc: set[str] = set()
    for acc in rev.allowed_accounts:
        if acc in seen_acc:
            raise GatewayError(E_INVALID_PARAM, f"duplicate account in allowed_accounts: {acc}")
        seen_acc.add(acc)
        if is_publish and acc not in known_accounts:
            raise GatewayError(E_INVALID_PARAM, f"unknown logical account: {acc}", data={"field": "allowed_accounts"})

    if rev.allowed_ips is not None:
        for item in rev.allowed_ips:
            if item != "local" and not _is_valid_cidr(item):
                raise GatewayError(E_INVALID_PARAM, "allowed_ips entry must be CIDR or 'local'")
    for fp in rev.tls_client_cert_sha256:
        if not _SHA256_HEX_RE.fullmatch(fp):
            raise GatewayError(E_INVALID_PARAM, "tls_client_cert_sha256 entry must be 64 lowercase hex chars")
    seen_curve: set[str] = set()
    for ck in rev.zmq_curve_public_keys:
        if not _Z85_KEY_RE.fullmatch(ck):
            raise GatewayError(E_INVALID_PARAM, "zmq_curve_public_keys entry must be 40-char Z85 key")
        if ck in seen_curve:
            raise GatewayError(E_INVALID_PARAM, "duplicate zmq_curve_public_keys entry")
        seen_curve.add(ck)
        if other_curve_keys is not None:
            owner = other_curve_keys.get(ck)
            if owner is not None and owner != sid:
                raise GatewayError(E_CONFLICT, f"CURVE public key already used by strategy {owner}")

    if rev.cancel_on_disconnect and not rev.can_trade:
        raise GatewayError(E_INVALID_PARAM, "cancel_on_disconnect requires can_trade=true")
    if not 500 <= rev.disconnect_grace_ms <= 600_000:
        raise GatewayError(
            E_INVALID_PARAM, "disconnect_grace_ms must be in [500, 600000]", data={"field": "disconnect_grace_ms"}
        )
    if rev.duplicate_session not in ("reject", "replace"):
        raise GatewayError(E_INVALID_PARAM, "duplicate_session must be reject or replace")
    if not 0 <= rev.max_quote_symbols <= 20_000:
        raise GatewayError(E_INVALID_PARAM, "max_quote_symbols must be in [0, 20000]")

    if rev.kind in ("managed", "external_host"):
        if not rev.entry or not ENTRY_RE.fullmatch(rev.entry):
            raise GatewayError(
                E_INVALID_PARAM,
                "entry must match strategies.<module>:<Class>",
                data={"field": "entry"},
            )
        if rev.mode not in VALID_MODES:
            raise GatewayError(E_INVALID_PARAM, "mode must be live, paper, or observe", data={"field": "mode"})
        if rev.on_start_orders not in VALID_ON_START_ORDERS:
            raise GatewayError(
                E_INVALID_PARAM, "on_start_orders must be cancel or adopt", data={"field": "on_start_orders"}
            )
        if rev.stop_orders not in VALID_STOP_ORDERS:
            raise GatewayError(E_INVALID_PARAM, "stop_orders must be cancel or leave")
        allow_set = set(env_allowlist)
        for env_name in rev.env_passthrough:
            if env_name not in allow_set:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"env_passthrough variable {env_name} is not in strategy_runner.env_allowlist",
                    data={"field": "env_passthrough"},
                )
        if rev.mode == "live":
            if not (
                rev.can_trade
                and rev.cancel_on_disconnect
                and rev.takeover_required
                and rev.duplicate_session == "reject"
            ):
                raise GatewayError(
                    E_INVALID_PARAM,
                    "live managed/external_host strategies require can_trade=true, "
                    "cancel_on_disconnect=true, takeover_required=true, duplicate_session=reject",
                )
            if rev.disconnect_grace_ms > LIVE_MAX_DISCONNECT_GRACE_MS:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"live strategies require disconnect_grace_ms <= {LIVE_MAX_DISCONNECT_GRACE_MS}, "
                    f"got {rev.disconnect_grace_ms}",
                    data={"field": "disconnect_grace_ms", "max": LIVE_MAX_DISCONNECT_GRACE_MS},
                )
        elif rev.mode == "paper":
            if rev.can_trade:
                raise GatewayError(E_INVALID_PARAM, "paper mode requires can_trade=false")

    # Shared-account one-way publish check (allocation §2):
    # Publishing can_trade=true containing an ACTIVE shared account requires being an ACTIVE non-suspended owner
    # AND cancel_on_disconnect=true, takeover_required=true, duplicate_session=reject.
    if is_publish and rev.can_trade and alloc_accounts is not None:
        for acc in rev.allowed_accounts:
            aa = alloc_accounts.get(acc)
            if aa is not None and aa.state == "ACTIVE":
                owner_snap = aa.owners.get(sid)
                if acc not in joining_shared_accounts and (
                    owner_snap is None or owner_snap.state != "ACTIVE" or owner_snap.trade_suspended
                ):
                    raise GatewayError(
                        E_CONFLICT,
                        f"strategy {sid} must be an ACTIVE non-suspended owner of shared account {acc} to trade",
                        data={"reason": "not_active_owner", "account_id": acc},
                    )
                if not (rev.cancel_on_disconnect and rev.takeover_required and rev.duplicate_session == "reject"):
                    raise GatewayError(
                        E_INVALID_PARAM,
                        f"trading shared account {acc} requires cancel_on_disconnect=true, "
                        "takeover_required=true, duplicate_session=reject",
                    )


# ------------------------------------------------------------------------------------- registry


GenerationObserver = Callable[[ConfigGeneration, ConfigGeneration], None]
# Writes the audit row of an exit inside its business UoW: ``(uow, public_result)``.
AuditHook = Callable[[UnitOfWork, Mapping[str, Any]], None]


@dataclass(frozen=True, slots=True)
class ConfigSwitchResult:
    """Outcome of ``request_config_switch`` / ``try_complete_config_switch`` (R§9.4)."""

    sid: str
    switched: bool
    target_rev: int
    effective_rev: int | None
    action: DesiredAction
    cleanup_accounts: tuple[str, ...] = ()
    blockers: tuple[str, ...] = ()
    cancel_job_id: int | None = None


def is_restricted_switch(old_cfg: StrategyRevConfig | None, new_cfg: StrategyRevConfig) -> bool:
    """True when switching ``old_cfg -> new_cfg`` removes an account, revokes ``can_trade``, or changes ``kind``."""
    if old_cfg is None:
        return False
    if set(old_cfg.allowed_accounts) - set(new_cfg.allowed_accounts):
        return True
    if old_cfg.can_trade and not new_cfg.can_trade:
        return True
    if old_cfg.kind != new_cfg.kind:
        return True
    return False


def restricted_switch_cleanup_accounts(
    old_cfg: StrategyRevConfig | None,
    new_cfg: StrategyRevConfig,
) -> frozenset[str]:
    """Accounts whose open/unproven orders under the OLD scope must drain before completing the switch (§9.4)."""
    if old_cfg is None:
        return frozenset()
    if old_cfg.kind != new_cfg.kind or (old_cfg.can_trade and not new_cfg.can_trade):
        return frozenset(old_cfg.allowed_accounts)
    return frozenset(old_cfg.allowed_accounts) - frozenset(new_cfg.allowed_accounts)


class StrategyRegistry:
    """DB-backed strategy & allocation config registry with atomic ``ConfigGeneration`` publish-and-swap."""

    def __init__(
        self,
        db: Database,
        config: GatewayConfig,
        alerts: AlertSink,
        *,
        clock: Clock,
        extra_principal_secrets: Iterable[str] = (),
        on_secret_keys: Callable[[Iterable[str]], None] | None = None,
        on_pinned_keys: Callable[[Iterable[str]], None] | None = None,
    ) -> None:
        self.db = db
        self.config = config
        self.alerts = alerts
        self.clock = clock
        self._extra_principal_secrets: tuple[str, ...] = tuple(s for s in extra_principal_secrets if s)
        self._on_secret_keys = on_secret_keys
        self._on_pinned_keys = on_pinned_keys
        self._on_limits_updated_in_uow: Callable[[UnitOfWork, str, int | None], bool] | None = None
        self._ops_journal: Any = None
        self._gen: ConfigGeneration = ConfigGeneration.empty(0)
        self._next_gen_id: int = 1
        self._observers: list[GenerationObserver] = []
        # Ephemeral per-run secrets for kind='managed' (never written to DB or disk; §9.6).
        # sid -> (key_bytes, ephemeral_version)
        self._ephemeral_keys: dict[str, tuple[bytes, int]] = {}
        self._ephemeral_seq: int = 0
        # sids whose switch_wait survived a Gateway restart and require post-restart full recon on removed accounts
        self._restart_switch_sids: set[str] = set()

    @property
    def generation(self) -> ConfigGeneration:
        return self._gen

    def subscribe(self, observer: GenerationObserver) -> None:
        if observer not in self._observers:
            self._observers.append(observer)

    def unsubscribe(self, observer: GenerationObserver) -> None:
        if observer in self._observers:
            self._observers.remove(observer)

    def bind_limits_hook(self, fn: Callable[[UnitOfWork, str, int | None], bool]) -> None:
        """Bind an in-UoW callback invoked when ``strategy_limits`` changes (e.g. breaker recheck, §9.5)."""
        self._on_limits_updated_in_uow = fn

    def bind_ops_journal(self, journal: Any) -> None:
        """Bind ``OpsJournal`` for automatic system-event ``after_commit_io`` writes (ready/publish, §5.3)."""
        self._ops_journal = journal

    @staticmethod
    def record_alloc_request_in_uow(
        uow: UnitOfWork,
        *,
        request_id: str,
        op: str,
        params: Mapping[str, Any],
        result: Mapping[str, Any],
        actor: str,
        now_us: int,
    ) -> None:
        """Atomically persist an ``alloc_requests`` header inside the SAME business UoW (B9-02/B9-03)."""
        sha = hashlib.sha256(canonical_json(dict(params)).encode("utf-8")).hexdigest()
        uow.execute(
            "INSERT OR IGNORE INTO alloc_requests(request_id, op, params_sha256, result_json, actor, ts_us) "
            "VALUES(?, ?, ?, ?, ?, ?)",
            (request_id, op, sha, canonical_json(dict(result)), actor, now_us),
        )

    def _schedule_auto_journal(
        self,
        uow: UnitOfWork,
        *,
        request_id: str,
        op: str,
        actor: str,
        params: Mapping[str, Any],
        result: Mapping[str, Any],
    ) -> None:
        j = self._ops_journal
        if j is None:
            return
        p_copy = dict(params)
        r_copy = dict(result)
        uow.after_commit_io(
            lambda: j.write_auto_committed(
                request_id=request_id, op=op, actor=actor, params=p_copy, result=r_copy
            )
        )

    def register_extra_principal_secret(self, secret: str) -> None:
        """Register an additional host principal secret (e.g. QGW_WEB_TOKEN) for INV-15 K-uniqueness checks."""
        if secret and secret not in self._extra_principal_secrets:
            self._extra_principal_secrets = (*self._extra_principal_secrets, secret)

    # ------------------------------------------------------------------ ephemeral managed keys (§9.6)

    def issue_ephemeral_secret(self, sid: str) -> tuple[str, int]:
        """Generate an in-memory per-run secret for a managed strategy; registers redaction before return."""
        secret = secrets.token_urlsafe(48)
        key = derive_key(secret)
        self._ephemeral_seq += 1
        ver = self._ephemeral_seq
        if self._on_secret_keys is not None:
            self._on_secret_keys((secret, *derived_key_text_forms(key)))
        self._ephemeral_keys[sid] = (key, ver)
        self._refresh_in_memory_generation()
        return secret, ver

    def revoke_ephemeral_secret(self, sid: str, *, expected_version: int | None = None) -> None:
        """Invalidate the current per-run secret of a managed strategy (optionally guarded by ``expected_version``)."""
        cur = self._ephemeral_keys.get(sid)
        if cur is None:
            return
        if expected_version is not None and cur[1] != expected_version:
            return
        del self._ephemeral_keys[sid]
        self._refresh_in_memory_generation()

    def _refresh_in_memory_generation(self) -> None:
        """Rebuild generation from DB without opening a write transaction (used when ephemeral keys change)."""
        old = self._gen
        new = self._build_generation(self.db.conn, raise_on_shared_mismatch=False, emit_invalid_alerts=False)
        self._gen = new
        self._notify(old, new)

    # ------------------------------------------------------------------ load / rebuild / publish

    def load_from_db(self, *, raise_on_shared_mismatch: bool = True) -> ConfigGeneration:
        """Load & validate full configuration graph from SQLite; swap immutable ``ConfigGeneration``."""
        old = self._gen
        new = self._build_generation(
            self.db.conn,
            raise_on_shared_mismatch=raise_on_shared_mismatch,
            emit_invalid_alerts=True,
        )
        self._register_redaction_keys(new)
        self._gen = new
        self._notify(old, new)
        return new

    def stage_publish(self, uow: UnitOfWork) -> None:
        """Two-phase publish bound to ``uow``: validate in ``before_commit``, atomic swap in ``after_commit_state``."""
        box: list[ConfigGeneration] = []

        def _prepare() -> None:
            # Verify deferred FKs explicitly before COMMIT so bad references roll back cleanly instead of SAFE_MODE.
            fk_rows = self.db.conn.execute("PRAGMA foreign_key_check").fetchall()
            if fk_rows:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"configuration reference integrity violation ({len(fk_rows)} FK error(s))",
                )
            gen = self._build_generation(
                self.db.conn,
                raise_on_shared_mismatch=True,
                emit_invalid_alerts=False,
                strict_graph_error=True,
            )
            box.clear()
            box.append(gen)

        def _swap() -> None:
            assert box, "before_commit did not prepare ConfigGeneration"
            old = self._gen
            new = box[0]
            self._register_redaction_keys(new)
            self._gen = new
            self._notify(old, new)

        uow.before_commit("strategy_registry", _prepare)
        uow.after_commit_state(_swap)

    def _notify(self, old: ConfigGeneration, new: ConfigGeneration) -> None:
        for obs in list(self._observers):
            obs(old, new)

    def _register_redaction_keys(self, gen: ConfigGeneration) -> None:
        forms: list[str] = []
        for snap in gen.strategies.values():
            if (
                snap.state == "ACTIVE"
                and snap.credential is not None
                and snap.credential.state == "ACTIVE"
                and snap.credential.key_bytes is not None
            ):
                forms.extend(derived_key_text_forms(snap.credential.key_bytes))
        if self._on_pinned_keys is not None:
            self._on_pinned_keys(forms)
        elif self._on_secret_keys is not None and forms:
            self._on_secret_keys(forms)

    def _host_principal_k_map(self) -> dict[bytes, str]:
        out: dict[bytes, str] = {}
        for aid, ag in self.config.agents.items():
            out[derive_key(ag.auth_token)] = f"agents.{aid}.auth_token"
        if self.config.northbound is not None:
            for i, lc in enumerate(self.config.northbound.listeners):
                if lc.proxy is not None:
                    out[derive_key(lc.proxy.secret)] = f"northbound.listeners[{i}].proxy.secret"
        for i, sec in enumerate(self._extra_principal_secrets):
            out[derive_key(sec)] = f"host_secret[{i}]"
        return out

    def _build_generation(
        self,
        conn: sqlite3.Connection,
        *,
        raise_on_shared_mismatch: bool,
        emit_invalid_alerts: bool,
        strict_graph_error: bool = False,
    ) -> ConfigGeneration:
        def _graph_mismatch(detail: str) -> ConfigGeneration:
            if strict_graph_error:
                raise GatewayError(E_INVALID_PARAM, f"config_graph_mismatch: {detail}")
            self.db.enter_safe_mode(f"config_graph_mismatch: {detail}")
            return ConfigGeneration.empty(self._next_gen_id)

        # 1. Load fee schedules
        fee_schedules: dict[int, FeeSchedule] = {}
        for r in conn.execute("SELECT fee_ver, params_json, name FROM alloc_fee_schedules"):
            fv = int(r["fee_ver"])
            try:
                fee_schedules[fv] = FeeSchedule.from_row(fv, str(r["params_json"]), name=r["name"])
            except Exception as exc:
                return _graph_mismatch(f"alloc_fee_schedules[{fv}] invalid: {exc}")

        # Verify every non-NULL orders.fee_ver references a valid fee schedule (§3.3)
        missing_order_fv = conn.execute(
            "SELECT DISTINCT o.fee_ver FROM orders o "
            "LEFT JOIN alloc_fee_schedules f ON o.fee_ver = f.fee_ver "
            "WHERE o.fee_ver IS NOT NULL AND f.fee_ver IS NULL LIMIT 1"
        ).fetchone()
        if missing_order_fv is not None:
            return _graph_mismatch(f"orders.fee_ver={missing_order_fv[0]} missing from alloc_fee_schedules")

        # 1b. Load account_fee_revs (verify every tier fee_ver exists; keep latest rev per account)
        latest_fees_by_acc: dict[str, AccountFeeSnapshot] = {}
        for r in conn.execute(
            "SELECT account_id, rev, agent_id, broker_account_id, account_type, "
            "stock_fee_ver, fund_fee_ver, bond_fee_ver, source, actor, note, created_us "
            "FROM account_fee_revs ORDER BY account_id ASC, rev ASC"
        ):
            acc_id = str(r["account_id"])
            frev = int(r["rev"])
            sfv = int(r["stock_fee_ver"])
            ffv = int(r["fund_fee_ver"])
            bfv = int(r["bond_fee_ver"])
            for col_name, fv_val in (("stock_fee_ver", sfv), ("fund_fee_ver", ffv), ("bond_fee_ver", bfv)):
                if fv_val not in fee_schedules:
                    return _graph_mismatch(f"account_fee_revs({acc_id}, {frev}).{col_name}={fv_val} missing")
            latest_fees_by_acc[acc_id] = AccountFeeSnapshot(
                account_id=acc_id,
                rev=frev,
                agent_id=str(r["agent_id"]),
                broker_account_id=str(r["broker_account_id"]),
                account_type=str(r["account_type"]),
                stock_fee_ver=sfv,
                fund_fee_ver=ffv,
                bond_fee_ver=bfv,
                source=str(r["source"]),  # type: ignore[arg-type]
                actor=str(r["actor"]),
                note=str(r["note"]) if r["note"] is not None else None,
                created_us=int(r["created_us"]),
            )

        # Effective fees: only latest rev whose physical identity matches config.accounts[acc]
        account_fees: dict[str, AccountFeeSnapshot] = {}
        for acc_id, fee_snap in latest_fees_by_acc.items():
            cfg_acc = self.config.accounts.get(acc_id)
            if cfg_acc is not None and fee_snap.identity_matches(
                agent_id=cfg_acc.agent_id,
                broker_account_id=cfg_acc.broker_account_id,
                account_type=cfg_acc.account_type,
            ):
                account_fees[acc_id] = fee_snap

        # 2. Load strategy tables
        cfg_rows = conn.execute(
            "SELECT sid, sid_norm, display_name, state, current_rev, effective_rev, restorable_rev, "
            "auto_restore, auto_restore_version FROM strategy_configs ORDER BY sid ASC"
        ).fetchall()
        rev_rows = conn.execute(
            "SELECT sid, rev, kind, config_json FROM strategy_config_revs"
        ).fetchall()
        revs_by_key: dict[tuple[str, int], tuple[str, str]] = {
            (str(r["sid"]), int(r["rev"])): (str(r["kind"]), str(r["config_json"])) for r in rev_rows
        }
        limits_by_sid: dict[str, StrategyLimitsSnapshot] = {
            str(r["sid"]): StrategyLimitsSnapshot(
                sid=str(r["sid"]),
                max_daily_buy_notional_e4=(
                    int(r["max_daily_buy_notional_e4"]) if r["max_daily_buy_notional_e4"] is not None else None
                ),
                max_open_orders=int(r["max_open_orders"]) if r["max_open_orders"] is not None else None,
                max_consecutive_rejects=(
                    int(r["max_consecutive_rejects"]) if r["max_consecutive_rejects"] is not None else None
                ),
                version=int(r["version"]),
            )
            for r in conn.execute(
                "SELECT sid, max_daily_buy_notional_e4, max_open_orders, max_consecutive_rejects, version "
                "FROM strategy_limits"
            )
        }
        desired_by_sid: dict[str, StrategyDesiredSnapshot] = {
            str(r["sid"]): StrategyDesiredSnapshot(
                sid=str(r["sid"]),
                desired=str(r["desired"]),  # type: ignore[arg-type]
                action=str(r["action"]),  # type: ignore[arg-type]
                action_rev=int(r["action_rev"]),
                target_rev=int(r["target_rev"]) if r["target_rev"] is not None else None,
                run_id=str(r["run_id"]) if r["run_id"] is not None else None,
                reason=str(r["reason"]) if r["reason"] is not None else None,
                actor=str(r["actor"]),
                updated_us=int(r["updated_us"]),
            )
            for r in conn.execute(
                "SELECT sid, desired, action, action_rev, target_rev, run_id, reason, actor, updated_us "
                "FROM strategy_desired"
            )
        }
        creds_by_sid: dict[str, StrategyCredentialSnapshot] = {}
        for r in conn.execute("SELECT sid, state, key_hex, version FROM strategy_credentials"):
            sid = str(r["sid"])
            st_str = str(r["state"])
            kh = r["key_hex"]
            kb: bytes | None = None
            if kh is not None:
                try:
                    kb = bytes.fromhex(str(kh))
                except ValueError:
                    return _graph_mismatch(f"strategy_credentials[{sid}] invalid hex key")
                if len(kb) != 32:
                    return _graph_mismatch(f"strategy_credentials[{sid}] key length must be 32 bytes")
            creds_by_sid[sid] = StrategyCredentialSnapshot(
                sid=sid,
                state=st_str,  # type: ignore[arg-type]
                key_bytes=kb,
                version=int(r["version"]),
            )

        # 3. Load allocation accounts, revisions & owners
        alloc_revs_by_key: dict[tuple[str, int], tuple[int, str]] = {
            (str(r["account_id"]), int(r["rev"])): (int(r["fee_ver"]), str(r["config_json"]))
            for r in conn.execute("SELECT account_id, rev, fee_ver, config_json FROM alloc_config_revs")
        }
        owners_by_acc: dict[str, dict[str, AllocOwnerSnapshot]] = {}
        strategy_states = {str(r["sid"]): str(r["state"]) for r in cfg_rows}
        for r in conn.execute(
            "SELECT account_id, owner, state, trade_suspended, cash_e4, version FROM alloc_owners"
        ):
            acc_id = str(r["account_id"])
            owner = str(r["owner"])
            ost = str(r["state"])
            if owner not in strategy_states:
                return _graph_mismatch(f"alloc_owners({acc_id}, {owner}) references missing strategy")
            if ost == "ACTIVE" and strategy_states[owner] == "ARCHIVED":
                return _graph_mismatch(f"ACTIVE alloc_owner({acc_id}, {owner}) is ARCHIVED")
            owners_by_acc.setdefault(acc_id, {})[owner] = AllocOwnerSnapshot(
                account_id=acc_id,
                owner=owner,
                state=ost,  # type: ignore[arg-type]
                trade_suspended=bool(int(r["trade_suspended"])),
                cash_e4=int(r["cash_e4"]),
                version=int(r["version"]),
            )

        alloc_accounts: dict[str, AllocAccountSnapshot] = {}
        for r in conn.execute(
            "SELECT account_id, agent_id, broker_account_id, account_type, state, config_rev, "
            "members_version, account_day, last_post_us, enabled_us FROM alloc_accounts ORDER BY account_id ASC"
        ):
            acc_id = str(r["account_id"])
            a_state = str(r["state"])
            crev = int(r["config_rev"])
            rev_entry = alloc_revs_by_key.get((acc_id, crev))
            if rev_entry is None:
                return _graph_mismatch(f"alloc_accounts[{acc_id}].config_rev={crev} missing from alloc_config_revs")
            fv, cfg_json = rev_entry
            fsched = fee_schedules.get(fv)
            if fsched is None:
                return _graph_mismatch(f"alloc_config_revs({acc_id}, {crev}).fee_ver={fv} missing")
            try:
                acfg = AllocConfig.from_json(cfg_json)
            except Exception as exc:
                return _graph_mismatch(f"alloc_config_revs({acc_id}, {crev}) invalid JSON: {exc}")

            # Physical identity permanent binding check (allocation §2 & §9.3) — prioritized over INVALID strategy!
            if raise_on_shared_mismatch and a_state in ("ENABLING", "ACTIVE", "DISABLING"):
                cfg_acc = self.config.accounts.get(acc_id)
                if cfg_acc is None:
                    raise ConfigError(
                        f"shared account {acc_id} (state={a_state}) is missing from gateway.yaml"
                    )
                if (
                    cfg_acc.agent_id != str(r["agent_id"])
                    or cfg_acc.broker_account_id != str(r["broker_account_id"])
                    or cfg_acc.account_type != str(r["account_type"])
                ):
                    raise ConfigError(
                        f"shared account {acc_id} physical identity mismatch with permanent binding in alloc_accounts"
                    )
                if cfg_acc.account_type not in ("STOCK", "CREDIT"):
                    raise ConfigError(f"shared account {acc_id} has unsupported account_type={cfg_acc.account_type}")

            aa_agent = str(r["agent_id"])
            aa_broker = str(r["broker_account_id"])
            aa_type = str(r["account_type"])
            latest_fee = latest_fees_by_acc.get(acc_id)
            aa_fees: AccountFeeSnapshot | None
            if a_state in ("ENABLING", "ACTIVE", "DISABLING"):
                if latest_fee is None:
                    return _graph_mismatch(f"alloc_accounts[{acc_id}] (state={a_state}) missing account_fee_revs")
                if not latest_fee.identity_matches(
                    agent_id=aa_agent, broker_account_id=aa_broker, account_type=aa_type
                ):
                    return _graph_mismatch(
                        f"alloc_accounts[{acc_id}] account_fee_revs identity mismatch with alloc_accounts"
                    )
                aa_fees = latest_fee
            else:
                eff_fee = account_fees.get(acc_id)
                aa_fees = (
                    eff_fee
                    if (
                        eff_fee is not None
                        and eff_fee.identity_matches(
                            agent_id=aa_agent, broker_account_id=aa_broker, account_type=aa_type
                        )
                    )
                    else None
                )

            alloc_accounts[acc_id] = AllocAccountSnapshot(
                account_id=acc_id,
                agent_id=aa_agent,
                broker_account_id=aa_broker,
                account_type=aa_type,
                state=a_state,  # type: ignore[arg-type]
                config_rev=crev,
                members_version=int(r["members_version"]),
                account_day=str(r["account_day"]),
                last_post_us=int(r["last_post_us"]),
                enabled_us=int(r["enabled_us"]),
                fees=aa_fees,
                config=acfg,
                owners=MappingProxyType(owners_by_acc.get(acc_id, {})),
            )

        # 4. Validate & assemble strategies
        strategies: dict[str, StrategySnapshot] = {}
        published: dict[str, PublishedStrategy] = {}
        host_k_map = self._host_principal_k_map()
        seen_strategy_k: dict[bytes, str] = {}

        for r in cfg_rows:
            sid = str(r["sid"])
            state = str(r["state"])
            cur_rev = int(r["current_rev"])
            eff_rev = int(r["effective_rev"]) if r["effective_rev"] is not None else None
            rest_rev = int(r["restorable_rev"]) if r["restorable_rev"] is not None else None

            lim = limits_by_sid.get(sid)
            des = desired_by_sid.get(sid)
            if lim is None:
                return _graph_mismatch(f"strategy {sid} missing strategy_limits row")
            if des is None:
                return _graph_mismatch(f"strategy {sid} missing strategy_desired row")

            for ptr_name, ptr_val in (
                ("current_rev", cur_rev),
                ("effective_rev", eff_rev),
                ("restorable_rev", rest_rev),
                ("target_rev", des.target_rev),
            ):
                if ptr_val is not None and (sid, ptr_val) not in revs_by_key:
                    return _graph_mismatch(f"strategy {sid}.{ptr_name}={ptr_val} missing from strategy_config_revs")

            cur_kind, cur_json = revs_by_key[(sid, cur_rev)]
            invalid_reason: str | None = None
            cur_cfg: StrategyRevConfig | None = None
            try:
                cur_cfg = StrategyRevConfig.from_json(cur_json, expected_kind=cur_kind)
            except Exception as exc:
                invalid_reason = f"current_rev decode error: {exc}"

            eff_cfg: StrategyRevConfig | None = None
            if eff_rev is not None:
                eff_kind, eff_json = revs_by_key[(sid, eff_rev)]
                try:
                    eff_cfg = StrategyRevConfig.from_json(eff_json, expected_kind=eff_kind)
                except Exception as exc:
                    invalid_reason = f"effective_rev decode error: {exc}"

            cred = creds_by_sid.get(sid)
            if state == "ACTIVE" and cred is not None and cred.state == "ACTIVE" and cred.key_bytes is not None:
                host_owner = host_k_map.get(cred.key_bytes)
                if host_owner is not None:
                    raise ConfigError(
                        f"strategy {sid} credential key conflicts with {host_owner} (INV-15 cross-principal uniqueness)"
                    )
                prev_sid = seen_strategy_k.get(cred.key_bytes)
                if prev_sid is not None:
                    raise ConfigError(
                        f"strategy {sid} credential key conflicts with strategy {prev_sid} (INV-15 uniqueness)"
                    )
                seen_strategy_k[cred.key_bytes] = sid

            if state == "ACTIVE" and eff_cfg is not None and invalid_reason is None:
                # Single-strategy environment check: missing non-shared account marks INVALID (not fatal boot fail).
                missing_accs = [a for a in eff_cfg.allowed_accounts if a not in self.config.accounts]
                if missing_accs:
                    invalid_reason = f"missing account(s): {', '.join(missing_accs)}"

            if invalid_reason is not None and state == "ACTIVE" and emit_invalid_alerts:
                self.alerts.emit(
                    "STRATEGY_CONFIG_INVALID",
                    level="ERROR",
                    msg=f"strategy {sid} marked INVALID: {invalid_reason}",
                    data={"strategy_id": sid, "reason": invalid_reason},
                )

            snap = StrategySnapshot(
                sid=sid,
                sid_norm=str(r["sid_norm"]),
                state=state,  # type: ignore[arg-type]
                current_rev=cur_rev,
                effective_rev=eff_rev,
                restorable_rev=rest_rev,
                auto_restore=bool(int(r["auto_restore"])),
                auto_restore_version=int(r["auto_restore_version"]),
                current_config=cur_cfg,
                effective_config=eff_cfg if invalid_reason is None else None,
                limits=lim,
                desired=des,
                credential=cred,
                invalid_reason=invalid_reason,
                display_name=str(r["display_name"]) if r["display_name"] is not None else None,
            )
            strategies[sid] = snap

            if state == "ACTIVE" and eff_rev is not None and eff_cfg is not None and invalid_reason is None:
                key_bytes: bytes | None = None
                cred_ver = 0
                if eff_cfg.kind == "managed":
                    eph = self._ephemeral_keys.get(sid)
                    if eph is not None:
                        key_bytes, cred_ver = eph
                else:
                    if cred is not None and cred.state == "ACTIVE" and cred.key_bytes is not None:
                        key_bytes = cred.key_bytes
                        cred_ver = cred.version
                published[sid] = PublishedStrategy(
                    sid=sid,
                    kind=eff_cfg.kind,
                    effective_rev=eff_rev,
                    config=eff_cfg,
                    key_bytes=key_bytes,
                    credential_version=cred_ver,
                    limits=lim,
                    desired=des,
                )

        # 5. Derive actual tradable set T(account) per allocation §2
        tradable_sets: dict[str, set[str]] = {}
        for sid, pub in published.items():
            if not pub.config.can_trade:
                continue
            for acc_id in pub.config.allowed_accounts:
                aa = alloc_accounts.get(acc_id)
                if aa is not None:
                    owner_snap = aa.owners.get(sid)
                    if owner_snap is not None and owner_snap.trade_suspended:
                        continue
                    if aa.state in ("ENABLING", "ACTIVE", "DISABLING"):
                        if owner_snap is None or owner_snap.state != "ACTIVE":
                            continue
                tradable_sets.setdefault(acc_id, set()).add(sid)

        gen_id = self._next_gen_id
        self._next_gen_id += 1
        return ConfigGeneration(
            gen_id=gen_id,
            strategies=MappingProxyType(strategies),
            published_strategies=MappingProxyType(published),
            alloc_accounts=MappingProxyType(alloc_accounts),
            account_fees=MappingProxyType(account_fees),
            fee_schedules=MappingProxyType(fee_schedules),
            tradable_by_account=MappingProxyType({k: frozenset(v) for k, v in tradable_sets.items()}),
        )

    # ------------------------------------------------------------------ R§9.10 one-time YAML import

    def apply_yaml_import_plan(
        self,
        plan: YamlStrategiesImportPlan,
        *,
        actor: str = "system:yaml_import",
    ) -> int:
        """Execute the R§9.10 YAML import plan atomically (all strategies + done-marker in one UoW)."""
        if plan.action == "none":
            return 0
        if plan.action == "ignore_warn":
            self.alerts.emit(
                plan.warning_code or "YAML_STRATEGIES_IGNORED",
                level="WARNING",
                msg="YAML strategies section ignored because one-time import into gateway.db already completed",
                data={"digest": plan.digest},
            )
            return 0

        now_us = self.clock.now_us()
        if plan.action == "mark_only":
            with UnitOfWork(self.db) as uow:
                uow.execute(
                    "INSERT INTO meta(key, value) VALUES('yaml_strategies_digest', ?) "
                    "ON CONFLICT(key) DO NOTHING",
                    (plan.digest,),
                )
            return 0

        # action == "import": pre-check DB file permissions before mutating database (§9.6).
        tighten_db_files(self.db.path, strict=True)

        # Verify INV-15 cross-principal K uniqueness against host secrets before touching DB.
        host_k_map = self._host_principal_k_map()
        seen_k: dict[bytes, str] = {}
        derived_keys: dict[str, bytes] = {}
        for sid, st in plan.strategies.items():
            kb = derive_key(st.secret)
            if kb in host_k_map:
                raise ConfigError(
                    f"strategies.{sid}.secret conflicts with {host_k_map[kb]} (INV-15 cross-principal uniqueness)"
                )
            if kb in seen_k:
                raise ConfigError(
                    f"strategies.{sid}.secret conflicts with strategies.{seen_k[kb]}.secret"
                )
            seen_k[kb] = sid
            derived_keys[sid] = kb

        imported = 0
        with UnitOfWork(self.db) as uow:
            existing = uow.execute("SELECT value FROM meta WHERE key = 'yaml_strategies_digest'").fetchone()
            if existing is not None:
                return 0
            for sid, st in plan.strategies.items():
                sid_norm = normalize_strategy_id(sid)
                rev_cfg = StrategyRevConfig.from_legacy_strategy_config(st)
                req_id = f"yaml-import:{sid}"
                uow.execute(
                    "INSERT INTO strategy_configs("
                    "sid, sid_norm, state, current_rev, effective_rev, restorable_rev, "
                    "auto_restore, auto_restore_version, created_us, updated_us) "
                    "VALUES(?, ?, 'ACTIVE', 1, 1, 1, 0, 1, ?, ?)",
                    (sid, sid_norm, now_us, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_config_revs("
                    "sid, rev, kind, config_json, request_id, actor, note, created_us) "
                    "VALUES(?, 1, 'unmanaged_sdk', ?, ?, ?, 'one-time YAML import', ?)",
                    (sid, rev_cfg.to_json(), req_id, actor, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_limits("
                    "sid, max_daily_buy_notional_e4, max_open_orders, max_consecutive_rejects, "
                    "version, actor, updated_us) "
                    "VALUES(?, NULL, NULL, NULL, 1, ?, ?)",
                    (sid, actor, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_credentials("
                    "sid, state, key_hex, version, actor, updated_us) "
                    "VALUES(?, 'ACTIVE', ?, 1, ?, ?)",
                    (sid, derived_keys[sid].hex(), actor, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_desired("
                    "sid, desired, action, action_rev, target_rev, run_id, reason, actor, updated_us) "
                    "VALUES(?, 'stopped', 'none', 0, NULL, NULL, 'yaml_import', ?, ?)",
                    (sid, actor, now_us),
                )
                imported += 1

            uow.execute(
                "INSERT INTO meta(key, value) VALUES('yaml_strategies_digest', ?)",
                (plan.digest,),
            )
            self.stage_publish(uow)
        return imported

    def seed_legacy_strategies_if_missing(
        self,
        strategies: Mapping[str, StrategyConfig],
        *,
        actor: str = "system:programmatic_seed",
    ) -> int:
        """Seed programmatically supplied ``GatewayConfig.strategies`` entries not yet in DB (tests/embeds)."""
        if not strategies:
            return 0
        now_us = self.clock.now_us()
        added = 0
        with UnitOfWork(self.db) as uow:
            existing = {str(r[0]) for r in uow.execute("SELECT sid FROM strategy_configs")}
            for sid, st in strategies.items():
                if sid in existing:
                    continue
                sid_norm = normalize_strategy_id(sid)
                rev_cfg = StrategyRevConfig.from_legacy_strategy_config(st)
                kb = derive_key(st.secret)
                uow.execute(
                    "INSERT INTO strategy_configs("
                    "sid, sid_norm, state, current_rev, effective_rev, restorable_rev, "
                    "auto_restore, auto_restore_version, created_us, updated_us) "
                    "VALUES(?, ?, 'ACTIVE', 1, 1, 1, 0, 1, ?, ?)",
                    (sid, sid_norm, now_us, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_config_revs("
                    "sid, rev, kind, config_json, request_id, actor, note, created_us) "
                    "VALUES(?, 1, 'unmanaged_sdk', ?, ?, ?, 'programmatic seed', ?)",
                    (sid, rev_cfg.to_json(), f"seed:{sid}", actor, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_limits("
                    "sid, max_daily_buy_notional_e4, max_open_orders, max_consecutive_rejects, "
                    "version, actor, updated_us) "
                    "VALUES(?, NULL, NULL, NULL, 1, ?, ?)",
                    (sid, actor, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_credentials("
                    "sid, state, key_hex, version, actor, updated_us) "
                    "VALUES(?, 'ACTIVE', ?, 1, ?, ?)",
                    (sid, kb.hex(), actor, now_us),
                )
                uow.execute(
                    "INSERT INTO strategy_desired("
                    "sid, desired, action, action_rev, target_rev, run_id, reason, actor, updated_us) "
                    "VALUES(?, 'stopped', 'none', 0, NULL, NULL, 'programmatic_seed', ?, ?)",
                    (sid, actor, now_us),
                )
                added += 1
            if added:
                self.stage_publish(uow)
        return added

    # ------------------------------------------------------------------ 7-resource CAS mutations (§9.9)

    def _require_durable_writes(self, rev_cfg: StrategyRevConfig) -> None:
        """Survive power loss from the first managed strategy on; SQLite only allows this outside a transaction."""
        if rev_cfg.kind == "managed":
            self.db.set_synchronous("FULL")

    def _require_writable(self) -> None:
        if self.db.safe_mode:
            raise GatewayError(E_SAFE_MODE, "database is in SAFE_MODE; configuration writes refused")

    def _other_curve_keys(self, exclude_sid: str) -> dict[str, str]:
        out: dict[str, str] = {}
        for sid, snap in self._gen.strategies.items():
            if sid == exclude_sid or snap.state != "ACTIVE":
                continue
            cfg = snap.effective_config or snap.current_config
            if cfg is not None:
                for ck in cfg.zmq_curve_public_keys:
                    out[ck] = sid
        return out

    # Resource 1: Strategy config (create / save / publish / mark_restorable / rollback)

    def create_strategy(
        self,
        sid: str,
        rev_cfg: StrategyRevConfig,
        *,
        request_id: str,
        actor: str,
        note: str | None = None,
        publish: bool = False,
        display_name: str | None = None,
        initial_allocations: Iterable[StrategyInitialAllocation] = (),
        phys_snapshots: Mapping[str, Any] | None = None,
        credit_snapshots: Mapping[str, Any] | None = None,
    ) -> StrategySnapshot:
        """Create strategy with rev=1, limits, desired, and optional shared-account initial allocations in one UoW."""
        self._require_writable()
        sid_norm = validate_strategy_id(sid)
        norm_name = normalize_display_name(display_name)

        alloc_list: list[StrategyInitialAllocation] = []
        seen_alloc_accs: set[str] = set()
        for item in initial_allocations:
            acc = item.account_id.strip()
            if not acc or acc in seen_alloc_accs:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"invalid or duplicate initial_allocations account_id: {acc!r}",
                    data={"field": "initial_allocations"},
                )
            if acc not in rev_cfg.allowed_accounts:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"initial_allocations account_id {acc!r} must be in allowed_accounts",
                    data={"field": "initial_allocations", "account_id": acc},
                )
            if item.cash_e4 < 0:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"initial_allocations cash_e4 for {acc} must be >= 0",
                    data={"field": "initial_allocations", "account_id": acc},
                )
            seen_syms: set[str] = set()
            norm_holdings: list[StrategyInitialHolding] = []
            for h in item.holdings:
                sym = canonical_holding_symbol(h.symbol, acc)
                if sym in seen_syms:
                    raise GatewayError(
                        E_INVALID_PARAM,
                        f"duplicate holding symbol {sym!r} for {acc}",
                        data={"field": "initial_allocations.holdings", "account_id": acc},
                    )
                if h.qty <= 0 or h.sellable_qty < 0 or h.sellable_qty > h.qty:
                    raise GatewayError(
                        E_INVALID_PARAM,
                        f"invalid holding quantities for {acc}/{sym}: qty={h.qty}, sellable={h.sellable_qty}",
                        data={"field": "initial_allocations.holdings", "account_id": acc},
                    )
                if h.cost_e4 is not None and h.cost_e4 < 0:
                    raise GatewayError(
                        E_INVALID_PARAM,
                        f"invalid holding cost_e4 for {acc}/{sym}",
                        data={"field": "initial_allocations.holdings", "account_id": acc},
                    )
                seen_syms.add(sym)
                norm_holdings.append(
                    StrategyInitialHolding(symbol=sym, qty=h.qty, sellable_qty=h.sellable_qty, cost_e4=h.cost_e4)
                )
            seen_alloc_accs.add(acc)
            alloc_list.append(
                StrategyInitialAllocation(account_id=acc, cash_e4=item.cash_e4, holdings=tuple(norm_holdings))
            )

        validate_strategy_rev_config(
            rev_cfg,
            sid=sid,
            known_accounts=self.config.accounts,
            env_allowlist=self.config.strategy_runner.env_allowlist,
            is_publish=publish,
            alloc_accounts=self._gen.alloc_accounts,
            other_curve_keys=self._other_curve_keys(sid),
            joining_shared_accounts=seen_alloc_accs,
        )
        now_us = self.clock.now_us()
        default_max_rejects = 10 if rev_cfg.kind == "managed" else None
        eff_rev = 1 if publish else None
        rest_rev = 1 if (publish and rev_cfg.kind == "unmanaged_sdk") else None

        self._require_durable_writes(rev_cfg)
        with UnitOfWork(self.db) as uow:
            dup = uow.execute(
                "SELECT sid FROM strategy_configs WHERE sid = ? OR sid_norm = ?",
                (sid, sid_norm),
            ).fetchone()
            if dup is not None:
                raise GatewayError(
                    E_CONFLICT,
                    f"strategy_id {sid} conflicts with existing strategy {dup[0]}",
                    data={"reason": "sid_exists"},
                )
            uow.execute(
                "INSERT INTO strategy_configs("
                "sid, sid_norm, display_name, state, current_rev, effective_rev, restorable_rev, "
                "auto_restore, auto_restore_version, created_us, updated_us) "
                "VALUES(?, ?, ?, 'ACTIVE', 1, ?, ?, 0, 1, ?, ?)",
                (sid, sid_norm, norm_name, eff_rev, rest_rev, now_us, now_us),
            )
            uow.execute(
                "INSERT INTO strategy_config_revs("
                "sid, rev, kind, config_json, request_id, actor, note, created_us) "
                "VALUES(?, 1, ?, ?, ?, ?, ?, ?)",
                (sid, rev_cfg.kind, rev_cfg.to_json(), request_id, actor, note, now_us),
            )
            uow.execute(
                "INSERT INTO strategy_limits("
                "sid, max_daily_buy_notional_e4, max_open_orders, max_consecutive_rejects, "
                "version, actor, updated_us) "
                "VALUES(?, NULL, NULL, ?, 1, ?, ?)",
                (sid, default_max_rejects, actor, now_us),
            )
            uow.execute(
                "INSERT INTO strategy_desired("
                "sid, desired, action, action_rev, target_rev, run_id, reason, actor, updated_us) "
                "VALUES(?, 'stopped', 'none', 0, NULL, NULL, NULL, ?, ?)",
                (sid, actor, now_us),
            )

            for alloc in alloc_list:
                acc = alloc.account_id
                a_row = uow.execute(
                    "SELECT state, account_type, account_day, config_rev FROM alloc_accounts WHERE account_id = ?",
                    (acc,),
                ).fetchone()
                if a_row is None or str(a_row["state"]) != "ACTIVE":
                    raise GatewayError(
                        E_CONFLICT,
                        f"account {acc} is not an ACTIVE shared account",
                        data={"reason": "account_not_active_shared", "account_id": acc},
                    )
                acct_type = str(a_row["account_type"])
                acct_day = str(a_row["account_day"])
                cfg_rev = int(a_row["config_rev"])

                self._validate_owner_candidate_in_uow(uow, acc, sid)

                needs_snap = alloc.cash_e4 > 0 or len(alloc.holdings) > 0
                phys_snap = phys_snapshots.get(acc) if phys_snapshots is not None else None
                if needs_snap:
                    if phys_snap is None:
                        raise GatewayError(
                            E_CONFLICT,
                            f"fresh broker snapshot required for {acc}; please run reconcile first",
                            data={"reason": "snapshot_stale", "account_id": acc},
                        )
                    existing_cash_claims = sum(
                        max(0, int(r["cash_e4"]))
                        for r in uow.execute(
                            "SELECT cash_e4 FROM alloc_owners WHERE account_id = ?", (acc,)
                        ).fetchall()
                    )
                    if alloc.cash_e4 > 0:
                        if acct_type == "STOCK":
                            avail_cash = getattr(phys_snap, "available_cash_e4", None)
                            if avail_cash is None:
                                raise GatewayError(
                                    E_INVALID_PARAM,
                                    f"broker available cash is unknown for {acc}",
                                    data={"reason": "precheck_failed", "account_id": acc, "code": "CASH_UNKNOWN"},
                                )
                            cap = max(0, int(avail_cash))
                            if existing_cash_claims + alloc.cash_e4 > cap:
                                raise GatewayError(
                                    E_INVALID_PARAM,
                                    f"initial cash {alloc.cash_e4} exceeds remaining available cash "
                                    f"{max(0, cap - existing_cash_claims)} on {acc}",
                                    data={
                                        "reason": "precheck_failed",
                                        "account_id": acc,
                                        "code": "CASH_SUFFICIENT",
                                    },
                                )
                        else:
                            crev_row = uow.execute(
                                "SELECT config_json FROM alloc_config_revs WHERE account_id = ? AND rev = ?",
                                (acc, cfg_rev),
                            ).fetchone()
                            acfg_live = (
                                AllocConfig.from_json(str(crev_row["config_json"]))
                                if crev_row is not None
                                else AllocConfig()
                            )
                            r_min_bp = (
                                acfg_live.credit.r_min_bp if acfg_live.credit is not None else DEFAULT_R_MIN_BP
                            )
                            credit_snap = credit_snapshots.get(acc) if credit_snapshots is not None else None
                            asset = getattr(credit_snap, "asset", None) if credit_snap is not None else None
                            if (
                                asset is None
                                or asset.total_asset_e4 is None
                                or asset.total_debt_e4 is None
                            ):
                                raise GatewayError(
                                    E_INVALID_PARAM,
                                    f"broker CREDIT total_asset or total_debt is unknown for {acc}",
                                    data={
                                        "reason": "precheck_failed",
                                        "account_id": acc,
                                        "code": "CREDIT_ASSET_UNKNOWN",
                                    },
                                )
                            _dl, cap_cr = compute_credit_capacity_e4(
                                available_cash_e4=asset.available_cash_e4,
                                total_asset_e4=asset.total_asset_e4,
                                total_debt_e4=asset.total_debt_e4,
                                r_min_bp=r_min_bp,
                                fin_quota_available_e4=asset.fin_quota_available_e4,
                            )
                            if existing_cash_claims + alloc.cash_e4 > cap_cr:
                                raise GatewayError(
                                    E_INVALID_PARAM,
                                    f"initial CREDIT cash {alloc.cash_e4} exceeds remaining capacity "
                                    f"{max(0, cap_cr - existing_cash_claims)} on {acc}",
                                    data={
                                        "reason": "precheck_failed",
                                        "account_id": acc,
                                        "code": "CREDIT_CAPACITY",
                                    },
                                )

                    if alloc.holdings:
                        ex_qty: dict[str, int] = {}
                        ex_sell: dict[str, int] = {}
                        for pr in uow.execute(
                            "SELECT symbol, total_qty, sellable_qty FROM alloc_pos WHERE account_id = ?",
                            (acc,),
                        ).fetchall():
                            psym = str(pr["symbol"])
                            ex_qty[psym] = ex_qty.get(psym, 0) + max(0, int(pr["total_qty"]))
                            ex_sell[psym] = ex_sell.get(psym, 0) + max(0, int(pr["sellable_qty"]))
                        phys_positions = getattr(phys_snap, "positions", {}) or {}
                        for h in alloc.holdings:
                            p_phys = phys_positions.get(h.symbol)
                            have_tot = int(p_phys.total_qty) if p_phys is not None else 0
                            have_sell = int(p_phys.available_qty) if p_phys is not None else 0
                            rem_tot = max(0, have_tot - ex_qty.get(h.symbol, 0))
                            rem_sell = max(0, min(rem_tot, have_sell - ex_sell.get(h.symbol, 0)))
                            if h.qty > rem_tot:
                                raise GatewayError(
                                    E_INVALID_PARAM,
                                    f"initial holding {h.symbol} qty {h.qty} exceeds unassigned {rem_tot} on {acc}",
                                    data={
                                        "reason": "precheck_failed",
                                        "account_id": acc,
                                        "code": f"HOLDING_TOTAL:{h.symbol}",
                                    },
                                )
                            if h.sellable_qty > rem_sell:
                                raise GatewayError(
                                    E_INVALID_PARAM,
                                    f"initial holding {h.symbol} sellable {h.sellable_qty} exceeds "
                                    f"unassigned {rem_sell} on {acc}",
                                    data={
                                        "reason": "precheck_failed",
                                        "account_id": acc,
                                        "code": f"HOLDING_SELLABLE:{h.symbol}",
                                    },
                                )

                uow.execute(
                    "UPDATE alloc_accounts SET members_version = members_version + 1 "
                    "WHERE account_id = ? AND state = 'ACTIVE'",
                    (acc,),
                )
                uow.execute(
                    "INSERT INTO alloc_owners("
                    "account_id, owner, state, trade_suspended, cash_e4, version, updated_us) "
                    "VALUES(?, ?, 'ACTIVE', 0, 0, 0, ?)",
                    (acc, sid, now_us),
                )
                if alloc.cash_e4 > 0:
                    uow.execute(
                        "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, version = version + 1, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (alloc.cash_e4, now_us, acc, sid),
                    )
                    uow.execute(
                        "INSERT INTO alloc_journal("
                        "account_id, owner, trading_day, kind, symbol, cash_delta_e4, "
                        "request_id, actor, note, ts_us) "
                        "VALUES(?, ?, ?, 'ADJUST', NULL, ?, ?, ?, ?, ?)",
                        (
                            acc,
                            sid,
                            acct_day,
                            alloc.cash_e4,
                            request_id,
                            actor,
                            note or "initial_strategy_alloc",
                            now_us,
                        ),
                    )
                phys_positions_seed = getattr(phys_snap, "positions", {}) if phys_snap is not None else {}
                for h in alloc.holdings:
                    h_cost = h.cost_e4
                    if h_cost is None and h.symbol in phys_positions_seed:
                        cp = getattr(phys_positions_seed[h.symbol], "cost_price_e4", None)
                        h_cost = (int(cp) * h.qty) if (isinstance(cp, int) and cp >= 0) else 0
                    eff_cost = int(h_cost) if h_cost is not None else 0
                    uow.execute(
                        "INSERT INTO alloc_pos("
                        "account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
                        "VALUES(?, ?, ?, ?, ?, ?, 0, ?) "
                        "ON CONFLICT(account_id, owner, symbol) DO UPDATE SET "
                        "total_qty = total_qty + excluded.total_qty, "
                        "sellable_qty = sellable_qty + excluded.sellable_qty, "
                        "cost_e4 = cost_e4 + excluded.cost_e4, updated_us = excluded.updated_us",
                        (acc, sid, h.symbol, h.qty, h.sellable_qty, eff_cost, now_us),
                    )
                    uow.execute(
                        "INSERT INTO alloc_journal("
                        "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                        "request_id, actor, note, ts_us) "
                        "VALUES(?, ?, ?, 'ADJUST', ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            acc,
                            sid,
                            acct_day,
                            h.symbol,
                            h.qty,
                            h.sellable_qty,
                            eff_cost,
                            request_id,
                            actor,
                            note or "initial_strategy_alloc",
                            now_us,
                        ),
                    )
                    uow.execute(
                        "UPDATE alloc_owners SET version = version + 1, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (now_us, acc, sid),
                    )

            req_params: dict[str, Any] = {
                "sid": sid,
                "display_name": norm_name,
                "config": rev_cfg.to_dict(),
                "publish": publish,
            }
            req_result: dict[str, Any] = {
                "sid": sid,
                "display_name": norm_name,
                "kind": rev_cfg.kind,
                "state": "ACTIVE",
                "current_rev": 1,
                "effective_rev": eff_rev,
                "restorable_rev": rest_rev,
                "action_rev": 0,
                "limits_version": 1,
                "auto_restore_version": 1,
                "config": rev_cfg.to_dict(),
            }
            if alloc_list:
                alloc_dicts = [a.to_dict() for a in alloc_list]
                req_params["initial_allocations"] = alloc_dicts
                req_result["initial_allocations"] = alloc_dicts

            self.record_alloc_request_in_uow(
                uow,
                request_id=request_id,
                op="create_strategy",
                params=req_params,
                result=req_result,
                actor=actor,
                now_us=now_us,
            )
            self.stage_publish(uow)
        return self._gen.strategies[sid]

    def set_display_name(
        self,
        sid: str,
        display_name: str | None,
        *,
        actor: str = "system",
    ) -> StrategySnapshot:
        """Update human-readable ``display_name`` in place without creating a config rev or restarting."""
        self._require_writable()
        norm_name = normalize_display_name(display_name)
        now_us = self.clock.now_us()
        _ = actor
        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE strategy_configs SET display_name = ?, updated_us = ? WHERE sid = ?",
                (norm_name, now_us, sid),
            )
            if cur.rowcount != 1:
                raise GatewayError(E_NOT_FOUND, f"strategy {sid!r} not found")
            self.stage_publish(uow)
        return self._gen.strategies[sid]

    def save_config_revision(
        self,
        sid: str,
        rev_cfg: StrategyRevConfig,
        *,
        expected_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
        req_op: str = "save_config_revision",
        req_params: Mapping[str, Any] | None = None,
        req_result: Mapping[str, Any] | None = None,
    ) -> int:
        """Append a new draft revision (CAS on ``current_rev``); does not alter ``effective_rev``."""
        self._require_writable()
        validate_strategy_rev_config(
            rev_cfg,
            sid=sid,
            known_accounts=self.config.accounts,
            env_allowlist=self.config.strategy_runner.env_allowlist,
            is_publish=False,
            alloc_accounts=self._gen.alloc_accounts,
            other_curve_keys=self._other_curve_keys(sid),
        )
        now_us = self.clock.now_us()
        new_rev = expected_config_rev + 1
        self._require_durable_writes(rev_cfg)
        with UnitOfWork(self.db) as uow:
            row = uow.execute(
                "SELECT state, current_rev FROM strategy_configs WHERE sid = ?", (sid,)
            ).fetchone()
            if row is None:
                raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
            if str(row["state"]) != "ACTIVE":
                raise GatewayError(E_CONFLICT, f"strategy {sid} is archived", data={"reason": "archived"})
            cur = uow.execute(
                "UPDATE strategy_configs SET current_rev = current_rev + 1, updated_us = ? "
                "WHERE sid = ? AND current_rev = ?",
                (now_us, sid, expected_config_rev),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale strategy config revision",
                    data={"reason": "stale_rev", "resource": "strategy_config"},
                )
            uow.execute(
                "INSERT INTO strategy_config_revs("
                "sid, rev, kind, config_json, request_id, actor, note, created_us) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                (sid, new_rev, rev_cfg.kind, rev_cfg.to_json(), request_id, actor, note, now_us),
            )
            self.record_alloc_request_in_uow(
                uow,
                request_id=request_id,
                op=req_op,
                params=(
                    req_params
                    if req_params is not None
                    else {"sid": sid, "rev": new_rev, "config": rev_cfg.to_dict()}
                ),
                result=(
                    req_result
                    if req_result is not None
                    else {"sid": sid, "current_rev": new_rev, "config": rev_cfg.to_dict()}
                ),
                actor=actor,
                now_us=now_us,
            )
            self.stage_publish(uow)
        return new_rev

    def load_revision(self, sid: str, rev: int) -> StrategyRevConfig:
        row = self.db.conn.execute(
            "SELECT kind, config_json FROM strategy_config_revs WHERE sid = ? AND rev = ?",
            (sid, rev),
        ).fetchone()
        if row is None:
            raise GatewayError(E_NOT_FOUND, f"revision {rev} of strategy {sid} not found")
        return StrategyRevConfig.from_json(str(row["config_json"]), expected_kind=str(row["kind"]))

    def rollback_revision(
        self,
        sid: str,
        *,
        from_rev: int,
        expected_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
    ) -> int:
        """Rollback creates a NEW immutable revision copied from ``from_rev`` (history is never rewritten, §9.3)."""
        self._require_writable()
        rev_cfg = self.load_revision(sid, from_rev)
        new_rev = expected_config_rev + 1
        return self.save_config_revision(
            sid,
            rev_cfg,
            expected_config_rev=expected_config_rev,
            request_id=request_id,
            actor=actor,
            note=note or f"rollback to rev {from_rev}",
            req_op="rollback_revision",
            req_params={"sid": sid, "from_rev": from_rev, "expected_config_rev": expected_config_rev},
            req_result={"sid": sid, "from_rev": from_rev, "current_rev": new_rev, "config": rev_cfg.to_dict()},
        )

    def publish_revision(
        self,
        sid: str,
        *,
        target_rev: int,
        actor: str,
        request_id: str | None = None,
    ) -> StrategySnapshot:
        """Publish an existing revision as ``effective_rev`` (validating target exists before COMMIT)."""
        self._require_writable()
        now_us = self.clock.now_us()
        today = self.clock.trading_day()
        with UnitOfWork(self.db) as uow:
            s_row = uow.execute(
                "SELECT state, effective_rev FROM strategy_configs WHERE sid = ?", (sid,)
            ).fetchone()
            if s_row is None:
                raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
            if str(s_row["state"]) != "ACTIVE":
                raise GatewayError(E_CONFLICT, f"strategy {sid} is archived", data={"reason": "archived"})
            r_row = uow.execute(
                "SELECT kind, config_json FROM strategy_config_revs WHERE sid = ? AND rev = ?",
                (sid, target_rev),
            ).fetchone()
            if r_row is None:
                raise GatewayError(E_NOT_FOUND, f"dangling target_rev={target_rev} for strategy {sid}")
            rev_cfg = StrategyRevConfig.from_json(str(r_row["config_json"]), expected_kind=str(r_row["kind"]))
            eff_rev = int(s_row["effective_rev"]) if s_row["effective_rev"] is not None else None
            if eff_rev is not None:
                old_cfg = self._load_rev_cfg_in_uow(uow, sid, eff_rev)
                if is_restricted_switch(old_cfg, rev_cfg):
                    cleanup_accounts = restricted_switch_cleanup_accounts(old_cfg, rev_cfg)
                    blockers = self._switch_blockers_in_uow(
                        uow, sid, cleanup_accounts, today=today, reconciled_accounts=None
                    )
                    if blockers:
                        raise GatewayError(
                            E_CONFLICT,
                            f"restricted config switch for {sid} blocked by open/unproven orders; "
                            "use request_config_switch barrier",
                            data={
                                "reason": "switch_barrier_required",
                                "cleanup_accounts": sorted(cleanup_accounts),
                                "blockers": blockers,
                            },
                        )
            validate_strategy_rev_config(
                rev_cfg,
                sid=sid,
                known_accounts=self.config.accounts,
                env_allowlist=self.config.strategy_runner.env_allowlist,
                is_publish=True,
                alloc_accounts=self._gen.alloc_accounts,
                other_curve_keys=self._other_curve_keys(sid),
            )
            if rev_cfg.kind == "unmanaged_sdk":
                # §9.3: unmanaged_sdk publish is immediately restorable.
                uow.execute(
                    "UPDATE strategy_configs SET effective_rev = ?, restorable_rev = ?, updated_us = ? WHERE sid = ?",
                    (target_rev, target_rev, now_us, sid),
                )
            else:
                uow.execute(
                    "UPDATE strategy_configs SET effective_rev = ?, updated_us = ? WHERE sid = ?",
                    (target_rev, now_us, sid),
                )
            pub_req_id = request_id or f"pub:{sid}:{target_rev}:{now_us}:{secrets.token_hex(4)}"
            pub_params = {"sid": sid, "rev": target_rev}
            pub_res = {"sid": sid, "effective_rev": target_rev}
            self.record_alloc_request_in_uow(
                uow, request_id=pub_req_id, op="publish", params=pub_params, result=pub_res, actor=actor, now_us=now_us
            )
            if request_id is None:
                self._schedule_auto_journal(
                    uow, request_id=pub_req_id, op="publish", actor=actor, params=pub_params, result=pub_res
                )
            if rev_cfg.kind == "unmanaged_sdk":
                rdy_id = f"ready:{sid}:{target_rev}:{now_us}:{secrets.token_hex(4)}"
                rdy_p = {"sid": sid, "rev": target_rev}
                self.record_alloc_request_in_uow(
                    uow, request_id=rdy_id, op="ready", params=rdy_p, result=rdy_p, actor=actor, now_us=now_us
                )
                self._schedule_auto_journal(
                    uow, request_id=rdy_id, op="ready", actor=actor, params=rdy_p, result=rdy_p
                )
            self.stage_publish(uow)
        return self._gen.strategies[sid]

    def mark_restorable(
        self,
        sid: str,
        *,
        rev: int,
        expected_run_id: str | None = None,
    ) -> None:
        """Advance ``restorable_rev`` once ``rev`` is ready (guarded by ``effective_rev`` and optional ``run_id``)."""
        self._require_writable()
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            row = uow.execute(
                "SELECT effective_rev, restorable_rev FROM strategy_configs WHERE sid = ?", (sid,)
            ).fetchone()
            if row is None:
                raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
            if row["effective_rev"] != rev:
                raise GatewayError(E_CONFLICT, "cannot mark non-effective revision as restorable")
            if expected_run_id is not None:
                drow = uow.execute("SELECT run_id FROM strategy_desired WHERE sid = ?", (sid,)).fetchone()
                if drow is None or drow["run_id"] != expected_run_id:
                    raise GatewayError(E_CONFLICT, "stale run_id cannot advance restorable_rev")
            if row["restorable_rev"] == rev:
                return
            uow.execute(
                "UPDATE strategy_configs SET restorable_rev = ?, updated_us = ? WHERE sid = ?",
                (rev, now_us, sid),
            )
            rdy_id = f"ready:{sid}:{rev}:{now_us}:{secrets.token_hex(4)}"
            rdy_p: dict[str, Any] = {"sid": sid, "rev": rev}
            if expected_run_id is not None:
                rdy_p["run_id"] = expected_run_id
            self.record_alloc_request_in_uow(
                uow, request_id=rdy_id, op="ready", params=rdy_p, result=rdy_p, actor="system:ready", now_us=now_us
            )
            self._schedule_auto_journal(
                uow, request_id=rdy_id, op="ready", actor="system:ready", params=rdy_p, result=rdy_p
            )
            self.stage_publish(uow)

    # Resource 2: Strategy desired / action (CAS on action_rev + expected_run_id)

    def update_desired_action(
        self,
        sid: str,
        *,
        desired: DesiredState,
        action: DesiredAction,
        expected_rev: int,
        expected_run_id: str | None,
        target_rev: int | None = None,
        run_id: str | None = None,
        reason: str | None = None,
        actor: str,
    ) -> StrategyDesiredSnapshot:
        """Update ``strategy_desired`` with CAS on ``(action_rev, run_id)`` (§9.9)."""
        self._require_writable()
        if action in ("start", "restart", "restart_wait", "switch_wait", "apply") and target_rev is None:
            raise GatewayError(E_INVALID_PARAM, f"action={action} requires target_rev")
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            s_row = uow.execute("SELECT state FROM strategy_configs WHERE sid = ?", (sid,)).fetchone()
            if s_row is None:
                raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
            if str(s_row["state"]) != "ACTIVE" and (desired == "running" or action != "none"):
                raise GatewayError(
                    E_CONFLICT,
                    f"strategy {sid} is archived; cannot set desired={desired} action={action}",
                    data={"reason": "archived"},
                )
            cur_des = uow.execute(
                "SELECT action FROM strategy_desired WHERE sid = ?", (sid,)
            ).fetchone()
            if (
                cur_des is not None
                and str(cur_des["action"]) == "switch_wait"
                and (desired == "running" or action in ("start", "restart", "restart_wait"))
            ):
                raise GatewayError(
                    E_CONFLICT,
                    f"strategy {sid} has a pending config switch; cancel switch_wait before starting",
                    data={"reason": "switch_pending"},
                )
            if target_rev is not None:
                exists = uow.execute(
                    "SELECT 1 FROM strategy_config_revs WHERE sid = ? AND rev = ?",
                    (sid, target_rev),
                ).fetchone()
                if exists is None:
                    raise GatewayError(E_NOT_FOUND, f"dangling target_rev={target_rev} for strategy {sid}")
            cur = uow.execute(
                "UPDATE strategy_desired "
                "SET desired = ?, action = ?, action_rev = action_rev + 1, target_rev = ?, "
                "run_id = ?, reason = ?, actor = ?, updated_us = ? "
                "WHERE sid = ? AND action_rev = ? AND run_id IS ?",
                (desired, action, target_rev, run_id, reason, actor, now_us, sid, expected_rev, expected_run_id),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale strategy action revision or run_id",
                    data={"reason": "stale_rev", "resource": "strategy_desired"},
                )
            self.stage_publish(uow)
        return self._gen.strategies[sid].desired

    # ---- R§9.4 Config-Switch Barrier ----

    def _load_rev_cfg_in_uow(self, uow: UnitOfWork, sid: str, rev: int) -> StrategyRevConfig:
        r_row = uow.execute(
            "SELECT kind, config_json FROM strategy_config_revs WHERE sid = ? AND rev = ?",
            (sid, rev),
        ).fetchone()
        if r_row is None:
            raise GatewayError(E_NOT_FOUND, f"dangling rev={rev} for strategy {sid}")
        return StrategyRevConfig.from_json(str(r_row["config_json"]), expected_kind=str(r_row["kind"]))

    def _switch_blockers_in_uow(
        self,
        uow: UnitOfWork,
        sid: str,
        cleanup_accounts: frozenset[str],
        *,
        today: str,
        reconciled_accounts: Collection[str] | None,
    ) -> list[str]:
        blockers: list[str] = []
        if not cleanup_accounts:
            return blockers
        placeholders = ",".join("?" for _ in _TERMINAL_STATES)
        for acc_id in sorted(cleanup_accounts):
            if reconciled_accounts is not None and acc_id not in reconciled_accounts:
                blockers.append(f"recon_pending:{acc_id}")
                continue
            cnt = int(
                uow.execute(
                    f"SELECT COUNT(*) FROM orders WHERE account_id = ? AND strategy_id = ? "
                    f"AND (state NOT IN ({placeholders}) "
                    f"OR (unproven_qty > 0 AND (fee_ver IS NOT NULL OR trading_day >= ?)))",
                    (acc_id, sid, *_TERMINAL_STATES, today),
                ).fetchone()[0]
            )
            if cnt > 0:
                blockers.append(f"open_or_unproven:{acc_id}:{cnt}")
        return blockers

    def request_config_switch(
        self,
        sid: str,
        target_rev: int,
        *,
        expected_action_rev: int,
        expected_run_id: str | None,
        actor: str,
        reason: str | None = None,
        reconciled_accounts: Collection[str] | None = None,
        request_id: str | None = None,
    ) -> ConfigSwitchResult:
        """Apply ``target_rev`` enforcing R§9.4 switch barrier when restricted (remove account/can_trade/kind)."""
        self._require_writable()
        now_us = self.clock.now_us()
        today = self.clock.trading_day()
        cancel_job_id: int | None = None
        blockers: list[str] = []
        cleanup_accounts: frozenset[str] = frozenset()
        switched = False

        with UnitOfWork(self.db) as uow:
            s_row = uow.execute(
                "SELECT state, effective_rev FROM strategy_configs WHERE sid = ?", (sid,)
            ).fetchone()
            if s_row is None:
                raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
            if str(s_row["state"]) != "ACTIVE":
                raise GatewayError(E_CONFLICT, f"strategy {sid} is archived", data={"reason": "archived"})

            eff_rev = int(s_row["effective_rev"]) if s_row["effective_rev"] is not None else None
            old_cfg = self._load_rev_cfg_in_uow(uow, sid, eff_rev) if eff_rev is not None else None
            new_cfg = self._load_rev_cfg_in_uow(uow, sid, target_rev)
            validate_strategy_rev_config(
                new_cfg,
                sid=sid,
                known_accounts=self.config.accounts,
                env_allowlist=self.config.strategy_runner.env_allowlist,
                is_publish=True,
                alloc_accounts=self._gen.alloc_accounts,
                other_curve_keys=self._other_curve_keys(sid),
            )

            restricted = is_restricted_switch(old_cfg, new_cfg)
            cleanup_accounts = restricted_switch_cleanup_accounts(old_cfg, new_cfg) if restricted else frozenset()
            if restricted:
                blockers = self._switch_blockers_in_uow(
                    uow, sid, cleanup_accounts, today=today, reconciled_accounts=reconciled_accounts
                )

            if not restricted or not blockers:
                # Immediately complete switch in the same transaction
                cur = uow.execute(
                    "UPDATE strategy_desired "
                    "SET action = 'none', action_rev = action_rev + 1, target_rev = NULL, "
                    "reason = ?, actor = ?, updated_us = ? "
                    "WHERE sid = ? AND action_rev = ? AND run_id IS ?",
                    (reason, actor, now_us, sid, expected_action_rev, expected_run_id),
                )
                if cur.rowcount != 1:
                    raise GatewayError(
                        E_CONFLICT,
                        "stale strategy action revision or run_id",
                        data={"reason": "stale_rev", "resource": "strategy_desired"},
                    )
                if new_cfg.kind == "unmanaged_sdk":
                    uow.execute(
                        "UPDATE strategy_configs SET effective_rev = ?, restorable_rev = ?, updated_us = ? "
                        "WHERE sid = ?",
                        (target_rev, target_rev, now_us, sid),
                    )
                else:
                    uow.execute(
                        "UPDATE strategy_configs SET effective_rev = ?, updated_us = ? WHERE sid = ?",
                        (target_rev, now_us, sid),
                    )
                switched = True
            else:
                # Restricted switch with blockers: persist switch_wait barrier, keep OLD effective_rev,
                # and enqueue a STOP cancel job under the OLD scope in the same UoW!
                cur = uow.execute(
                    "UPDATE strategy_desired "
                    "SET action = 'switch_wait', action_rev = action_rev + 1, target_rev = ?, "
                    "reason = ?, actor = ?, updated_us = ? "
                    "WHERE sid = ? AND action_rev = ? AND run_id IS ?",
                    (
                        target_rev,
                        reason or "config_switch_barrier",
                        actor,
                        now_us,
                        sid,
                        expected_action_rev,
                        expected_run_id,
                    ),
                )
                if cur.rowcount != 1:
                    raise GatewayError(
                        E_CONFLICT,
                        "stale strategy action revision or run_id",
                        data={"reason": "stale_rev", "resource": "strategy_desired"},
                    )
                cancel_job_id = enqueue_cancel_job(
                    uow,
                    kind="STOP",
                    scope="STRATEGY",
                    scope_id=sid,
                    actor=actor,
                    now_us=now_us,
                    reason=format_switch_barrier_reason(cleanup_accounts, reason),
                )
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="publish",
                    params={"sid": sid, "rev": target_rev, "expected_rev": expected_action_rev},
                    result={
                        "sid": sid,
                        "switched": switched,
                        "target_rev": target_rev,
                        "effective_rev": target_rev if switched else eff_rev,
                        "action": "none" if switched else "switch_wait",
                        "action_rev": expected_action_rev + 1,
                        "blockers": list(blockers),
                    },
                    actor=actor,
                    now_us=now_us,
                )
            if switched and new_cfg.kind == "unmanaged_sdk":
                rdy_id = f"ready:{sid}:{target_rev}:{now_us}:{secrets.token_hex(4)}"
                rdy_p = {"sid": sid, "rev": target_rev}
                self.record_alloc_request_in_uow(
                    uow, request_id=rdy_id, op="ready", params=rdy_p, result=rdy_p, actor=actor, now_us=now_us
                )
                self._schedule_auto_journal(
                    uow, request_id=rdy_id, op="ready", actor=actor, params=rdy_p, result=rdy_p
                )
            self.stage_publish(uow)

        snap = self._gen.strategies[sid]
        if switched:
            self._restart_switch_sids.discard(sid)
        return ConfigSwitchResult(
            sid=sid,
            switched=switched,
            target_rev=target_rev,
            effective_rev=snap.effective_rev,
            action=snap.desired.action,
            cleanup_accounts=tuple(sorted(cleanup_accounts)),
            blockers=tuple(blockers),
            cancel_job_id=cancel_job_id,
        )

    def try_complete_config_switch(
        self,
        sid: str,
        *,
        reconciled_accounts: Collection[str] | None = None,
        actor: str = "system:switch_barrier",
    ) -> ConfigSwitchResult | None:
        """Re-check a ``switch_wait`` strategy; complete switch once old scope drains and reconciles."""
        if self.db.safe_mode:
            return None
        snap = self._gen.strategies.get(sid)
        if snap is None or snap.desired.action != "switch_wait" or snap.desired.target_rev is None:
            return None
        target_rev = snap.desired.target_rev
        now_us = self.clock.now_us()
        today = self.clock.trading_day()
        need_recon = reconciled_accounts if sid in self._restart_switch_sids else None

        with UnitOfWork(self.db) as uow:
            s_row = uow.execute(
                "SELECT state, effective_rev FROM strategy_configs WHERE sid = ?", (sid,)
            ).fetchone()
            d_row = uow.execute(
                "SELECT action, target_rev, action_rev FROM strategy_desired WHERE sid = ?", (sid,)
            ).fetchone()
            if s_row is None or d_row is None or str(d_row["action"]) != "switch_wait":
                return None
            if str(s_row["state"]) != "ACTIVE" or d_row["target_rev"] is None:
                return None
            target_rev = int(d_row["target_rev"])
            eff_rev = int(s_row["effective_rev"]) if s_row["effective_rev"] is not None else None
            old_cfg = self._load_rev_cfg_in_uow(uow, sid, eff_rev) if eff_rev is not None else None
            new_cfg = self._load_rev_cfg_in_uow(uow, sid, target_rev)
            cleanup_accounts = restricted_switch_cleanup_accounts(old_cfg, new_cfg)
            blockers = self._switch_blockers_in_uow(
                uow, sid, cleanup_accounts, today=today, reconciled_accounts=need_recon
            )
            if blockers:
                return ConfigSwitchResult(
                    sid=sid,
                    switched=False,
                    target_rev=target_rev,
                    effective_rev=eff_rev,
                    action="switch_wait",
                    cleanup_accounts=tuple(sorted(cleanup_accounts)),
                    blockers=tuple(blockers),
                )
            validate_strategy_rev_config(
                new_cfg,
                sid=sid,
                known_accounts=self.config.accounts,
                env_allowlist=self.config.strategy_runner.env_allowlist,
                is_publish=True,
                alloc_accounts=self._gen.alloc_accounts,
                other_curve_keys=self._other_curve_keys(sid),
            )
            if new_cfg.kind == "unmanaged_sdk":
                uow.execute(
                    "UPDATE strategy_configs SET effective_rev = ?, restorable_rev = ?, updated_us = ? WHERE sid = ?",
                    (target_rev, target_rev, now_us, sid),
                )
            else:
                uow.execute(
                    "UPDATE strategy_configs SET effective_rev = ?, updated_us = ? WHERE sid = ?",
                    (target_rev, now_us, sid),
                )
            # §9.4: after switch_wait completes, set action='none' and desired='stopped' (no auto-launch).
            uow.execute(
                "UPDATE strategy_desired "
                "SET desired = 'stopped', action = 'none', action_rev = action_rev + 1, "
                "target_rev = NULL, reason = 'switch_completed', actor = ?, updated_us = ? "
                "WHERE sid = ? AND action = 'switch_wait' AND action_rev = ?",
                (actor, now_us, sid, int(d_row["action_rev"])),
            )
            pub_id = f"swpub:{sid}:{target_rev}:{now_us}:{secrets.token_hex(4)}"
            pub_p = {"sid": sid, "rev": target_rev}
            self.record_alloc_request_in_uow(
                uow, request_id=pub_id, op="publish", params=pub_p, result=pub_p, actor=actor, now_us=now_us
            )
            self._schedule_auto_journal(
                uow, request_id=pub_id, op="publish", actor=actor, params=pub_p, result=pub_p
            )
            if new_cfg.kind == "unmanaged_sdk":
                rdy_id = f"ready:{sid}:{target_rev}:{now_us}:{secrets.token_hex(4)}"
                self.record_alloc_request_in_uow(
                    uow, request_id=rdy_id, op="ready", params=pub_p, result=pub_p, actor=actor, now_us=now_us
                )
                self._schedule_auto_journal(
                    uow, request_id=rdy_id, op="ready", actor=actor, params=pub_p, result=pub_p
                )
            self.stage_publish(uow)

        self._restart_switch_sids.discard(sid)
        new_snap = self._gen.strategies[sid]
        return ConfigSwitchResult(
            sid=sid,
            switched=True,
            target_rev=target_rev,
            effective_rev=new_snap.effective_rev,
            action=new_snap.desired.action,
            cleanup_accounts=tuple(sorted(cleanup_accounts)),
        )

    def cancel_config_switch(
        self,
        sid: str,
        *,
        expected_action_rev: int,
        expected_run_id: str | None,
        actor: str,
        reason: str = "switch_cancelled",
        request_id: str | None = None,
    ) -> StrategyDesiredSnapshot:
        """Cancel a pending ``switch_wait`` barrier, restoring ``action='none'`` without changing ``effective_rev``."""
        self._require_writable()
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE strategy_desired "
                "SET desired = 'stopped', action = 'none', action_rev = action_rev + 1, "
                "target_rev = NULL, reason = ?, actor = ?, updated_us = ? "
                "WHERE sid = ? AND action = 'switch_wait' AND action_rev = ? AND run_id IS ?",
                (reason, actor, now_us, sid, expected_action_rev, expected_run_id),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale strategy action revision or not in switch_wait",
                    data={"reason": "stale_rev", "resource": "strategy_desired"},
                )
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="cancel_config_switch",
                    params={"sid": sid, "expected_rev": expected_action_rev, "expected_run_id": expected_run_id},
                    result={"sid": sid, "action": "none", "action_rev": expected_action_rev + 1},
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        self._restart_switch_sids.discard(sid)
        return self._gen.strategies[sid].desired

    def normalize_startup_switches(self) -> list[str]:
        """On Gateway boot, normalize any interrupted restricted switch into ``switch_wait`` (§9.4)."""
        if self.db.safe_mode:
            return []
        normalized: list[str] = []
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            rows = uow.execute(
                "SELECT d.sid, d.action, d.target_rev, c.effective_rev, c.state "
                "FROM strategy_desired d JOIN strategy_configs c ON d.sid = c.sid "
                "WHERE d.action IN ('start', 'restart', 'restart_wait', 'apply', 'switch_wait') "
                "AND d.target_rev IS NOT NULL"
            ).fetchall()
            changed = False
            for r in rows:
                sid = str(r["sid"])
                if str(r["state"]) != "ACTIVE":
                    continue
                eff_rev = int(r["effective_rev"]) if r["effective_rev"] is not None else None
                tgt_rev = int(r["target_rev"])
                old_cfg = self._load_rev_cfg_in_uow(uow, sid, eff_rev) if eff_rev is not None else None
                new_cfg = self._load_rev_cfg_in_uow(uow, sid, tgt_rev)
                if not is_restricted_switch(old_cfg, new_cfg):
                    continue
                if str(r["action"]) != "switch_wait":
                    # Preserve target_rev and action_rev per §9.4
                    uow.execute(
                        "UPDATE strategy_desired SET action = 'switch_wait', updated_us = ? WHERE sid = ?",
                        (now_us, sid),
                    )
                    changed = True
                self._restart_switch_sids.add(sid)
                normalized.append(sid)
            if changed:
                self.stage_publish(uow)
        return normalized

    def tick_switches(self, reconciled_accounts: Collection[str]) -> list[ConfigSwitchResult]:
        """Check all ``switch_wait`` strategies and complete any whose old-scope cleanup has finished."""
        if self.db.safe_mode:
            return []
        results: list[ConfigSwitchResult] = []
        for sid, snap in list(self._gen.strategies.items()):
            if snap.desired.action == "switch_wait":
                try:
                    res = self.try_complete_config_switch(sid, reconciled_accounts=reconciled_accounts)
                    if res is not None:
                        results.append(res)
                except Exception:
                    log.exception("config switch completion check failed for %s", sid)
        return results

    # Resource 3: Strategy limits (CAS on strategy_limits.version)

    def update_limits(
        self,
        sid: str,
        *,
        max_daily_buy_notional_e4: int | None,
        max_open_orders: int | None,
        max_consecutive_rejects: int | None,
        expected_limits_version: int,
        actor: str,
        request_id: str | None = None,
    ) -> StrategyLimitsSnapshot:
        """Update per-strategy limits immediately (CAS on ``strategy_limits.version``)."""
        self._require_writable()
        for name, val in (
            ("max_daily_buy_notional_e4", max_daily_buy_notional_e4),
            ("max_open_orders", max_open_orders),
            ("max_consecutive_rejects", max_consecutive_rejects),
        ):
            if val is not None and val < 1:
                raise GatewayError(E_INVALID_PARAM, f"{name} must be >= 1 or null", data={"field": name})
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE strategy_limits "
                "SET max_daily_buy_notional_e4 = ?, max_open_orders = ?, max_consecutive_rejects = ?, "
                "version = version + 1, actor = ?, updated_us = ? "
                "WHERE sid = ? AND version = ?",
                (
                    max_daily_buy_notional_e4,
                    max_open_orders,
                    max_consecutive_rejects,
                    actor,
                    now_us,
                    sid,
                    expected_limits_version,
                ),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale strategy limits version",
                    data={"reason": "stale_rev", "resource": "strategy_limits"},
                )
            if self._on_limits_updated_in_uow is not None:
                self._on_limits_updated_in_uow(uow, sid, max_consecutive_rejects)
            if request_id is not None:
                lim_p = {
                    "sid": sid,
                    "max_daily_buy_notional_e4": max_daily_buy_notional_e4,
                    "max_open_orders": max_open_orders,
                    "max_consecutive_rejects": max_consecutive_rejects,
                }
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="update_limits",
                    params=lim_p,
                    result={**lim_p, "version": expected_limits_version + 1},
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return self._gen.strategies[sid].limits

    # Resource 4: Strategy auto_restore (CAS on strategy_configs.auto_restore_version)

    def update_auto_restore(
        self,
        sid: str,
        *,
        auto_restore: bool,
        expected_auto_restore_version: int,
        request_id: str | None = None,
        actor: str = "system",
    ) -> int:
        """Toggle ``auto_restore`` (CAS on ``auto_restore_version``); returns new version."""
        self._require_writable()
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE strategy_configs "
                "SET auto_restore = ?, auto_restore_version = auto_restore_version + 1, updated_us = ? "
                "WHERE sid = ? AND auto_restore_version = ?",
                (1 if auto_restore else 0, now_us, sid, expected_auto_restore_version),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale auto_restore version",
                    data={"reason": "stale_rev", "resource": "auto_restore"},
                )
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="update_auto_restore",
                    params={"sid": sid, "auto_restore": auto_restore},
                    result={
                        "sid": sid,
                        "auto_restore": auto_restore,
                        "auto_restore_version": expected_auto_restore_version + 1,
                    },
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return self._gen.strategies[sid].auto_restore_version

    # Resource 5: External strategy credentials (CAS on strategy_credentials.version)

    def issue_credential(
        self,
        sid: str,
        *,
        expected_credential_version: int | None,
        actor: str,
        secret: str | None = None,
    ) -> tuple[str, int]:
        """Issue or rotate external strategy credential; stores only derived key K and returns plaintext once (§9.6).

        Pass ``expected_credential_version=None`` for initial issuance (no existing row), or the current
        ``version`` for rotation / re-issuance after revocation.
        """
        self._require_writable()
        # §9.6: refuse issuing external credentials if POSIX 0600 file perms cannot be enforced.
        try:
            tighten_db_files(self.db.path, strict=True)
        except ConfigError as exc:
            raise GatewayError(E_INVALID_PARAM, str(exc)) from None

        plaintext = secret if secret is not None else secrets.token_urlsafe(48)
        kb = derive_key(plaintext)
        host_k_map = self._host_principal_k_map()
        if kb in host_k_map:
            raise GatewayError(E_CONFLICT, "generated/supplied credential conflicts with host principal")
        if self._on_secret_keys is not None:
            self._on_secret_keys((plaintext, *derived_key_text_forms(kb)))

        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            s_row = uow.execute("SELECT state FROM strategy_configs WHERE sid = ?", (sid,)).fetchone()
            if s_row is None:
                raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
            if str(s_row["state"]) != "ACTIVE":
                raise GatewayError(E_CONFLICT, f"cannot issue credential for archived strategy {sid}")
            dup_k = uow.execute(
                "SELECT sid FROM strategy_credentials WHERE key_hex = ? AND sid <> ?",
                (kb.hex(), sid),
            ).fetchone()
            if dup_k is not None:
                raise GatewayError(E_CONFLICT, "credential key conflicts with another strategy")

            existing = uow.execute(
                "SELECT version FROM strategy_credentials WHERE sid = ?", (sid,)
            ).fetchone()
            if existing is None:
                if expected_credential_version is not None and expected_credential_version != 0:
                    raise GatewayError(
                        E_CONFLICT,
                        "stale credential version",
                        data={"reason": "stale_rev", "resource": "strategy_credentials"},
                    )
                uow.execute(
                    "INSERT INTO strategy_credentials(sid, state, key_hex, version, actor, updated_us) "
                    "VALUES(?, 'ACTIVE', ?, 1, ?, ?)",
                    (sid, kb.hex(), actor, now_us),
                )
                new_ver = 1
            else:
                if expected_credential_version is None:
                    raise GatewayError(
                        E_CONFLICT,
                        "credential already exists; pass expected_credential_version",
                        data={"reason": "stale_rev", "resource": "strategy_credentials"},
                    )
                cur = uow.execute(
                    "UPDATE strategy_credentials "
                    "SET state = 'ACTIVE', key_hex = ?, version = version + 1, actor = ?, updated_us = ? "
                    "WHERE sid = ? AND version = ?",
                    (kb.hex(), actor, now_us, sid, expected_credential_version),
                )
                if cur.rowcount != 1:
                    raise GatewayError(
                        E_CONFLICT,
                        "stale credential version",
                        data={"reason": "stale_rev", "resource": "strategy_credentials"},
                    )
                new_ver = expected_credential_version + 1
            self.stage_publish(uow)
        return plaintext, new_ver

    def revoke_credential(
        self,
        sid: str,
        *,
        expected_credential_version: int,
        actor: str,
        request_id: str | None = None,
    ) -> int:
        """Revoke external credential (keeps row to preserve monotonically increasing version, §3.3)."""
        self._require_writable()
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE strategy_credentials "
                "SET state = 'REVOKED', key_hex = NULL, version = version + 1, actor = ?, updated_us = ? "
                "WHERE sid = ? AND version = ?",
                (actor, now_us, sid, expected_credential_version),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale credential version",
                    data={"reason": "stale_rev", "resource": "strategy_credentials"},
                )
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="revoke_credential",
                    params={"sid": sid, "expected_credential_version": expected_credential_version},
                    result={"sid": sid, "state": "REVOKED", "credential_version": expected_credential_version + 1},
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return expected_credential_version + 1

    # Resource 6: Allocation config & fee schedules (CAS on alloc_accounts.config_rev / account_fee_revs.rev)

    def _upsert_fee_schedule_in_uow(
        self,
        uow: UnitOfWork,
        *,
        commission_ppm: int,
        min_commission_e4: int,
        stamp_duty_ppm: int,
        transfer_fee_ppm: int,
        name: str | None = None,
        now_us: int,
    ) -> tuple[int, str | None, dict[str, int]]:
        validate_fee_params(
            commission_ppm=commission_ppm,
            min_commission_e4=min_commission_e4,
            stamp_duty_ppm=stamp_duty_ppm,
            transfer_fee_ppm=transfer_fee_ppm,
        )
        clean_name = name.strip() if isinstance(name, str) else None
        if clean_name == "":
            clean_name = None
        if clean_name is not None and len(clean_name) > 64:
            raise GatewayError(E_INVALID_PARAM, "fee schedule name must be <= 64 characters")
        fs_proto = FeeSchedule(0, commission_ppm, min_commission_e4, stamp_duty_ppm, transfer_fee_ppm, clean_name)
        pjson = fs_proto.params_json()
        pdict = fs_proto.params_dict()
        row = uow.execute(
            "SELECT fee_ver, name FROM alloc_fee_schedules WHERE params_json = ?", (pjson,)
        ).fetchone()
        if row is not None:
            fv = int(row["fee_ver"])
            stored_name = str(row["name"]) if row["name"] is not None else None
        else:
            cur = uow.execute(
                "INSERT INTO alloc_fee_schedules(params_json, name, created_us) VALUES(?, ?, ?)",
                (pjson, clean_name, now_us),
            )
            assert cur.lastrowid is not None
            fv = int(cur.lastrowid)
            stored_name = clean_name
        return fv, stored_name, pdict

    def get_or_create_fee_schedule(
        self,
        *,
        commission_ppm: int = 250,
        min_commission_e4: int = 50_000,
        stamp_duty_ppm: int = 500,
        transfer_fee_ppm: int = 10,
        name: str | None = None,
        request_id: str | None = None,
        actor: str = "system",
    ) -> FeeSchedule:
        """Return existing or newly inserted immutable ``FeeSchedule`` (append-only, never replaces)."""
        self._require_writable()
        clean_name = name.strip() if isinstance(name, str) else None
        if clean_name == "":
            clean_name = None
        # N5: exclude 'schema' metadata from alloc_requests digest so create_fee_schedule_web retries replay cleanly!
        req_params: dict[str, Any] = {
            "commission_ppm": commission_ppm,
            "min_commission_e4": min_commission_e4,
            "stamp_duty_ppm": stamp_duty_ppm,
            "transfer_fee_ppm": transfer_fee_ppm,
        }
        if clean_name is not None:
            req_params["name"] = clean_name
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            fv, stored_name, pdict = self._upsert_fee_schedule_in_uow(
                uow,
                commission_ppm=commission_ppm,
                min_commission_e4=min_commission_e4,
                stamp_duty_ppm=stamp_duty_ppm,
                transfer_fee_ppm=transfer_fee_ppm,
                name=clean_name,
                now_us=now_us,
            )
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="create_fee_schedule",
                    params=req_params,
                    result={"fee_ver": fv, "name": stored_name, "params": pdict},
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return FeeSchedule(fv, commission_ppm, min_commission_e4, stamp_duty_ppm, transfer_fee_ppm, stored_name)

    def update_account_fees(
        self,
        account_id: str,
        *,
        tiers: Mapping[str, Any],
        expected_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
    ) -> AccountFeeSnapshot:
        """Append a new 3-tier ``account_fee_revs`` revision with CAS on ``MAX(rev)``."""
        self._require_writable()
        if not isinstance(expected_rev, int) or isinstance(expected_rev, bool) or expected_rev < 0:
            raise GatewayError(
                E_INVALID_PARAM, "expected_rev must be a non-negative integer", data={"field": "expected_rev"}
            )
        cfg_acc = self.config.accounts.get(account_id)
        if cfg_acc is None:
            raise GatewayError(E_NOT_FOUND, f"unknown logical account: {account_id}")
        if cfg_acc.account_type not in ("STOCK", "CREDIT"):
            raise GatewayError(
                E_INVALID_PARAM, f"account {account_id} has unsupported type {cfg_acc.account_type}"
            )
        norm = normalize_fee_tiers(tiers)
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            row = uow.execute(
                "SELECT MAX(rev) FROM account_fee_revs WHERE account_id = ?", (account_id,)
            ).fetchone()
            current_rev = int(row[0]) if (row is not None and row[0] is not None) else 0
            if current_rev != expected_rev:
                raise GatewayError(
                    E_CONFLICT,
                    "stale account fee revision",
                    data={"reason": "stale_rev", "resource": "account_fees", "current_rev": current_rev},
                )
            stock_fv, _, _ = self._upsert_fee_schedule_in_uow(
                uow,
                commission_ppm=norm["stock"].commission_ppm,
                min_commission_e4=norm["stock"].min_commission_e4,
                stamp_duty_ppm=norm["stock"].stamp_duty_ppm,
                transfer_fee_ppm=norm["stock"].transfer_fee_ppm,
                now_us=now_us,
            )
            fund_fv, _, _ = self._upsert_fee_schedule_in_uow(
                uow,
                commission_ppm=norm["fund"].commission_ppm,
                min_commission_e4=norm["fund"].min_commission_e4,
                stamp_duty_ppm=norm["fund"].stamp_duty_ppm,
                transfer_fee_ppm=norm["fund"].transfer_fee_ppm,
                now_us=now_us,
            )
            bond_fv, _, _ = self._upsert_fee_schedule_in_uow(
                uow,
                commission_ppm=norm["bond"].commission_ppm,
                min_commission_e4=norm["bond"].min_commission_e4,
                stamp_duty_ppm=norm["bond"].stamp_duty_ppm,
                transfer_fee_ppm=norm["bond"].transfer_fee_ppm,
                now_us=now_us,
            )
            new_rev = current_rev + 1
            uow.execute(
                "INSERT INTO account_fee_revs("
                "account_id, rev, agent_id, broker_account_id, account_type, "
                "stock_fee_ver, fund_fee_ver, bond_fee_ver, source, request_id, actor, note, created_us) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?, 'OPERATOR', ?, ?, ?, ?)",
                (
                    account_id,
                    new_rev,
                    cfg_acc.agent_id,
                    cfg_acc.broker_account_id,
                    cfg_acc.account_type,
                    stock_fv,
                    fund_fv,
                    bond_fv,
                    request_id,
                    actor,
                    note,
                    now_us,
                ),
            )
            req_tiers = {k: norm[k].to_dict() for k in _REQUIRED_TIER_KEYS}
            result_dict: dict[str, Any] = {
                "account_id": account_id,
                "account_type": cfg_acc.account_type,
                "configured": True,
                "rev": new_rev,
                "source": "OPERATOR",
                "tiers": {
                    "stock": {"fee_ver": stock_fv, **req_tiers["stock"]},
                    "fund": {"fee_ver": fund_fv, **req_tiers["fund"]},
                    "bond": {"fee_ver": bond_fv, **req_tiers["bond"]},
                },
                "actor": actor,
                "note": note,
                "created_us": now_us,
            }
            self.record_alloc_request_in_uow(
                uow,
                request_id=request_id,
                op="update_account_fees",
                params={
                    "account_id": account_id,
                    "expected_rev": expected_rev,
                    "tiers": req_tiers,
                },
                result=result_dict,
                actor=actor,
                now_us=now_us,
            )
            self.stage_publish(uow)
        return self._gen.account_fees[account_id]

    def update_alloc_config(
        self,
        account_id: str,
        alloc_cfg: AllocConfig,
        *,
        fee_ver: int | None = None,
        expected_alloc_config_rev: int,
        request_id: str,
        actor: str,
        note: str | None = None,
    ) -> int:
        """Append a new ``alloc_config_revs`` entry and advance ``alloc_accounts.config_rev`` (CAS)."""
        self._require_writable()
        validate_alloc_config(alloc_cfg)
        now_us = self.clock.now_us()
        new_rev = expected_alloc_config_rev + 1
        with UnitOfWork(self.db) as uow:
            if fee_ver is not None:
                fv_row = uow.execute(
                    "SELECT 1 FROM alloc_fee_schedules WHERE fee_ver = ?", (fee_ver,)
                ).fetchone()
                if fv_row is None:
                    raise GatewayError(E_NOT_FOUND, f"dangling fee_ver={fee_ver}")
            aa_row = uow.execute(
                "SELECT agent_id, broker_account_id, account_type, config_rev "
                "FROM alloc_accounts WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if aa_row is None or int(aa_row["config_rev"]) != expected_alloc_config_rev:
                raise GatewayError(
                    E_CONFLICT,
                    "stale alloc config revision",
                    data={"reason": "stale_rev", "resource": "alloc_config"},
                )
            fee_row = uow.execute(
                "SELECT agent_id, broker_account_id, account_type, stock_fee_ver "
                "FROM account_fee_revs WHERE account_id = ? ORDER BY rev DESC LIMIT 1",
                (account_id,),
            ).fetchone()
            if fee_row is None or (
                str(fee_row["agent_id"]),
                str(fee_row["broker_account_id"]),
                str(fee_row["account_type"]),
            ) != (
                str(aa_row["agent_id"]),
                str(aa_row["broker_account_id"]),
                str(aa_row["account_type"]),
            ):
                raise GatewayError(
                    E_CONFLICT,
                    f"account {account_id} has no effective fee revision",
                    data={"reason": "missing_account_fees"},
                )
            audit_fee_ver = int(fee_row["stock_fee_ver"])
            if fee_ver is not None and fee_ver != audit_fee_ver:
                raise GatewayError(
                    E_CONFLICT,
                    "fee_ver is deprecated on update_alloc_config; use PUT /api/v1/accounts/{acc}/fees",
                    data={"reason": "fee_ver_deprecated"},
                )
            cur = uow.execute(
                "UPDATE alloc_accounts SET config_rev = config_rev + 1 "
                "WHERE account_id = ? AND config_rev = ?",
                (account_id, expected_alloc_config_rev),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale alloc config revision",
                    data={"reason": "stale_rev", "resource": "alloc_config"},
                )
            uow.execute(
                "INSERT INTO alloc_config_revs("
                "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
                "VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                (account_id, new_rev, audit_fee_ver, alloc_cfg.to_json(), request_id, actor, note, now_us),
            )
            req_params: dict[str, Any] = {
                "account_id": account_id,
                "alloc_cfg": alloc_cfg.to_dict(),
                "expected_alloc_config_rev": expected_alloc_config_rev,
            }
            if fee_ver is not None:
                req_params["fee_ver"] = fee_ver
            self.record_alloc_request_in_uow(
                uow,
                request_id=request_id,
                op="update_alloc_config",
                params=req_params,
                result={
                    "account_id": account_id,
                    "config_rev": new_rev,
                    "fee_ver": audit_fee_ver,
                    "config": alloc_cfg.to_dict(),
                },
                actor=actor,
                now_us=now_us,
            )
            self.stage_publish(uow)
        return new_rev

    # Resource 7: Shared account members & enable/disable (CAS on alloc_accounts.members_version)

    def _validate_owner_candidate_in_uow(self, uow: UnitOfWork, account_id: str, sid: str) -> None:
        """Shared validation for enable_allocation / add_alloc_owner / reactivate_alloc_owner (B1 R2 carry-over).

        Ensures the strategy exists, is ACTIVE, and if its published effective_rev authorizes trading
        ``account_id``, it satisfies ``cancel_on_disconnect``, ``takeover_required``, and ``duplicate_session=reject``.
        """
        if sid.lower().startswith(WORKBENCH_STRATEGY_PREFIX) or sid == "UNASSIGNED":
            raise GatewayError(E_INVALID_PARAM, f"owner {sid} cannot be added to shared account")
        s_row = uow.execute(
            "SELECT state, effective_rev FROM strategy_configs WHERE sid = ?", (sid,)
        ).fetchone()
        if s_row is None or str(s_row["state"]) != "ACTIVE":
            raise GatewayError(E_CONFLICT, f"owner {sid} does not exist or is archived")
        eff_rev = s_row["effective_rev"]
        if eff_rev is not None:
            r_row = uow.execute(
                "SELECT kind, config_json FROM strategy_config_revs WHERE sid = ? AND rev = ?",
                (sid, int(eff_rev)),
            ).fetchone()
            if r_row is not None:
                eff_cfg = StrategyRevConfig.from_json(
                    str(r_row["config_json"]), expected_kind=str(r_row["kind"])
                )
                if eff_cfg.can_trade and account_id in eff_cfg.allowed_accounts:
                    if not (
                        eff_cfg.cancel_on_disconnect
                        and eff_cfg.takeover_required
                        and eff_cfg.duplicate_session == "reject"
                    ):
                        raise GatewayError(
                            E_INVALID_PARAM,
                            f"tradable owner {sid} on shared account {account_id} requires "
                            "cancel_on_disconnect=true, takeover_required=true, duplicate_session=reject",
                        )

    def is_suspected_gateway_external_order(self, *, conflict: Any, remark: str | None) -> bool:
        """True if a ``broker_orders_external`` row is conflicted or parses as a Gateway broker_tag."""
        if int(conflict or 0) != 0:
            return True
        return parse_tag(remark, self.config.orders.broker_tag_prefix) is not None

    def list_open_manual_external_orders(self, account_id: str, account_day: str) -> list[dict[str, Any]]:
        """Return open manual external orders on/after ``account_day`` (excluding suspected lost Gateway orders)."""
        rows = self.db.conn.execute(
            "SELECT broker_order_id, symbol, remark, status, volume, traded_volume, op_name, conflict "
            "FROM broker_orders_external WHERE account_id = ? AND trading_day >= ? "
            "AND (status IS NULL OR status NOT IN (53, 54, 56, 57)) "
            "ORDER BY symbol ASC, broker_order_id ASC",
            (account_id, account_day),
        ).fetchall()
        return [
            dict(r)
            for r in rows
            if not self.is_suspected_gateway_external_order(conflict=r["conflict"], remark=r["remark"])
        ]

    def _count_blocking_orders(self, conn: Any, account_id: str, account_day: str) -> int:
        placeholders = ",".join("?" for _ in _TERMINAL_STATES)
        open_cnt = int(
            conn.execute(
                f"SELECT COUNT(*) FROM orders WHERE account_id = ? "
                f"AND (state NOT IN ({placeholders}) "
                f"OR (unproven_qty > 0 AND (fee_ver IS NOT NULL OR trading_day >= ?)))",
                (account_id, *_TERMINAL_STATES, account_day),
            ).fetchone()[0]
        )
        if open_cnt > 0:
            return open_cnt
        ext_rows = conn.execute(
            "SELECT conflict, remark FROM broker_orders_external WHERE account_id = ? AND trading_day >= ? "
            "AND (status IS NULL OR status NOT IN (53, 54, 56, 57))",
            (account_id, account_day),
        ).fetchall()
        return sum(
            1
            for r in ext_rows
            if self.is_suspected_gateway_external_order(conflict=r["conflict"], remark=r["remark"])
        )

    def _has_open_or_unproven_orders_in_uow(self, uow: UnitOfWork, account_id: str, account_day: str) -> bool:
        """True if ``account_id`` has blocking Gateway orders or suspected lost Gateway external orders (§2).

        Ordinary manual external orders in ``broker_orders_external`` are ignored so manual trading
        never blocks enabling a shared account, whereas conflicted rows (``conflict = 1``) or rows
        whose ``remark`` parses as a Gateway broker_tag still gate ``ENABLING`` until terminal or
        next trading day. Prior-day exclusive orders (``fee_ver IS NULL AND trading_day < account_day``)
        are ignored for ``unproven_qty`` since §4.2 does not carry them overnight (B4 R2 carry-over).
        """
        return self._count_blocking_orders(uow, account_id, account_day) > 0

    def has_open_or_unproven_orders(self, account_id: str, account_day: str) -> bool:
        """Read-only check mirroring ``_has_open_or_unproven_orders_in_uow`` without opening a write UoW."""
        return self._count_blocking_orders(self.db.conn, account_id, account_day) > 0

    def enable_allocation(
        self,
        account_id: str,
        *,
        owners: Iterable[str],
        alloc_cfg: AllocConfig,
        fee_ver: int | None = None,
        account_day: str,
        request_id: str,
        actor: str,
        note: str | None = None,
        state: AllocAccountState = "ACTIVE",
        member_inits: Iterable[Any] = (),
        phys_positions: Mapping[str, Any] | None = None,
    ) -> AllocAccountSnapshot:
        """Enable (or re-enable a ``DISABLED``) shared STOCK or CREDIT account in a single atomic UoW (v2).

        Optionally seeds per-member initial ``cash_e4`` and ``holdings`` (recording ``ADJUST`` journal rows so
        ``run_self_audit`` stays 100% consistent from Day 0).
        """
        self._require_writable()
        validate_alloc_config(alloc_cfg)
        cfg_acc = self.config.accounts.get(account_id)
        if cfg_acc is None:
            raise GatewayError(E_NOT_FOUND, f"unknown logical account: {account_id}")
        if cfg_acc.account_type not in ("STOCK", "CREDIT"):
            raise GatewayError(
                E_INVALID_PARAM, f"shared account {account_id} has unsupported type {cfg_acc.account_type}"
            )
        init_by_sid: dict[str, Any] = {}
        init_sids: list[str] = []
        for m in member_inits:
            sid_m = str(m.sid)
            if sid_m not in init_by_sid:
                init_sids.append(sid_m)
                init_by_sid[sid_m] = m
        owner_list = list(dict.fromkeys([*owners, *init_sids]))
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            if (
                fee_ver is not None
                and uow.execute("SELECT 1 FROM alloc_fee_schedules WHERE fee_ver = ?", (fee_ver,)).fetchone() is None
            ):
                raise GatewayError(E_NOT_FOUND, f"dangling fee_ver={fee_ver}")
            existing = uow.execute(
                "SELECT state, config_rev, members_version, agent_id, broker_account_id, account_type "
                "FROM alloc_accounts WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if existing is not None:
                if str(existing["state"]) != "DISABLED":
                    raise GatewayError(
                        E_CONFLICT,
                        f"account {account_id} already has an alloc_accounts record (state={existing['state']})",
                    )
                if (
                    str(existing["agent_id"]) != cfg_acc.agent_id
                    or str(existing["broker_account_id"]) != cfg_acc.broker_account_id
                    or str(existing["account_type"]) != cfg_acc.account_type
                ):
                    raise GatewayError(
                        E_CONFLICT,
                        f"physical identity mismatch for shared account {account_id}",
                    )
                nz_cash = uow.execute(
                    "SELECT owner FROM alloc_owners "
                    "WHERE account_id = ? AND (cash_e4 <> 0 OR fin_debt_e4 <> 0) LIMIT 1",
                    (account_id,),
                ).fetchone()
                if nz_cash is not None:
                    raise GatewayError(
                        E_CONFLICT, f"cannot re-enable {account_id}: owner {nz_cash[0]} has non-zero cash/debt"
                    )
                nz_pos = uow.execute(
                    "SELECT owner, symbol FROM alloc_pos WHERE account_id = ? "
                    "AND (total_qty <> 0 OR sellable_qty <> 0) LIMIT 1",
                    (account_id,),
                ).fetchone()
                if nz_pos is not None:
                    raise GatewayError(
                        E_CONFLICT,
                        f"cannot re-enable {account_id}: owner {nz_pos[0]} has non-zero position {nz_pos[1]}",
                    )

            for sid in owner_list:
                self._validate_owner_candidate_in_uow(uow, account_id, sid)

            fee_row = uow.execute(
                "SELECT rev, agent_id, broker_account_id, account_type, "
                "stock_fee_ver, fund_fee_ver, bond_fee_ver, source "
                "FROM account_fee_revs WHERE account_id = ? ORDER BY rev DESC LIMIT 1",
                (account_id,),
            ).fetchone()
            max_fee_rev = int(fee_row["rev"]) if fee_row is not None else 0
            has_effective_fee = fee_row is not None and (
                str(fee_row["agent_id"]) == cfg_acc.agent_id
                and str(fee_row["broker_account_id"]) == cfg_acc.broker_account_id
                and str(fee_row["account_type"]) == cfg_acc.account_type
            )
            if fee_ver is None:
                if has_effective_fee:
                    assert fee_row is not None
                    audit_fee_ver = int(fee_row["stock_fee_ver"])
                    eff_fee_rev = max_fee_rev
                    eff_fee_source = str(fee_row["source"])
                else:
                    s_def = DEFAULT_FEE_TIERS[FeeClass.STOCK]
                    f_def = DEFAULT_FEE_TIERS[FeeClass.FUND]
                    b_def = DEFAULT_FEE_TIERS[FeeClass.BOND]
                    s_fv, _, _ = self._upsert_fee_schedule_in_uow(
                        uow,
                        commission_ppm=s_def.commission_ppm,
                        min_commission_e4=s_def.min_commission_e4,
                        stamp_duty_ppm=s_def.stamp_duty_ppm,
                        transfer_fee_ppm=s_def.transfer_fee_ppm,
                        now_us=now_us,
                    )
                    f_fv, _, _ = self._upsert_fee_schedule_in_uow(
                        uow,
                        commission_ppm=f_def.commission_ppm,
                        min_commission_e4=f_def.min_commission_e4,
                        stamp_duty_ppm=f_def.stamp_duty_ppm,
                        transfer_fee_ppm=f_def.transfer_fee_ppm,
                        now_us=now_us,
                    )
                    b_fv, _, _ = self._upsert_fee_schedule_in_uow(
                        uow,
                        commission_ppm=b_def.commission_ppm,
                        min_commission_e4=b_def.min_commission_e4,
                        stamp_duty_ppm=b_def.stamp_duty_ppm,
                        transfer_fee_ppm=b_def.transfer_fee_ppm,
                        now_us=now_us,
                    )
                    eff_fee_rev = max_fee_rev + 1
                    eff_fee_source = "DEFAULT"
                    audit_fee_ver = s_fv
                    uow.execute(
                        "INSERT INTO account_fee_revs("
                        "account_id, rev, agent_id, broker_account_id, account_type, "
                        "stock_fee_ver, fund_fee_ver, bond_fee_ver, source, request_id, actor, note, created_us) "
                        "VALUES(?, ?, ?, ?, ?, ?, ?, ?, 'DEFAULT', ?, ?, ?, ?)",
                        (
                            account_id,
                            eff_fee_rev,
                            cfg_acc.agent_id,
                            cfg_acc.broker_account_id,
                            cfg_acc.account_type,
                            s_fv,
                            f_fv,
                            b_fv,
                            request_id,
                            actor,
                            note,
                            now_us,
                        ),
                    )
            else:
                if has_effective_fee:
                    assert fee_row is not None
                    cur_stock_fv = int(fee_row["stock_fee_ver"])
                    if fee_ver != cur_stock_fv:
                        raise GatewayError(
                            E_CONFLICT,
                            "fee_ver is deprecated when account fees are already configured; "
                            "use PUT /api/v1/accounts/{acc}/fees",
                            data={"reason": "fee_ver_deprecated"},
                        )
                    audit_fee_ver = cur_stock_fv
                    eff_fee_rev = max_fee_rev
                    eff_fee_source = str(fee_row["source"])
                else:
                    eff_fee_rev = max_fee_rev + 1
                    eff_fee_source = "LEGACY"
                    audit_fee_ver = fee_ver
                    uow.execute(
                        "INSERT INTO account_fee_revs("
                        "account_id, rev, agent_id, broker_account_id, account_type, "
                        "stock_fee_ver, fund_fee_ver, bond_fee_ver, source, request_id, actor, note, created_us) "
                        "VALUES(?, ?, ?, ?, ?, ?, ?, ?, 'LEGACY', ?, ?, ?, ?)",
                        (
                            account_id,
                            eff_fee_rev,
                            cfg_acc.agent_id,
                            cfg_acc.broker_account_id,
                            cfg_acc.account_type,
                            fee_ver,
                            fee_ver,
                            fee_ver,
                            request_id,
                            actor,
                            note,
                            now_us,
                        ),
                    )

            has_blockers = self._has_open_or_unproven_orders_in_uow(uow, account_id, account_day)
            target_state: AllocAccountState = "ENABLING" if (state == "ACTIVE" and has_blockers) else state

            # Snapshot pre-enable owner state in meta so cancel_enable_allocation restores prior trading rights!
            prev_meta_key = f"alloc_enable_prev:{account_id}"
            if target_state == "ENABLING":
                prev_owners = {
                    str(r["owner"]): [str(r["state"]), int(r["trade_suspended"])]
                    for r in uow.execute(
                        "SELECT owner, state, trade_suspended FROM alloc_owners WHERE account_id = ?",
                        (account_id,),
                    ).fetchall()
                }
                uow.execute(
                    "INSERT INTO meta(key, value) VALUES(?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                    (prev_meta_key, canonical_json(prev_owners)),
                )
            else:
                uow.execute("DELETE FROM meta WHERE key = ?", (prev_meta_key,))

            if existing is None:
                uow.execute(
                    "INSERT INTO alloc_accounts("
                    "account_id, agent_id, broker_account_id, account_type, state, config_rev, "
                    "members_version, account_day, last_post_us, enabled_us) "
                    "VALUES(?, ?, ?, ?, ?, 1, 1, ?, 0, ?)",
                    (
                        account_id,
                        cfg_acc.agent_id,
                        cfg_acc.broker_account_id,
                        cfg_acc.account_type,
                        target_state,
                        account_day,
                        now_us,
                    ),
                )
                uow.execute(
                    "INSERT INTO alloc_config_revs("
                    "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
                    "VALUES(?, 1, ?, ?, ?, ?, ?, ?)",
                    (account_id, audit_fee_ver, alloc_cfg.to_json(), request_id, actor, note, now_us),
                )
                for sid in owner_list:
                    uow.execute(
                        "INSERT INTO alloc_owners("
                        "account_id, owner, state, trade_suspended, cash_e4, version, updated_us) "
                        "VALUES(?, ?, 'ACTIVE', 0, 0, 0, ?)",
                        (account_id, sid, now_us),
                    )
            else:
                new_cfg_rev = int(existing["config_rev"]) + 1
                new_mv = int(existing["members_version"]) + 1
                uow.execute(
                    "INSERT INTO alloc_config_revs("
                    "account_id, rev, fee_ver, config_json, request_id, actor, note, created_us) "
                    "VALUES(?, ?, ?, ?, ?, ?, ?, ?)",
                    (account_id, new_cfg_rev, audit_fee_ver, alloc_cfg.to_json(), request_id, actor, note, now_us),
                )
                uow.execute(
                    "UPDATE alloc_accounts "
                    "SET state = ?, config_rev = ?, members_version = ?, account_day = ?, enabled_us = ? "
                    "WHERE account_id = ? AND state = 'DISABLED'",
                    (target_state, new_cfg_rev, new_mv, account_day, now_us, account_id),
                )
                for sid in owner_list:
                    existing_own = uow.execute(
                        "SELECT 1 FROM alloc_owners WHERE account_id = ? AND owner = ?",
                        (account_id, sid),
                    ).fetchone()
                    if existing_own is not None:
                        uow.execute(
                            "UPDATE alloc_owners SET state = 'ACTIVE', trade_suspended = 0, updated_us = ? "
                            "WHERE account_id = ? AND owner = ?",
                            (now_us, account_id, sid),
                        )
                    else:
                        uow.execute(
                            "INSERT INTO alloc_owners("
                            "account_id, owner, state, trade_suspended, cash_e4, version, updated_us) "
                            "VALUES(?, ?, 'ACTIVE', 0, 0, 0, ?)",
                            (account_id, sid, now_us),
                        )

            # Seed optional per-member initial cash & holdings via ADJUST journal rows (keeps self-audit 100% green)
            for sid in owner_list:
                m_init = init_by_sid.get(sid)
                if m_init is None:
                    continue
                init_cash = int(m_init.cash_e4)
                if init_cash > 0:
                    uow.execute(
                        "UPDATE alloc_owners SET cash_e4 = cash_e4 + ?, version = version + 1, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (init_cash, now_us, account_id, sid),
                    )
                    uow.execute(
                        "INSERT INTO alloc_journal("
                        "account_id, owner, trading_day, kind, symbol, cash_delta_e4, "
                        "request_id, actor, note, ts_us) "
                        "VALUES(?, ?, ?, 'ADJUST', NULL, ?, ?, ?, ?, ?)",
                        (account_id, sid, account_day, init_cash, request_id, actor, note or "initial_enable", now_us),
                    )
                for h in m_init.holdings:
                    sym = str(h.symbol).strip().upper()
                    hq = int(h.qty)
                    hs = int(h.sellable_qty)
                    if hq <= 0:
                        continue
                    h_cost = h.cost_e4
                    if h_cost is None and phys_positions is not None and sym in phys_positions:
                        cp = getattr(phys_positions[sym], "cost_price_e4", None)
                        h_cost = (int(cp) * hq) if (isinstance(cp, int) and cp >= 0) else 0
                    eff_cost = int(h_cost) if h_cost is not None else 0
                    uow.execute(
                        "INSERT INTO alloc_pos("
                        "account_id, owner, symbol, total_qty, sellable_qty, cost_e4, pos_epoch, updated_us) "
                        "VALUES(?, ?, ?, ?, ?, ?, 0, ?) "
                        "ON CONFLICT(account_id, owner, symbol) DO UPDATE SET "
                        "total_qty = total_qty + excluded.total_qty, "
                        "sellable_qty = sellable_qty + excluded.sellable_qty, "
                        "cost_e4 = cost_e4 + excluded.cost_e4, updated_us = excluded.updated_us",
                        (account_id, sid, sym, hq, hs, eff_cost, now_us),
                    )
                    uow.execute(
                        "INSERT INTO alloc_journal("
                        "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                        "request_id, actor, note, ts_us) "
                        "VALUES(?, ?, ?, 'ADJUST', ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            account_id,
                            sid,
                            account_day,
                            sym,
                            hq,
                            hs,
                            eff_cost,
                            request_id,
                            actor,
                            note or "initial_enable",
                            now_us,
                        ),
                    )
                    uow.execute(
                        "UPDATE alloc_owners SET version = version + 1, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (now_us, account_id, sid),
                    )

            final_cfg_rev = 1 if existing is None else int(existing["config_rev"]) + 1
            final_mv = 1 if existing is None else int(existing["members_version"]) + 1
            en_req_params: dict[str, Any] = {
                "account_id": account_id,
                "owners": owner_list,
                "config": alloc_cfg.to_dict(),
                "account_day": account_day,
            }
            if fee_ver is not None:
                en_req_params["fee_ver"] = fee_ver
            self.record_alloc_request_in_uow(
                uow,
                request_id=request_id,
                op="alloc_enable",
                params=en_req_params,
                result={
                    "account_id": account_id,
                    "account_type": cfg_acc.account_type,
                    "state": target_state,
                    "config_rev": final_cfg_rev,
                    "members_version": final_mv,
                    "fee_ver": audit_fee_ver,
                    "fees": {"rev": eff_fee_rev, "source": eff_fee_source},
                },
                actor=actor,
                now_us=now_us,
            )
            self.stage_publish(uow)
        return self._gen.alloc_accounts[account_id]

    def complete_enable_allocation(
        self,
        account_id: str,
        *,
        expected_members_version: int,
    ) -> AllocAccountSnapshot:
        """Advance an ``ENABLING`` shared account to ``ACTIVE`` once all pre-share open/unproven orders drain (§2)."""
        self._require_writable()
        with UnitOfWork(self.db) as uow:
            row = uow.execute(
                "SELECT state, account_day FROM alloc_accounts WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if row is None:
                raise GatewayError(E_NOT_FOUND, f"shared account {account_id} not found")
            if str(row["state"]) != "ENABLING":
                raise GatewayError(E_CONFLICT, f"account {account_id} is not ENABLING (state={row['state']})")
            effective_day = max(str(row["account_day"]), self.clock.trading_day())
            if self._has_open_or_unproven_orders_in_uow(uow, account_id, effective_day):
                raise GatewayError(
                    E_CONFLICT,
                    f"account {account_id} still has open or unproven pre-share orders",
                    data={"reason": "open_orders_exist"},
                )
            cur = uow.execute(
                "UPDATE alloc_accounts SET state = 'ACTIVE', members_version = members_version + 1 "
                "WHERE account_id = ? AND state = 'ENABLING' AND members_version = ?",
                (account_id, expected_members_version),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale alloc members version",
                    data={"reason": "stale_rev", "resource": "alloc_members"},
                )
            uow.execute("DELETE FROM meta WHERE key = ?", (f"alloc_enable_prev:{account_id}",))
            self.stage_publish(uow)
        return self._gen.alloc_accounts[account_id]

    def cancel_enable_allocation(
        self,
        account_id: str,
        *,
        expected_members_version: int,
        request_id: str | None = None,
        actor: str = "system",
    ) -> AllocAccountSnapshot:
        """Cancel an ``ENABLING`` shared account transition back to ``DISABLED`` restoring pre-enable trading state."""
        self._require_writable()
        now_us = self.clock.now_us()
        prev_meta_key = f"alloc_enable_prev:{account_id}"
        with UnitOfWork(self.db) as uow:
            row = uow.execute(
                "SELECT state FROM alloc_accounts WHERE account_id = ?",
                (account_id,),
            ).fetchone()
            if row is None:
                raise GatewayError(E_NOT_FOUND, f"shared account {account_id} not found")
            if str(row["state"]) != "ENABLING":
                raise GatewayError(E_CONFLICT, f"account {account_id} is not ENABLING (state={row['state']})")
            cur = uow.execute(
                "UPDATE alloc_accounts SET state = 'DISABLED', members_version = members_version + 1 "
                "WHERE account_id = ? AND state = 'ENABLING' AND members_version = ?",
                (account_id, expected_members_version),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale alloc members version",
                    data={"reason": "stale_rev", "resource": "alloc_members"},
                )
            meta_row = uow.execute("SELECT value FROM meta WHERE key = ?", (prev_meta_key,)).fetchone()
            prev_owners: dict[str, list[Any]] = {}
            if meta_row is not None:
                parsed = json.loads(str(meta_row[0]))
                if isinstance(parsed, dict):
                    prev_owners = parsed
                uow.execute("DELETE FROM meta WHERE key = ?", (prev_meta_key,))
            # Restore each owner's pre-enable trading state (never trap pre-enable traders as suspended!)
            own_rows = uow.execute(
                "SELECT owner FROM alloc_owners WHERE account_id = ?", (account_id,)
            ).fetchall()
            for orow in own_rows:
                owner = str(orow["owner"])
                if owner in prev_owners:
                    prev_state = str(prev_owners[owner][0])
                    prev_susp = int(prev_owners[owner][1])
                    # When returning to DISABLED, owner row state stays RETIRED with restored trade_suspended flag
                    uow.execute(
                        "UPDATE alloc_owners SET state = ?, trade_suspended = ?, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        ("RETIRED" if prev_state != "RETIRED" else prev_state, prev_susp, now_us, account_id, owner),
                    )
                else:
                    # Newly added during cancelled ENABLING: keep non-shared pre-enable trading allowed (suspended=0)
                    uow.execute(
                        "UPDATE alloc_owners SET state = 'RETIRED', trade_suspended = 0, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (now_us, account_id, owner),
                    )
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="alloc_cancel_enable",
                    params={"account_id": account_id, "expected_members_version": expected_members_version},
                    result={
                        "account_id": account_id,
                        "state": "DISABLED",
                        "members_version": expected_members_version + 1,
                    },
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return self._gen.alloc_accounts[account_id]

    def add_alloc_owner(
        self,
        account_id: str,
        sid: str,
        *,
        expected_members_version: int,
        request_id: str | None = None,
        actor: str = "system",
    ) -> int:
        """Add an ACTIVE owner to a shared account (CAS on ``alloc_accounts.members_version``)."""
        self._require_writable()
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            self._validate_owner_candidate_in_uow(uow, account_id, sid)
            cur = uow.execute(
                "UPDATE alloc_accounts SET members_version = members_version + 1 "
                "WHERE account_id = ? AND members_version = ?",
                (account_id, expected_members_version),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale alloc members version",
                    data={"reason": "stale_rev", "resource": "alloc_members"},
                )
            if (
                uow.execute(
                    "SELECT 1 FROM alloc_owners WHERE account_id = ? AND owner = ?", (account_id, sid)
                ).fetchone()
                is not None
            ):
                raise GatewayError(E_CONFLICT, f"strategy {sid} is already an owner of {account_id}")
            uow.execute(
                "INSERT INTO alloc_owners("
                "account_id, owner, state, trade_suspended, cash_e4, version, updated_us) "
                "VALUES(?, ?, 'ACTIVE', 0, 0, 0, ?)",
                (account_id, sid, now_us),
            )
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="alloc_add_owner",
                    params={"account_id": account_id, "sid": sid, "expected_members_version": expected_members_version},
                    result={
                        "account_id": account_id,
                        "sid": sid,
                        "state": "ACTIVE",
                        "members_version": expected_members_version + 1,
                    },
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return expected_members_version + 1

    # Owner exit: reclaim the remaining non-negative balance to UNASSIGNED and retire (retire / archive)

    def _load_owner_exits(
        self, conn: Any, sid: str, *, state: str = "ACTIVE", account_id: str | None = None
    ) -> list[OwnerExitState]:
        sql = (
            "SELECT o.account_id, a.account_type, a.state AS account_state, a.account_day, a.members_version, "
            "o.version, o.cash_e4, o.fin_debt_e4 "
            "FROM alloc_owners o JOIN alloc_accounts a ON a.account_id = o.account_id "
            "WHERE o.owner = ? AND o.state = ?"
        )
        args: list[Any] = [sid, state]
        if account_id is not None:
            sql += " AND o.account_id = ?"
            args.append(account_id)
        out: list[OwnerExitState] = []
        for r in conn.execute(sql + " ORDER BY o.account_id ASC", tuple(args)).fetchall():
            acc = str(r["account_id"])
            positions = tuple(
                OwnerExitPosition(
                    symbol=str(p["symbol"]),
                    total_qty=int(p["total_qty"]),
                    sellable_qty=int(p["sellable_qty"]),
                    cost_e4=int(p["cost_e4"]),
                )
                for p in conn.execute(
                    "SELECT symbol, total_qty, sellable_qty, cost_e4 FROM alloc_pos "
                    "WHERE account_id = ? AND owner = ? "
                    "AND (total_qty <> 0 OR sellable_qty <> 0 OR cost_e4 <> 0) ORDER BY symbol ASC",
                    (acc, sid),
                ).fetchall()
            )
            out.append(
                OwnerExitState(
                    account_id=acc,
                    account_type=str(r["account_type"]),
                    account_state=str(r["account_state"]),
                    account_day=str(r["account_day"]),
                    members_version=int(r["members_version"]),
                    owner_version=int(r["version"]),
                    cash_e4=int(r["cash_e4"]),
                    fin_debt_e4=int(r["fin_debt_e4"]),
                    positions=positions,
                )
            )
        return out

    def _exit_order_blockers(self, conn: Any, sid: str, account_id: str | None = None) -> list[dict[str, Any]]:
        """Open or unproven orders of ``sid`` that must settle before its owner rows may be closed.

        Prior-day exclusive orders (``fee_ver IS NULL``) never post to an allocation ledger and are no longer
        loaded into the OMS, so their leftover ``unproven_qty`` does not block.
        """
        ph = ",".join("?" for _ in _TERMINAL_STATES)
        sql = (
            f"SELECT account_id, SUM(state NOT IN ({ph})) AS open_cnt, "
            f"SUM(state IN ({ph}) AND unproven_qty > 0 AND fee_ver IS NOT NULL) AS settle_cnt, "
            f"SUM(state IN ({ph}) AND unproven_qty > 0 AND fee_ver IS NULL AND trading_day >= ?) AS recon_cnt "
            "FROM orders WHERE strategy_id = ?"
        )
        args: list[Any] = [*_TERMINAL_STATES, *_TERMINAL_STATES, *_TERMINAL_STATES, self.clock.trading_day(), sid]
        if account_id is not None:
            sql += " AND account_id = ?"
            args.append(account_id)
        out: list[dict[str, Any]] = []
        for r in conn.execute(sql + " GROUP BY account_id ORDER BY account_id ASC", tuple(args)).fetchall():
            acc = str(r["account_id"])
            if int(r["open_cnt"]) > 0:
                out.append({"code": "open_orders", "account_id": acc, "count": int(r["open_cnt"])})
            for col, can_settle in (("settle_cnt", True), ("recon_cnt", False)):
                if int(r[col]) > 0:
                    out.append(
                        {
                            "code": "unproven_orders",
                            "account_id": acc,
                            "count": int(r[col]),
                            "can_settle": can_settle,
                        }
                    )
        return out

    def _exit_blockers(
        self, conn: Any, sid: str, exits: Iterable[OwnerExitState], account_id: str | None = None
    ) -> list[dict[str, Any]]:
        """Every DB-side reason refusing a reclaiming exit; shared by the preview and the commit."""
        out: list[dict[str, Any]] = []
        d_row = conn.execute("SELECT action, run_id FROM strategy_desired WHERE sid = ?", (sid,)).fetchone()
        if d_row is not None and (str(d_row["action"]) != "none" or d_row["run_id"] is not None):
            out.append({"code": "action_pending", "action": str(d_row["action"])})
        out.extend(self._exit_order_blockers(conn, sid, account_id))
        for st in exits:
            out.extend(st.blockers())
        return out

    def owner_exit_plan(self, sid: str, account_id: str | None = None) -> dict[str, Any]:
        """Read-only archive preview of ``sid``, or its retirement preview on ``account_id``."""
        conn = self.db.conn
        row = conn.execute(
            "SELECT c.display_name, c.state, d.action_rev, d.run_id FROM strategy_configs c "
            "LEFT JOIN strategy_desired d ON d.sid = c.sid WHERE c.sid = ?",
            (sid,),
        ).fetchone()
        if row is None:
            raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
        exits = self._load_owner_exits(conn, sid, account_id=account_id)
        if str(row["state"]) == "ARCHIVED":
            blockers: list[dict[str, Any]] = [{"code": "archived"}]
        else:
            blockers = self._exit_blockers(conn, sid, exits, account_id)
            if account_id is not None and not exits:
                blockers.append({"code": "not_active_owner", "account_id": account_id})
        residuals = (
            [
                st
                for st in self._load_owner_exits(conn, sid, state="RETIRED")
                if st.cash_e4 != 0 or st.fin_debt_e4 != 0 or st.positions
            ]
            if account_id is None
            else []
        )
        return {
            "sid": sid,
            "display_name": row["display_name"],
            "state": str(row["state"]),
            "action_rev": int(row["action_rev"]) if row["action_rev"] is not None else 0,
            "run_id": row["run_id"],
            "ok": not blockers,
            "blockers": blockers,
            "accounts": [st.to_dict() for st in exits],
            "residuals": [st.to_dict() for st in residuals],
        }

    def owner_exit_versions(self, sid: str, account_id: str | None = None) -> dict[str, int]:
        """Current ``alloc_owners.version`` of every ACTIVE ownership of ``sid`` (restore REDO guard)."""
        return {
            st.account_id: st.owner_version
            for st in self._load_owner_exits(self.db.conn, sid, account_id=account_id)
        }

    def _replay_alloc_request_in_uow(
        self, uow: UnitOfWork, *, request_id: str, op: str, params: Mapping[str, Any]
    ) -> dict[str, Any] | None:
        row = uow.execute(
            "SELECT op, params_sha256, result_json FROM alloc_requests WHERE request_id = ?", (request_id,)
        ).fetchone()
        if row is None:
            return None
        sha = hashlib.sha256(canonical_json(dict(params)).encode("utf-8")).hexdigest()
        if str(row["op"]) != op or str(row["params_sha256"]) != sha:
            raise GatewayError(
                E_CONFLICT,
                f"request_id {request_id!r} already used with different parameters",
                data={"reason": "request_id_reused", "request_id": request_id},
            )
        result: dict[str, Any] = json.loads(str(row["result_json"]))
        return result

    def _reclaim_and_retire_in_uow(
        self,
        uow: UnitOfWork,
        sid: str,
        st: OwnerExitState,
        *,
        request_id: str | None,
        actor: str,
        note: str,
        now_us: int,
    ) -> dict[str, Any]:
        """Move the whole balance of ``st`` back to UNASSIGNED and retire the owner; caller checked blockers.

        Journaled as TRANSFER so PnL treats it as an external outflow. Needs no physical snapshot: dropping a
        non-negative claim can only increase UNASSIGNED.
        """
        acc = st.account_id
        insert_sql = (
            "INSERT INTO alloc_journal("
            "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cash_delta_e4, cost_delta_e4, "
            "request_id, actor, note, ts_us) "
            "VALUES(?, ?, ?, 'TRANSFER', ?, ?, ?, ?, ?, ?, ?, ?, ?)"
        )
        if st.cash_e4 > 0:
            uow.execute(
                insert_sql,
                (acc, sid, st.account_day, None, 0, 0, -st.cash_e4, 0, request_id, actor, note, now_us),
            )
        for p in st.positions:
            uow.execute(
                insert_sql,
                (
                    acc,
                    sid,
                    st.account_day,
                    p.symbol,
                    -p.total_qty,
                    -p.sellable_qty,
                    0,
                    -p.cost_e4,
                    request_id,
                    actor,
                    note,
                    now_us,
                ),
            )
            uow.execute(
                "UPDATE alloc_pos SET total_qty = 0, sellable_qty = 0, cost_e4 = 0, "
                "pos_epoch = pos_epoch + ?, updated_us = ? WHERE account_id = ? AND owner = ? AND symbol = ?",
                (1 if p.total_qty > 0 else 0, now_us, acc, sid, p.symbol),
            )
        o_cur = uow.execute(
            "UPDATE alloc_owners SET cash_e4 = 0, state = 'RETIRED', trade_suspended = 1, "
            "version = version + 1, updated_us = ? "
            "WHERE account_id = ? AND owner = ? AND state = 'ACTIVE' AND version = ?",
            (now_us, acc, sid, st.owner_version),
        )
        if o_cur.rowcount != 1:
            raise GatewayError(
                E_CONFLICT, "stale alloc owner version", data={"reason": "stale_rev", "resource": "alloc_owner"}
            )
        a_cur = uow.execute(
            "UPDATE alloc_accounts SET members_version = members_version + 1 "
            "WHERE account_id = ? AND members_version = ?",
            (acc, st.members_version),
        )
        if a_cur.rowcount != 1:
            raise GatewayError(
                E_CONFLICT,
                "stale alloc members version",
                data={"reason": "stale_rev", "resource": "alloc_members"},
            )
        return {
            "account_id": acc,
            "members_version": st.members_version + 1,
            "cash_e4": st.cash_e4,
            "positions": [p.to_dict() for p in st.positions],
        }

    @staticmethod
    def _require_exit_versions(expected: Mapping[str, int], exits: Iterable[OwnerExitState]) -> None:
        actual = {st.account_id: st.owner_version for st in exits}
        if dict(expected) != actual:
            raise GatewayError(
                E_CONFLICT,
                "stale alloc owner version",
                data={
                    "reason": "stale_rev",
                    "resource": "alloc_owner",
                    "expected": dict(expected),
                    "actual": actual,
                },
            )

    @staticmethod
    def _require_no_exit_blockers(sid: str, blockers: list[dict[str, Any]]) -> None:
        if blockers:
            raise GatewayError(
                E_CONFLICT,
                f"strategy {sid} cannot exit: {', '.join(str(b['code']) for b in blockers)}",
                data={"reason": "exit_blocked", "blockers": blockers},
            )

    def retire_alloc_owner(
        self,
        account_id: str,
        sid: str,
        *,
        expected_members_version: int,
        request_id: str | None = None,
        actor: str = "system",
        reclaim_owner_version: int | None = None,
        audit: AuditHook | None = None,
    ) -> int:
        """Retire an ACTIVE owner (RETIRED + trade_suspended=1) and return the new ``members_version``.

        Without ``reclaim_owner_version`` the balance must already be zero; with it (CAS on
        ``alloc_owners.version``) the remaining non-negative balance returns to UNASSIGNED in the same UoW.
        """
        self._require_writable()
        reclaim = reclaim_owner_version is not None
        guard = {account_id: reclaim_owner_version} if reclaim_owner_version is not None else None
        validate_exit_request(request_id=request_id, reclaim_versions=guard, field_name="reclaim_owner_version")
        params = retire_request_params(
            account_id,
            sid,
            expected_members_version=expected_members_version,
            reclaim_owner_version=reclaim_owner_version,
        )
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            if request_id is not None:
                replay = self._replay_alloc_request_in_uow(
                    uow, request_id=request_id, op="alloc_retire_owner", params=params
                )
                if replay is not None:
                    return int(replay["members_version"])
            exits = self._load_owner_exits(uow, sid, account_id=account_id)
            if not exits:
                raise GatewayError(
                    E_CONFLICT,
                    f"owner {sid} is not an ACTIVE owner of {account_id}",
                    data={"reason": "not_active_owner", "account_id": account_id},
                )
            st = exits[0]
            if not reclaim:
                what: str | None = None
                if st.cash_e4 != 0:
                    what = "cash_e4"
                elif st.fin_debt_e4 != 0:
                    what = "fin_debt_e4"
                elif st.positions:
                    what = f"position in {st.positions[0].symbol}"
                if what is not None:
                    raise GatewayError(
                        E_CONFLICT,
                        f"cannot retire owner {sid} with non-zero {what}",
                        data={
                            "reason": "owner_not_empty",
                            "account_id": account_id,
                            "cash_e4": st.cash_e4,
                            "fin_debt_e4": st.fin_debt_e4,
                            "positions": [p.to_dict() for p in st.positions],
                        },
                    )
                cnt = sum(int(b["count"]) for b in self._exit_order_blockers(uow, sid, account_id))
                if cnt > 0:
                    raise GatewayError(E_CONFLICT, f"cannot retire owner {sid} with {cnt} open/unproven order(s)")
            if st.members_version != expected_members_version:
                raise GatewayError(
                    E_CONFLICT,
                    "stale alloc members version",
                    data={"reason": "stale_rev", "resource": "alloc_members"},
                )
            if guard is not None:
                self._require_exit_versions(guard, exits)
                self._require_no_exit_blockers(sid, self._exit_blockers(uow, sid, exits, account_id))
            reclaimed = self._reclaim_and_retire_in_uow(
                uow, sid, st, request_id=request_id, actor=actor, note="retire_reclaim", now_us=now_us
            )
            result: dict[str, Any] = {
                "account_id": account_id,
                "sid": sid,
                "state": "RETIRED",
                "members_version": reclaimed["members_version"],
            }
            if reclaim:
                result["reclaimed"] = reclaimed
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="alloc_retire_owner",
                    params=params,
                    result=result,
                    actor=actor,
                    now_us=now_us,
                )
            if audit is not None:
                audit(uow, result)
            self.stage_publish(uow)
        return expected_members_version + 1

    def reactivate_alloc_owner(
        self,
        account_id: str,
        sid: str,
        *,
        expected_members_version: int,
        request_id: str | None = None,
        actor: str = "system",
    ) -> int:
        """Explicitly reactivate a retired owner (or lift trade_suspended after account DISABLED, §2)."""
        self._require_writable()
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            a_row = uow.execute(
                "SELECT state FROM alloc_accounts WHERE account_id = ?", (account_id,)
            ).fetchone()
            if a_row is None:
                raise GatewayError(E_NOT_FOUND, f"shared account {account_id} not found")
            a_state = str(a_row["state"])
            if a_state == "ACTIVE":
                self._validate_owner_candidate_in_uow(uow, account_id, sid)
            else:
                s_row = uow.execute("SELECT state FROM strategy_configs WHERE sid = ?", (sid,)).fetchone()
                if s_row is None or str(s_row["state"]) != "ACTIVE":
                    raise GatewayError(E_CONFLICT, f"strategy {sid} not found or archived")
            cur = uow.execute(
                "UPDATE alloc_accounts SET members_version = members_version + 1 "
                "WHERE account_id = ? AND members_version = ?",
                (account_id, expected_members_version),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale alloc members version",
                    data={"reason": "stale_rev", "resource": "alloc_members"},
                )
            if a_state == "ACTIVE":
                oc = uow.execute(
                    "UPDATE alloc_owners SET state = 'ACTIVE', trade_suspended = 0, updated_us = ? "
                    "WHERE account_id = ? AND owner = ? AND state = 'RETIRED'",
                    (now_us, account_id, sid),
                )
            else:
                oc = uow.execute(
                    "UPDATE alloc_owners SET trade_suspended = 0, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (now_us, account_id, sid),
                )
            if oc.rowcount != 1:
                raise GatewayError(E_CONFLICT, f"owner {sid} cannot be reactivated on {account_id}")
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="alloc_reactivate_owner",
                    params={"account_id": account_id, "sid": sid, "expected_members_version": expected_members_version},
                    result={
                        "account_id": account_id,
                        "sid": sid,
                        "state": "ACTIVE",
                        "members_version": expected_members_version + 1,
                    },
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return expected_members_version + 1

    def disable_allocation(
        self,
        account_id: str,
        *,
        expected_members_version: int,
        confirm_traders: Iterable[str] = (),
        request_id: str | None = None,
        actor: str = "system",
    ) -> int:
        """Disable shared mode (all owners RETIRED, zero balance/unproven/freeze, exact confirm_traders, §2)."""
        self._require_writable()
        confirm_set = frozenset(confirm_traders)
        now_us = self.clock.now_us()
        placeholders = ",".join("?" for _ in _TERMINAL_STATES)
        with UnitOfWork(self.db) as uow:
            a_row = uow.execute(
                "SELECT state, account_day FROM alloc_accounts WHERE account_id = ?", (account_id,)
            ).fetchone()
            if a_row is None:
                raise GatewayError(E_NOT_FOUND, f"shared account {account_id} not found")
            if str(a_row["state"]) == "DISABLED":
                raise GatewayError(E_CONFLICT, f"account {account_id} is already DISABLED")
            acct_day = str(a_row["account_day"])

            open_cnt = int(
                uow.execute(
                    f"SELECT COUNT(*) FROM orders WHERE account_id = ? "
                    f"AND (state NOT IN ({placeholders}) OR unproven_qty > 0)",
                    (account_id, *_TERMINAL_STATES),
                ).fetchone()[0]
            )
            if open_cnt > 0:
                raise GatewayError(E_CONFLICT, f"account {account_id} has {open_cnt} open/unproven order(s)")

            # v2: disable anytime (zero non-terminal orders); retire remaining owners & zero virtual ledgers
            # via audited ADJUST journal entries so internal self-audit and future re-enable stay 100% consistent!
            for o_row in uow.execute(
                "SELECT owner, state, cash_e4, fin_debt_e4 FROM alloc_owners WHERE account_id = ?",
                (account_id,),
            ).fetchall():
                o_sid = str(o_row["owner"])
                o_cash = int(o_row["cash_e4"])
                o_debt = int(o_row["fin_debt_e4"])
                if o_cash != 0 or o_debt != 0:
                    uow.execute(
                        "UPDATE alloc_owners SET cash_e4 = 0, fin_debt_e4 = 0, version = version + 1, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (now_us, account_id, o_sid),
                    )
                    uow.execute(
                        "INSERT INTO alloc_journal("
                        "account_id, owner, trading_day, kind, symbol, cash_delta_e4, debt_delta_e4, "
                        "request_id, actor, note, ts_us) "
                        "VALUES(?, ?, ?, 'ADJUST', NULL, ?, ?, ?, ?, 'disable_clear', ?)",
                        (account_id, o_sid, acct_day, -o_cash, -o_debt, request_id, actor, now_us),
                    )
                if str(o_row["state"]) == "ACTIVE":
                    uow.execute(
                        "UPDATE alloc_owners SET state = 'RETIRED', trade_suspended = 1, updated_us = ? "
                        "WHERE account_id = ? AND owner = ?",
                        (now_us, account_id, o_sid),
                    )
            for p_row in uow.execute(
                "SELECT owner, symbol, total_qty, sellable_qty, cost_e4 FROM alloc_pos "
                "WHERE account_id = ? AND (total_qty <> 0 OR sellable_qty <> 0 OR cost_e4 <> 0)",
                (account_id,),
            ).fetchall():
                p_sid = str(p_row["owner"])
                p_sym = str(p_row["symbol"])
                p_tot = int(p_row["total_qty"])
                p_sell = int(p_row["sellable_qty"])
                p_cost = int(p_row["cost_e4"])
                uow.execute(
                    "UPDATE alloc_pos SET total_qty = 0, sellable_qty = 0, cost_e4 = 0, "
                    "pos_epoch = pos_epoch + ?, updated_us = ? "
                    "WHERE account_id = ? AND owner = ? AND symbol = ?",
                    (1 if p_tot > 0 else 0, now_us, account_id, p_sid, p_sym),
                )
                # Any ledger change must invalidate owner-version CAS taken by an earlier exit preview.
                uow.execute(
                    "UPDATE alloc_owners SET version = version + 1, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (now_us, account_id, p_sid),
                )
                uow.execute(
                    "INSERT INTO alloc_journal("
                    "account_id, owner, trading_day, kind, symbol, qty_delta, sellable_delta, cost_delta_e4, "
                    "request_id, actor, note, ts_us) "
                    "VALUES(?, ?, ?, 'ADJUST', ?, ?, ?, ?, ?, ?, 'disable_clear', ?)",
                    (account_id, p_sid, acct_day, p_sym, -p_tot, -p_sell, -p_cost, request_id, actor, now_us),
                )

            cur = uow.execute(
                "UPDATE alloc_accounts SET state = 'DISABLED', members_version = members_version + 1 "
                "WHERE account_id = ? AND members_version = ?",
                (account_id, expected_members_version),
            )
            if cur.rowcount != 1:
                raise GatewayError(
                    E_CONFLICT,
                    "stale alloc members version",
                    data={"reason": "stale_rev", "resource": "alloc_members"},
                )

            # Lift trade_suspended ONLY for former owners explicitly listed in confirm_traders!
            for sid in confirm_set:
                uow.execute(
                    "UPDATE alloc_owners SET trade_suspended = 0, updated_us = ? "
                    "WHERE account_id = ? AND owner = ?",
                    (now_us, account_id, sid),
                )

            # Compute post-disable T(account_id) and require exact match with confirm_traders (§2)!
            post_gen = self._build_generation(
                self.db.conn,
                raise_on_shared_mismatch=False,
                emit_invalid_alerts=False,
                strict_graph_error=True,
            )
            post_traders = post_gen.tradable_by_account.get(account_id, frozenset())
            if post_traders != confirm_set:
                raise GatewayError(
                    E_CONFLICT,
                    "post-disable tradable strategies differ from confirm_traders",
                    data={
                        "reason": "confirm_traders_mismatch",
                        "expected": sorted(confirm_set),
                        "actual": sorted(post_traders),
                    },
                )
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="alloc_disable",
                    params={
                        "account_id": account_id,
                        "expected_members_version": expected_members_version,
                        "confirm_traders": sorted(confirm_set),
                    },
                    result={
                        "account_id": account_id,
                        "state": "DISABLED",
                        "members_version": expected_members_version + 1,
                    },
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return expected_members_version + 1

    # Archive / Unarchive (§9.9)

    def archive_strategy(
        self,
        sid: str,
        *,
        expected_rev: int,
        expected_run_id: str | None,
        actor: str,
        request_id: str | None = None,
        reclaim_owner_versions: Mapping[str, int] | None = None,
        audit: AuditHook | None = None,
    ) -> StrategySnapshot:
        """Archive a stopped strategy with no open orders and no active action.

        Without ``reclaim_owner_versions`` any ACTIVE shared ownership is refused. With it (account -> expected
        ``alloc_owners.version``, covering exactly the ACTIVE ownerships) every balance returns to UNASSIGNED and
        every ownership retires in the same UoW.
        """
        self._require_writable()
        validate_exit_request(
            request_id=request_id, reclaim_versions=reclaim_owner_versions, field_name="reclaim_owner_versions"
        )
        params = archive_request_params(
            sid,
            expected_rev=expected_rev,
            expected_run_id=expected_run_id,
            reclaim_owner_versions=reclaim_owner_versions,
        )
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            if (
                request_id is not None
                and self._replay_alloc_request_in_uow(
                    uow, request_id=request_id, op="archive_strategy", params=params
                )
                is not None
            ):
                return self._gen.strategies[sid]
            s_row = uow.execute("SELECT state FROM strategy_configs WHERE sid = ?", (sid,)).fetchone()
            if s_row is None:
                raise GatewayError(E_NOT_FOUND, f"strategy {sid} not found")
            if str(s_row["state"]) == "ARCHIVED":
                raise GatewayError(E_CONFLICT, f"strategy {sid} is already archived", data={"reason": "archived"})
            d_row = uow.execute(
                "SELECT desired, action, action_rev, run_id FROM strategy_desired WHERE sid = ?", (sid,)
            ).fetchone()
            if d_row is None or int(d_row["action_rev"]) != expected_rev or d_row["run_id"] != expected_run_id:
                raise GatewayError(
                    E_CONFLICT,
                    "stale strategy action revision or run_id",
                    data={"reason": "stale_rev", "resource": "strategy_desired"},
                )
            exits = self._load_owner_exits(uow, sid)
            if reclaim_owner_versions is None:
                if str(d_row["action"]) != "none" or d_row["run_id"] is not None:
                    raise GatewayError(
                        E_CONFLICT, f"strategy {sid} must be stopped with no pending action before archive"
                    )
                cnt = sum(int(b["count"]) for b in self._exit_order_blockers(uow, sid))
                if cnt > 0:
                    raise GatewayError(E_CONFLICT, f"strategy {sid} still has {cnt} open/unproven order(s)")
                if exits:
                    raise GatewayError(
                        E_CONFLICT,
                        f"strategy {sid} is still an ACTIVE owner of shared account {exits[0].account_id}",
                        data={"reason": "active_shared_owner", "accounts": [st.account_id for st in exits]},
                    )
            else:
                self._require_exit_versions(reclaim_owner_versions, exits)
                self._require_no_exit_blockers(sid, self._exit_blockers(uow, sid, exits))
            # Retire before archiving: publish validation refuses an ACTIVE owner of an ARCHIVED strategy.
            reclaimed = [
                self._reclaim_and_retire_in_uow(
                    uow, sid, st, request_id=request_id, actor=actor, note="archive_reclaim", now_us=now_us
                )
                for st in exits
            ]

            uow.execute(
                "UPDATE strategy_configs SET state = 'ARCHIVED', auto_restore = 0, "
                "auto_restore_version = auto_restore_version + 1, updated_us = ? WHERE sid = ?",
                (now_us, sid),
            )
            uow.execute(
                "UPDATE strategy_desired SET desired = 'stopped', action = 'none', "
                "action_rev = action_rev + 1, target_rev = NULL, run_id = NULL, actor = ?, updated_us = ? "
                "WHERE sid = ?",
                (actor, now_us, sid),
            )
            uow.execute(
                "UPDATE strategy_credentials SET state = 'REVOKED', key_hex = NULL, "
                "version = version + 1, actor = ?, updated_us = ? WHERE sid = ?",
                (actor, now_us, sid),
            )
            result: dict[str, Any] = {"sid": sid, "state": "ARCHIVED", "action_rev": expected_rev + 1}
            if reclaim_owner_versions is not None:
                result["reclaimed"] = reclaimed
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="archive_strategy",
                    params=params,
                    result=result,
                    actor=actor,
                    now_us=now_us,
                )
            if audit is not None:
                audit(uow, result)
            self.stage_publish(uow)
        return self._gen.strategies[sid]

    def unarchive_strategy(
        self,
        sid: str,
        *,
        request_id: str | None = None,
        actor: str = "system",
    ) -> StrategySnapshot:
        """Restore editable ACTIVE state without re-enabling auto_restore, credentials, or desired running."""
        self._require_writable()
        now_us = self.clock.now_us()
        with UnitOfWork(self.db) as uow:
            cur = uow.execute(
                "UPDATE strategy_configs SET state = 'ACTIVE', updated_us = ? "
                "WHERE sid = ? AND state = 'ARCHIVED'",
                (now_us, sid),
            )
            if cur.rowcount != 1:
                raise GatewayError(E_CONFLICT, f"strategy {sid} is not archived")
            drow = uow.execute("SELECT action_rev FROM strategy_desired WHERE sid = ?", (sid,)).fetchone()
            act_rev = int(drow["action_rev"]) if drow is not None else 0
            if request_id is not None:
                self.record_alloc_request_in_uow(
                    uow,
                    request_id=request_id,
                    op="unarchive_strategy",
                    params={"sid": sid},
                    result={"sid": sid, "state": "ACTIVE", "action_rev": act_rev},
                    actor=actor,
                    now_us=now_us,
                )
            self.stage_publish(uow)
        return self._gen.strategies[sid]
