"""CREDIT shared-account evidence, capability model, Q1-Q7 snapshot validation, and external-activity hooks (C1).

Implements R7.5-C rev5 §§2, 4, 13, 14 foundation without touching STOCK or exclusive CREDIT paths:
- ``CreditCapabilities`` defaults every unverified VC capability to ``None`` (fail-closed) and
  ``credit_enabled = False`` (default OFF).
- ``validate_credit_snapshot`` enforces identity, trading day, link_epoch, instance_id, sandwich T1==T2
  (``RETRY``), flow coverage, and Q1-Q7 quality gates.
- ``detect_credit_external_signals`` surfaces structured external-margin, net-zero debt swap, forced
  liquidation, and SLO debt signals ready for C2/C3 blocking tables.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
import json
from types import MappingProxyType
from typing import Any, Literal

from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.domain.models import CreditAsset, CreditDebt, Position
from qmt_gateway.protocol.dto import BrokerOrderDTO, BrokerTradeDTO

DEFAULT_CREDIT_SHARED_ENABLED: bool = False
DEFAULT_DEBT_IDENTITY_TOL_E4: int = 150  # 0.015 CNY in e4 (matches qmt_agent/normalize.py _DEBT_IDENTITY_TOL)
REQUIRED_DEBTS_SOURCE: str = "get_unclosed_compacts"
MAX_SAFE_INT: int = (1 << 53) - 1
MAX_TEST_MODE_DAYS: int = 7
MAX_TEST_MODE_US: int = MAX_TEST_MODE_DAYS * 86_400 * 1_000_000
DEFAULT_TEST_MAX_FIN_LIMIT_E4: int = 100_000_000  # 10,000 yuan
DEFAULT_TEST_MAX_ORDER_NOTIONAL_E4: int = 50_000_000  # 5,000 yuan
CREDIT_ENABLE_ACK_BROKER: str = "确认启用两融共享分账"
CREDIT_ENABLE_ACK_TEST: str = "确认以测试凭证启用两融共享分账"

_FIN_COMPACT_TYPES: frozenset[int] = frozenset({0, 48})
_SLO_COMPACT_TYPES: frozenset[int] = frozenset({1, 49})
_CREDIT_SHARED_ALLOWED_OPS: frozenset[int] = frozenset({27, 31, 32, 33, 34})
_CREDIT_SLO_OPS: frozenset[int] = frozenset({28, 29, 30})
_FORCED_LIQ_MARKERS: tuple[str, ...] = ("强平", "强制平仓", "违约处置", "强制还券", "强制还款")

SnapshotStatus = Literal["VALID", "RETRY", "BLOCK"]
EvidenceClass = Literal["BROKER", "TEST"]
FlowMode = Literal["snapshot_diff", "broker_flow"]
ExternalSignalKind = Literal[
    "SLO_DEBT_PRESENT",
    "EXTERNAL_CREDIT_ACTIVITY",
    "NET_ZERO_DEBT_SWAP",
    "FORCED_LIQUIDATION",
    "UNEXPLAINED_CONTRACT_DISAPPEARANCE",
]


@dataclass(frozen=True, slots=True)
class CreditTestMode:
    """Bounded limits & expiry required whenever any active capability uses ``evidence_class='TEST'`` (SA-3)."""

    max_fin_limit_e4: int = DEFAULT_TEST_MAX_FIN_LIMIT_E4
    max_order_notional_e4: int = DEFAULT_TEST_MAX_ORDER_NOTIONAL_E4
    expires_us: int = 0

    def to_dict(self) -> dict[str, int]:
        return {
            "max_fin_limit_e4": self.max_fin_limit_e4,
            "max_order_notional_e4": self.max_order_notional_e4,
            "expires_us": self.expires_us,
        }

    @classmethod
    def from_raw(cls, raw: Any) -> CreditTestMode | None:
        if raw is None:
            return None
        if isinstance(raw, CreditTestMode):
            return raw
        if not isinstance(raw, Mapping):
            return None
        m_lim = raw.get("max_fin_limit_e4")
        m_ord = raw.get("max_order_notional_e4")
        exp = raw.get("expires_us")
        if (
            not isinstance(m_lim, int)
            or isinstance(m_lim, bool)
            or not isinstance(m_ord, int)
            or isinstance(m_ord, bool)
            or not isinstance(exp, int)
            or isinstance(exp, bool)
        ):
            return None
        return cls(max_fin_limit_e4=m_lim, max_order_notional_e4=m_ord, expires_us=exp)


@dataclass(frozen=True, slots=True)
class CreditCapEntry:
    """Single VC capability bound to its evidence metadata (§13, SA-3)."""

    value: Any = None
    evidence_key: str = ""
    evidence_class: EvidenceClass = "TEST"
    broker: str = ""
    account_type: str = "CREDIT"
    terminal_ver: str = ""
    valid_until: int | None = None  # epoch us; None means non-expiring

    def is_valid(self, now_us: int) -> bool:
        if self.value is None:
            return False
        if self.valid_until is not None and now_us > self.valid_until:
            return False
        return True

    def active_value(self, now_us: int) -> Any:
        return self.value if self.is_valid(now_us) else None

    def to_dict(self) -> dict[str, Any]:
        return {
            "value": self.value,
            "evidence_key": self.evidence_key,
            "evidence_class": self.evidence_class,
            "broker": self.broker,
            "account_type": self.account_type,
            "terminal_ver": self.terminal_ver,
            "valid_until": self.valid_until,
        }

    @classmethod
    def from_raw(cls, raw: Any) -> CreditCapEntry | None:
        if raw is None:
            return None
        if isinstance(raw, CreditCapEntry):
            return raw
        if isinstance(raw, Mapping):
            vu = raw.get("valid_until")
            vu_int = int(vu) if isinstance(vu, int) and not isinstance(vu, bool) else None
            raw_cls = str(raw.get("evidence_class") or "TEST").upper()
            ev_cls: EvidenceClass = "BROKER" if raw_cls == "BROKER" else "TEST"
            return cls(
                value=raw.get("value"),
                evidence_key=str(raw.get("evidence_key") or ""),
                evidence_class=ev_cls,
                broker=str(raw.get("broker") or ""),
                account_type=str(raw.get("account_type") or "CREDIT"),
                terminal_ver=str(raw.get("terminal_ver") or ""),
                valid_until=vu_int,
            )
        return None


@dataclass(frozen=True, slots=True)
class CreditCapabilities:
    """Fail-closed per-account CREDIT capability table (``caps_json``, §13).

    Every unverified capability defaults to ``None`` and ``credit_enabled`` defaults to ``False``.
    """

    credit_enabled: bool = DEFAULT_CREDIT_SHARED_ENABLED
    caps_version: int = 0
    cash_formula: CreditCapEntry | None = None  # VC-1: "available" | "available_plus_frozen"
    cash_flow_atomic: CreditCapEntry | None = None  # VC-1: bool
    asset_trade_atomic: CreditCapEntry | None = None  # VC-2: bool
    maint_scale_verified: CreditCapEntry | None = None  # VC-2: float (e.g. 1.0 or 0.01)
    maint_zero_debt_sentinel_bp: CreditCapEntry | None = None  # VC-2: int
    margin_ratio_source: CreditCapEntry | None = None  # VC-3: str
    debt_includes_interest: CreditCapEntry | None = None  # VC-4: bool
    auto_repay_34: CreditCapEntry | None = None  # VC-5: "NEVER" | "ALWAYS" | "CONDITIONAL"
    contract_link_key: CreditCapEntry | None = None  # VC-6a: str
    repay_cash_encoding: CreditCapEntry | None = None  # VC-7: str
    fee_mode: CreditCapEntry | None = None  # VC-8: "CASH" | "FINANCED"
    repay_sell_order: CreditCapEntry | None = None  # VC-9: str
    flow_mode: CreditCapEntry | None = None  # VC-10: "snapshot_diff" | "broker_flow" (SA-2)
    flow_retention_days: CreditCapEntry | None = None  # VC-10: int
    external_identify: CreditCapEntry | None = None  # VC-11.identify: bool
    exclusive_broker_entry: CreditCapEntry | None = None  # VC-11.exclusive: bool
    recovery_retention_days: CreditCapEntry | None = None  # VC-12: int
    test_mode: CreditTestMode | None = None  # SA-3: mandatory bounded limits when any active cap is TEST

    def active_cash_formula(self, now_us: int) -> str | None:
        v = self.cash_formula.active_value(now_us) if self.cash_formula is not None else None
        return v if isinstance(v, str) and v in ("available", "available_plus_frozen") else None

    def active_debt_includes_interest(self, now_us: int) -> bool | None:
        v = self.debt_includes_interest.active_value(now_us) if self.debt_includes_interest is not None else None
        return v if isinstance(v, bool) else None

    def active_maint_scale(self, now_us: int) -> float | None:
        v = self.maint_scale_verified.active_value(now_us) if self.maint_scale_verified is not None else None
        if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
            return float(v)
        return None

    def active_zero_debt_sentinel_bp(self, now_us: int) -> int | None:
        v = (
            self.maint_zero_debt_sentinel_bp.active_value(now_us)
            if self.maint_zero_debt_sentinel_bp is not None
            else None
        )
        return v if isinstance(v, int) and not isinstance(v, bool) else None

    def active_asset_trade_atomic(self, now_us: int) -> bool:
        v = self.asset_trade_atomic.active_value(now_us) if self.asset_trade_atomic is not None else None
        return v is True

    def active_cash_flow_atomic(self, now_us: int) -> bool:
        v = self.cash_flow_atomic.active_value(now_us) if self.cash_flow_atomic is not None else None
        return v is True

    def active_auto_repay_34(self, now_us: int) -> str | None:
        v = self.auto_repay_34.active_value(now_us) if self.auto_repay_34 is not None else None
        return v if isinstance(v, str) and v in ("NEVER", "ALWAYS", "CONDITIONAL") else None

    def active_fee_mode(self, now_us: int) -> str | None:
        v = self.fee_mode.active_value(now_us) if self.fee_mode is not None else None
        return v if isinstance(v, str) and v in ("CASH", "FINANCED") else None

    def active_vc3(self, now_us: int) -> bool:
        return self.margin_ratio_source is not None and bool(self.margin_ratio_source.active_value(now_us))

    def active_vc7(self, now_us: int) -> bool:
        return self.repay_cash_encoding is not None and bool(self.repay_cash_encoding.active_value(now_us))

    def active_vc9(self, now_us: int) -> bool:
        return self.repay_sell_order is not None and bool(self.repay_sell_order.active_value(now_us))

    def active_flow_mode(self, now_us: int) -> str | None:
        v = self.flow_mode.active_value(now_us) if self.flow_mode is not None else None
        return v if isinstance(v, str) and v in ("snapshot_diff", "broker_flow") else None

    def test_evidence_fields(self) -> tuple[str, ...]:
        out: list[str] = []
        for fname in _CAP_FIELDS:
            entry = getattr(self, fname)
            if entry is not None and entry.value is not None and entry.evidence_class == "TEST":
                out.append(fname)
        return tuple(out)

    def has_test_evidence(self) -> bool:
        return len(self.test_evidence_fields()) > 0

    def is_test_mode_expired(self, now_us: int) -> bool:
        return self.test_mode is not None and now_us > self.test_mode.expires_us

    def s0_open(self, now_us: int) -> bool:
        """§13: ``S0_open = VC1 ∧ VC2 ∧ VC4 ∧ VC6a ∧ VC10 ∧ VC11.identify ∧ VC12`` (requires flag enabled)."""
        if not self.credit_enabled:
            return False
        if self.is_test_mode_expired(now_us):
            return False
        vc1 = self.active_cash_formula(now_us) is not None
        vc2 = self.active_maint_scale(now_us) is not None
        vc4 = self.active_debt_includes_interest(now_us) is not None
        vc6a = self.contract_link_key is not None and bool(self.contract_link_key.active_value(now_us))
        vc10 = (
            self.flow_retention_days is not None
            and isinstance(self.flow_retention_days.active_value(now_us), int)
            and self.flow_retention_days.active_value(now_us) > 0
        )
        vc11_id = (
            self.external_identify is not None
            and self.external_identify.active_value(now_us) is True
        )
        vc12 = (
            self.recovery_retention_days is not None
            and isinstance(self.recovery_retention_days.active_value(now_us), int)
            and self.recovery_retention_days.active_value(now_us) > 0
        )
        return vc1 and vc2 and vc4 and vc6a and vc10 and vc11_id and vc12

    def s1_open(self, now_us: int) -> bool:
        """§13: ``S1_open = S0_open ∧ VC11.exclusive ∧ (VC7 ∨ VC9)``."""
        if not self.s0_open(now_us):
            return False
        vc11_ex = (
            self.exclusive_broker_entry is not None
            and self.exclusive_broker_entry.active_value(now_us) is True
        )
        vc7 = self.repay_cash_encoding is not None and bool(self.repay_cash_encoding.active_value(now_us))
        vc9 = self.repay_sell_order is not None and bool(self.repay_sell_order.active_value(now_us))
        return vc11_ex and (vc7 or vc9)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "credit_enabled": self.credit_enabled,
            "caps_version": self.caps_version,
        }
        for fname in _CAP_FIELDS:
            entry = getattr(self, fname)
            if entry is not None:
                out[fname] = entry.to_dict()
        if self.test_mode is not None:
            out["test_mode"] = self.test_mode.to_dict()
        return out

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))

    @classmethod
    def from_json(cls, raw: str | Mapping[str, Any] | None) -> CreditCapabilities:
        if raw is None or raw == "":
            return cls()
        obj: Any = json.loads(raw) if isinstance(raw, str) else raw
        if not isinstance(obj, Mapping):
            return cls()
        kw: dict[str, Any] = {
            "credit_enabled": obj.get("credit_enabled") is True,
            "caps_version": int(obj.get("caps_version", 0))
            if isinstance(obj.get("caps_version", 0), int) and not isinstance(obj.get("caps_version", 0), bool)
            else 0,
            "test_mode": CreditTestMode.from_raw(obj.get("test_mode")),
        }
        for fname in _CAP_FIELDS:
            kw[fname] = CreditCapEntry.from_raw(obj.get(fname))
        return cls(**kw)


_CAP_FIELDS: tuple[str, ...] = (
    "cash_formula",
    "cash_flow_atomic",
    "asset_trade_atomic",
    "maint_scale_verified",
    "maint_zero_debt_sentinel_bp",
    "margin_ratio_source",
    "debt_includes_interest",
    "auto_repay_34",
    "contract_link_key",
    "repay_cash_encoding",
    "fee_mode",
    "repay_sell_order",
    "flow_mode",
    "flow_retention_days",
    "external_identify",
    "exclusive_broker_entry",
    "recovery_retention_days",
)


def validate_credit_caps_for_write(caps: CreditCapabilities, *, now_us: int) -> None:
    """Validate capability table before ``enable_credit_allocation`` or ``set_credit_caps`` (SA-2, SA-3).

    - Requires ``s1_open(now_us)`` to hold;
    - Every populated capability entry MUST carry a non-empty ``evidence_key``;
    - Under ``flow_mode == 'snapshot_diff'``, ``cash_flow_atomic`` MUST be ``False``;
    - If ANY populated entry has ``evidence_class == 'TEST'``, ``test_mode`` is mandatory with positive
      ``max_fin_limit_e4`` / ``max_order_notional_e4``, ``expires_us <= now_us + 7d``, and every TEST
      entry's ``valid_until <= test_mode.expires_us``.
    - If ALL populated entries are ``evidence_class == 'BROKER'``, ``test_mode`` is not required.
    """
    from qmt_gateway.constants import E_INVALID_PARAM
    from qmt_gateway.errors import GatewayError

    if not caps.s1_open(now_us):
        raise GatewayError(
            E_INVALID_PARAM,
            "credit capabilities do not satisfy S1_open(now_us); check VC-1..VC-12 entries and expiry",
            data={"reason": "s1_open_not_satisfied"},
        )
    for fname in _CAP_FIELDS:
        entry = getattr(caps, fname)
        if entry is not None and entry.value is not None:
            if not entry.evidence_key.strip():
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"capability {fname} requires non-empty evidence_key",
                    data={"field": fname},
                )
    if caps.active_flow_mode(now_us) == "snapshot_diff" and caps.active_cash_flow_atomic(now_us):
        raise GatewayError(
            E_INVALID_PARAM,
            "flow_mode='snapshot_diff' requires cash_flow_atomic=false",
            data={"field": "cash_flow_atomic"},
        )
    test_fields = caps.test_evidence_fields()
    if test_fields:
        tm = caps.test_mode
        if tm is None:
            raise GatewayError(
                E_INVALID_PARAM,
                "test_mode (max_fin_limit_e4, max_order_notional_e4, expires_us) is required "
                f"when TEST evidence is present ({', '.join(test_fields)})",
                data={"field": "test_mode", "test_fields": list(test_fields)},
            )
        if tm.max_fin_limit_e4 <= 0 or tm.max_order_notional_e4 <= 0:
            raise GatewayError(
                E_INVALID_PARAM,
                "test_mode limits must be positive integers",
                data={"field": "test_mode"},
            )
        if tm.expires_us <= now_us or tm.expires_us > now_us + MAX_TEST_MODE_US:
            raise GatewayError(
                E_INVALID_PARAM,
                f"test_mode.expires_us must be within (now, now+{MAX_TEST_MODE_DAYS}d]",
                data={"field": "test_mode.expires_us"},
            )
        for fname in test_fields:
            entry = getattr(caps, fname)
            assert entry is not None
            if entry.valid_until is None or entry.valid_until > tm.expires_us:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"TEST capability {fname}.valid_until must be set and <= test_mode.expires_us",
                    data={"field": fname},
                )


def compute_own_cash_e4(
    asset: CreditAsset,
    caps: CreditCapabilities,
    *,
    now_us: int,
) -> int | None:
    """Derive own cash under verified VC-1 ``cash_formula``; fail-closed ``None`` when unverified/missing."""
    formula = caps.active_cash_formula(now_us)
    if formula is None:
        return None
    if formula == "available":
        return asset.available_cash_e4
    if formula == "available_plus_frozen":
        if asset.available_cash_e4 is None or asset.frozen_cash_e4 is None:
            return None
        return asset.available_cash_e4 + asset.frozen_cash_e4
    return None


@dataclass(frozen=True, slots=True)
class CreditDebtEvidence:
    """Domain ``CreditDebt`` paired with raw broker compact metadata needed by Q2/Q4."""

    debt: CreditDebt
    compact_type_raw: int | None = None
    compact_status: int | None = None


@dataclass(frozen=True, slots=True)
class CreditExternalSignal:
    """Structured external-activity / SLO / liquidation signal for C2/C3 blocking tables."""

    kind: ExternalSignalKind
    account_id: str
    detail: str
    data: Mapping[str, Any] = field(default_factory=lambda: MappingProxyType({}))


@dataclass(frozen=True, slots=True)
class CreditSnapshot:
    """Validated complete CREDIT snapshot passing identity, sandwich, and Q1-Q7 gates."""

    account_id: str
    trading_day: str
    req_start_us: int
    t2_us: int
    link_epoch: int
    instance_id: str | None
    asset: CreditAsset
    own_cash_e4: int
    positions: Mapping[str, Position]
    debts: tuple[CreditDebt, ...]
    open_compact_ids: frozenset[str]
    closed_compact_ids: frozenset[str]
    total_principal_e4: int
    total_interest_e4: int
    zero_debt_verified: bool
    caps_version: int


@dataclass(frozen=True, slots=True)
class CreditSnapshotResult:
    """Outcome of ``validate_credit_snapshot``: ``VALID``, ``RETRY`` (T1!=T2), or ``BLOCK`` (quality/identity)."""

    status: SnapshotStatus
    snapshot: CreditSnapshot | None = None
    reasons: tuple[str, ...] = ()
    signals: tuple[CreditExternalSignal, ...] = ()

    @property
    def ready(self) -> bool:
        return self.status == "VALID" and self.snapshot is not None


def _is_placeholder_asset(asset: CreditAsset) -> bool:
    return (
        asset.total_asset_e4 is None
        and asset.available_cash_e4 is None
        and asset.net_asset_e4 is None
        and asset.total_debt_e4 is None
        and asset.fin_debt_e4 is None
    )


def _has_slo_asset_exposure(asset: CreditAsset) -> bool:
    return any(
        (v is not None and v > 0)
        for v in (
            asset.slo_debt_e4,
            asset.slo_market_value_e4,
            asset.slo_fee_e4,
            asset.slo_interest_e4,
        )
    )


def validate_credit_snapshot(
    acct: AccountRef,
    *,
    asset: CreditAsset | None,
    positions: Mapping[str, Position] | None,
    debts: Sequence[CreditDebtEvidence] | None,
    req_start_us: int,
    trading_day: str,
    expected_trading_day: str,
    link_epoch: int | None,
    expected_link_epoch: int | None = None,
    instance_id: str | None = None,
    expected_instance_id: str | None = None,
    asset_is_placeholder: bool = False,
    debts_degraded: bool = False,
    debts_bad_row_count: int = 0,
    debts_source: str | None = None,
    closed_compact_ids: Sequence[str] = (),
    prev_open_compact_ids: frozenset[str] = frozenset(),
    close_or_renew_fact_ids: frozenset[str] = frozenset(),
    t1_digest: Any | None = None,
    t2_digest: Any | None = None,
    t2_us: int | None = None,
    flow_cutoff_us: int | None = None,
    flow_gap: bool = False,
    caps: CreditCapabilities | None = None,
    now_us: int = 0,
    max_age_us: int | None = None,
    debt_tol_e4: int = DEFAULT_DEBT_IDENTITY_TOL_E4,
) -> CreditSnapshotResult:
    """Validate CREDIT snapshot against §4.1-§4.3 identity, sandwich, flow coverage, and Q1-Q7 rules."""
    eff_caps = caps if caps is not None else CreditCapabilities()
    eff_t2 = t2_us if t2_us is not None else req_start_us
    reasons: list[str] = []
    signals: list[CreditExternalSignal] = []

    # ---- Identity, trading day, epoch, instance, freshness ----
    if acct.account_type is not AccountType.CREDIT:
        return CreditSnapshotResult(status="BLOCK", reasons=("not_credit_account",))
    if req_start_us <= 0:
        reasons.append("missing_snapshot_timestamp")
    if not trading_day or trading_day != expected_trading_day:
        reasons.append("trading_day_mismatch")
    if link_epoch is None or (expected_link_epoch is not None and link_epoch != expected_link_epoch):
        reasons.append("stale_link_epoch")
    if expected_instance_id is not None and instance_id != expected_instance_id:
        reasons.append("mixed_instance_generation")
    if max_age_us is not None and req_start_us > 0 and (now_us - req_start_us) > max_age_us:
        reasons.append("snapshot_stale")
    if positions is None:
        reasons.append("missing_position_snapshot")

    # ---- Sandwich digest presence (§4.1: T1 and T2 digests are mandatory for VALID) ----
    if t1_digest is None or t2_digest is None:
        reasons.append("missing_sandwich_digest")

    # ---- Flow coverage (§4.2: cutoff must be proven and >= T2) ----
    if flow_gap or flow_cutoff_us is None or flow_cutoff_us < eff_t2:
        reasons.append("FLOW_GAP")

    # ---- Q1: Non-placeholder asset, required cash_formula fields, maint_scale unit ----
    own_cash_e4: int | None = None
    if asset is None or asset_is_placeholder or _is_placeholder_asset(asset):
        reasons.append("Q1_placeholder_asset")
    else:
        if asset.account_id != acct.account_id or asset.account_type != "CREDIT":
            reasons.append("Q1_asset_identity_mismatch")
        own_cash_e4 = compute_own_cash_e4(asset, eff_caps, now_us=now_us)
        if own_cash_e4 is None:
            reasons.append("Q1_cash_formula_unready")

        verified_scale = eff_caps.active_maint_scale(now_us)
        if verified_scale is not None and abs(acct.maintenance_ratio_scale - verified_scale) > 1e-9:
            reasons.append("Q1_maint_scale_mismatch")
        # Detect obvious scale unit error when debt > 0 (e.g. ratio=2.5 scaled by 0.01 -> 25 bp,
        # or percent=250.0 scaled by 1.0 -> 2,500,000 bp)
        has_asset_debt = (asset.total_debt_e4 or 0) > 0 or (asset.fin_debt_e4 or 0) > 0
        if has_asset_debt and asset.maintenance_ratio_bp is not None:
            sentinel = eff_caps.active_zero_debt_sentinel_bp(now_us)
            mr = asset.maintenance_ratio_bp
            if sentinel is None or mr != sentinel:
                if mr < 100 or mr > 1_000_000:
                    reasons.append("Q1_maint_ratio_unit_suspect")

        if _has_slo_asset_exposure(asset):
            reasons.append("Q4_slo_debt_present")
            signals.append(
                CreditExternalSignal(
                    kind="SLO_DEBT_PRESENT",
                    account_id=acct.account_id,
                    detail="CREDIT asset reports non-zero SLO debt/market_value/fee/interest",
                    data={
                        "slo_debt_e4": asset.slo_debt_e4,
                        "slo_market_value_e4": asset.slo_market_value_e4,
                        "slo_fee_e4": asset.slo_fee_e4,
                        "slo_interest_e4": asset.slo_interest_e4,
                    },
                )
            )

    # ---- Q3: Any bad row invalidates entire batch ----
    if debts_bad_row_count > 0:
        reasons.append("Q3_bad_contract_row")

    # ---- Q2 & Q4: Debts completeness, contract identities, compact_type / SLO ----
    valid_fin_debts: list[CreditDebt] = []
    open_ids_set: set[str] = set()
    if debts is None or debts_degraded:
        reasons.append("Q2_debts_degraded")
    else:
        if debts_source != REQUIRED_DEBTS_SOURCE:
            if debts_source == "legacy_compact":
                reasons.append("Q2_legacy_debt_source")
            else:
                reasons.append("Q2_missing_debt_source")
        for ev in debts:
            d = ev.debt
            ct = ev.compact_type_raw
            if ct in _SLO_COMPACT_TYPES:
                reasons.append("Q4_slo_compact_present")
                signals.append(
                    CreditExternalSignal(
                        kind="SLO_DEBT_PRESENT",
                        account_id=acct.account_id,
                        detail=f"SLO contract present (compact_type={ct})",
                        data={"compact_id": d.compact_id, "compact_type": ct},
                    )
                )
                continue
            if ct is None or ct not in _FIN_COMPACT_TYPES:
                reasons.append("Q4_unknown_compact_type")
                if d.kind != "FIN":
                    signals.append(
                        CreditExternalSignal(
                            kind="SLO_DEBT_PRESENT",
                            account_id=acct.account_id,
                            detail=f"non-FIN contract kind={d.kind} with compact_type={ct!r}",
                            data={"compact_id": d.compact_id, "kind": d.kind, "compact_type": ct},
                        )
                    )
                continue
            if d.kind != "FIN":
                reasons.append("Q4_slo_compact_present")
                signals.append(
                    CreditExternalSignal(
                        kind="SLO_DEBT_PRESENT",
                        account_id=acct.account_id,
                        detail=f"non-FIN contract kind={d.kind}",
                        data={"compact_id": d.compact_id, "kind": d.kind},
                    )
                )
                continue

            if not d.compact_id or not d.compact_id.strip():
                reasons.append("Q2_missing_compact_id")
            else:
                open_ids_set.add(d.compact_id.strip())

            if d.remaining_amount_e4 is None:
                reasons.append("Q2_missing_remaining_amount")
            elif d.remaining_amount_e4 < 0:
                reasons.append("Q2_negative_contract_amount")

            if d.interest_e4 is not None and d.interest_e4 < 0:
                reasons.append("Q2_negative_contract_interest")

            # Per-contract arithmetic identity: orig = repaid + remaining (balance & interest)
            if (
                d.orig_amount_e4 is not None
                and d.repaid_amount_e4 is not None
                and d.remaining_amount_e4 is not None
                and abs(d.orig_amount_e4 - d.repaid_amount_e4 - d.remaining_amount_e4) > debt_tol_e4
            ):
                reasons.append("Q2_contract_balance_identity_mismatch")

            if (
                d.total_interest_e4 is not None
                and d.repaid_interest_e4 is not None
                and d.interest_e4 is not None
                and abs(d.total_interest_e4 - d.repaid_interest_e4 - d.interest_e4) > debt_tol_e4
            ):
                reasons.append("Q2_contract_interest_identity_mismatch")

            if d.rate_bp is not None and not (0 <= d.rate_bp <= 10_000):
                reasons.append("Q2_contract_rate_out_of_range")

            valid_fin_debts.append(d)

    # ---- Q5: Asset fin_debt_e4 vs sum of contracts per VC-4 debt_includes_interest ----
    total_principal_e4 = sum(d.remaining_amount_e4 or 0 for d in valid_fin_debts)
    total_interest_e4 = sum(d.interest_e4 or 0 for d in valid_fin_debts)
    zero_debt_verified = False

    if (
        asset is not None
        and not asset_is_placeholder
        and not _is_placeholder_asset(asset)
        and debts is not None
        and not debts_degraded
    ):
        asset_fin = asset.fin_debt_e4
        if asset_fin is None:
            reasons.append("Q5_missing_asset_fin_debt")
        elif asset_fin == 0 and total_principal_e4 == 0 and total_interest_e4 == 0 and len(valid_fin_debts) == 0:
            if asset.total_debt_e4 is not None and asset.total_debt_e4 != 0:
                reasons.append("Q5_nonzero_total_debt_with_zero_fin_debt")
            else:
                zero_debt_verified = True
        else:
            inc_int = eff_caps.active_debt_includes_interest(now_us)
            if inc_int is None:
                reasons.append("Q5_vc4_debt_includes_interest_unverified")
            else:
                if inc_int:
                    expected_fin = total_principal_e4 + total_interest_e4 + (asset.fin_fee_e4 or 0)
                else:
                    expected_fin = total_principal_e4
                tol = max(debt_tol_e4, len(valid_fin_debts) * debt_tol_e4)
                if abs(asset_fin - expected_fin) > tol:
                    reasons.append("Q5_asset_debt_sum_mismatch")

    # ---- Q7: Contract disappearance never implies closed without CLOSE/RENEW fact ----
    if debts is not None and not debts_degraded and prev_open_compact_ids:
        disappeared = prev_open_compact_ids - open_ids_set
        unexplained = disappeared - close_or_renew_fact_ids
        if unexplained:
            reasons.append("Q7_unexplained_contract_disappearance")
            signals.append(
                CreditExternalSignal(
                    kind="UNEXPLAINED_CONTRACT_DISAPPEARANCE",
                    account_id=acct.account_id,
                    detail=f"contracts disappeared without CLOSE/RENEW fact: {sorted(unexplained)}",
                    data={
                        "compact_ids": sorted(unexplained),
                        "agent_reported_closed": sorted(unexplained & frozenset(closed_compact_ids)),
                    },
                )
            )

    # Deduplicate reasons preserving order
    uniq_reasons = tuple(dict.fromkeys(reasons))

    # ---- Sandwich T1 == T2 check (§4.1: T1!=T2 yields RETRY when no hard quality/identity/flow_gap BLOCK) ----
    if (
        t1_digest is not None
        and t2_digest is not None
        and t1_digest != t2_digest
        and not flow_gap
        and (not uniq_reasons or uniq_reasons == ("FLOW_GAP",))
    ):
        return CreditSnapshotResult(
            status="RETRY",
            snapshot=None,
            reasons=("sandwich_t1_t2_mismatch",),
            signals=tuple(signals),
        )

    if uniq_reasons:
        return CreditSnapshotResult(status="BLOCK", snapshot=None, reasons=uniq_reasons, signals=tuple(signals))

    assert asset is not None and own_cash_e4 is not None and positions is not None and link_epoch is not None
    snap = CreditSnapshot(
        account_id=acct.account_id,
        trading_day=trading_day,
        req_start_us=req_start_us,
        t2_us=eff_t2,
        link_epoch=link_epoch,
        instance_id=instance_id,
        asset=asset,
        own_cash_e4=own_cash_e4,
        positions=MappingProxyType(dict(positions)),
        debts=tuple(valid_fin_debts),
        open_compact_ids=frozenset(open_ids_set),
        closed_compact_ids=frozenset(c.strip() for c in closed_compact_ids if c and c.strip()),
        total_principal_e4=total_principal_e4,
        total_interest_e4=total_interest_e4,
        zero_debt_verified=zero_debt_verified,
        caps_version=eff_caps.caps_version,
    )
    return CreditSnapshotResult(status="VALID", snapshot=snap, reasons=(), signals=tuple(signals))


def _contains_forced_liq_marker(*texts: str | None) -> str | None:
    for raw in texts:
        if not raw:
            continue
        for marker in _FORCED_LIQ_MARKERS:
            if marker in raw:
                return marker
    return None


def detect_credit_external_signals(
    account_id: str,
    *,
    orders: Sequence[BrokerOrderDTO] = (),
    trades: Sequence[BrokerTradeDTO] = (),
    known_broker_tags: frozenset[str] = frozenset(),
    prev_debts: Sequence[CreditDebt] = (),
    cur_debts: Sequence[CreditDebt] = (),
    known_open_fact_ids: frozenset[str] = frozenset(),
    known_close_or_renew_ids: frozenset[str] = frozenset(),
    asset: CreditAsset | None = None,
    debt_tol_e4: int = DEFAULT_DEBT_IDENTITY_TOL_E4,
) -> tuple[CreditExternalSignal, ...]:
    """Detect external margin activity, net-zero debt swap, forced liquidation, and SLO presence (§4.3, §13 VC-11)."""
    out: list[CreditExternalSignal] = []

    if asset is not None and _has_slo_asset_exposure(asset):
        out.append(
            CreditExternalSignal(
                kind="SLO_DEBT_PRESENT",
                account_id=account_id,
                detail="SLO balance/mv/fee/interest present on CREDIT asset",
                data={"slo_debt_e4": asset.slo_debt_e4, "slo_market_value_e4": asset.slo_market_value_e4},
            )
        )

    for o in orders:
        bop = o.broker_op_type if o.broker_op_type is not None else o.op_type
        marker = _contains_forced_liq_marker(o.op_name, o.cancel_info, o.remark)
        if marker is not None:
            out.append(
                CreditExternalSignal(
                    kind="FORCED_LIQUIDATION",
                    account_id=account_id,
                    detail=f"forced liquidation marker {marker!r} on broker order",
                    data={"order_sys_id": o.order_sys_id, "broker_op_type": bop, "marker": marker},
                )
            )
        if bop in _CREDIT_SLO_OPS:
            out.append(
                CreditExternalSignal(
                    kind="SLO_DEBT_PRESENT",
                    account_id=account_id,
                    detail=f"SLO op_type={bop} observed on broker order",
                    data={"order_sys_id": o.order_sys_id, "broker_op_type": bop},
                )
            )
        elif bop is not None and bop not in _CREDIT_SHARED_ALLOWED_OPS:
            out.append(
                CreditExternalSignal(
                    kind="EXTERNAL_CREDIT_ACTIVITY",
                    account_id=account_id,
                    detail=f"disallowed broker_op_type={bop} on CREDIT order",
                    data={"order_sys_id": o.order_sys_id, "broker_op_type": bop},
                )
            )
        remark = (o.remark or "").strip()
        if not remark or remark not in known_broker_tags:
            out.append(
                CreditExternalSignal(
                    kind="EXTERNAL_CREDIT_ACTIVITY",
                    account_id=account_id,
                    detail="broker order remark does not match any Gateway tag",
                    data={"order_sys_id": o.order_sys_id, "remark": remark, "broker_op_type": bop},
                )
            )

    for t in trades:
        bop = t.broker_op_type if t.broker_op_type is not None else t.op_type
        marker = _contains_forced_liq_marker(t.op_name, t.remark)
        if marker is not None:
            out.append(
                CreditExternalSignal(
                    kind="FORCED_LIQUIDATION",
                    account_id=account_id,
                    detail=f"forced liquidation marker {marker!r} on broker trade",
                    data={"trade_id": t.trade_id, "broker_op_type": bop, "marker": marker},
                )
            )
        if bop in _CREDIT_SLO_OPS:
            out.append(
                CreditExternalSignal(
                    kind="SLO_DEBT_PRESENT",
                    account_id=account_id,
                    detail=f"SLO op_type={bop} observed on broker trade",
                    data={"trade_id": t.trade_id, "broker_op_type": bop},
                )
            )
        elif bop is not None and bop not in _CREDIT_SHARED_ALLOWED_OPS:
            out.append(
                CreditExternalSignal(
                    kind="EXTERNAL_CREDIT_ACTIVITY",
                    account_id=account_id,
                    detail=f"disallowed broker_op_type={bop} on CREDIT trade",
                    data={"trade_id": t.trade_id, "broker_op_type": bop},
                )
            )
        remark = (t.remark or "").strip()
        if not remark or remark not in known_broker_tags:
            out.append(
                CreditExternalSignal(
                    kind="EXTERNAL_CREDIT_ACTIVITY",
                    account_id=account_id,
                    detail="broker trade remark does not match any Gateway tag",
                    data={"trade_id": t.trade_id, "remark": remark, "broker_op_type": bop},
                )
            )

    # Contract-set comparisons: unexplained new contracts & net-zero debt swap
    prev_ids = frozenset(d.compact_id.strip() for d in prev_debts if d.compact_id and d.compact_id.strip())
    cur_ids = frozenset(d.compact_id.strip() for d in cur_debts if d.compact_id and d.compact_id.strip())
    for d in cur_debts:
        if d.kind != "FIN":
            out.append(
                CreditExternalSignal(
                    kind="SLO_DEBT_PRESENT",
                    account_id=account_id,
                    detail=f"SLO contract {d.compact_id or '<unknown>'} present",
                    data={"compact_id": d.compact_id, "kind": d.kind},
                )
            )

    if prev_debts or cur_debts:
        added = cur_ids - prev_ids - known_open_fact_ids
        removed = prev_ids - cur_ids - known_close_or_renew_ids
        if added and removed:
            prev_sum = sum(d.remaining_amount_e4 or 0 for d in prev_debts if d.kind == "FIN")
            cur_sum = sum(d.remaining_amount_e4 or 0 for d in cur_debts if d.kind == "FIN")
            if abs(prev_sum - cur_sum) <= debt_tol_e4:
                out.append(
                    CreditExternalSignal(
                        kind="NET_ZERO_DEBT_SWAP",
                        account_id=account_id,
                        detail="contract set changed with net-zero aggregate principal delta without RENEW fact",
                        data={
                            "added_ids": sorted(added),
                            "removed_ids": sorted(removed),
                            "prev_sum_e4": prev_sum,
                            "cur_sum_e4": cur_sum,
                        },
                    )
                )
            out.append(
                CreditExternalSignal(
                    kind="EXTERNAL_CREDIT_ACTIVITY",
                    account_id=account_id,
                    detail=f"unattributed contract add/remove: added={sorted(added)}, removed={sorted(removed)}",
                    data={
                        "added_ids": sorted(added),
                        "removed_ids": sorted(removed),
                        "prev_sum_e4": prev_sum,
                        "cur_sum_e4": cur_sum,
                    },
                )
            )
        elif added:
            out.append(
                CreditExternalSignal(
                    kind="EXTERNAL_CREDIT_ACTIVITY",
                    account_id=account_id,
                    detail=f"unattributed new open credit contracts: {sorted(added)}",
                    data={"added_ids": sorted(added)},
                )
            )
        elif removed:
            out.append(
                CreditExternalSignal(
                    kind="EXTERNAL_CREDIT_ACTIVITY",
                    account_id=account_id,
                    detail=f"unattributed removed credit contracts: {sorted(removed)}",
                    data={"removed_ids": sorted(removed)},
                )
            )

    return tuple(out)


__all__ = [
    "DEFAULT_CREDIT_SHARED_ENABLED",
    "DEFAULT_DEBT_IDENTITY_TOL_E4",
    "CreditCapEntry",
    "CreditCapabilities",
    "CreditDebtEvidence",
    "CreditExternalSignal",
    "CreditSnapshot",
    "CreditSnapshotResult",
    "ExternalSignalKind",
    "SnapshotStatus",
    "compute_own_cash_e4",
    "detect_credit_external_signals",
    "validate_credit_snapshot",
]
