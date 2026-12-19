"""Web Workbench msgspec view/request models matching web_workbench_spec_v2.md §6."""

from __future__ import annotations

from typing import Any, Literal

import msgspec

from qmt_gateway.core.caller import CallerContext
from qmt_gateway.domain.discovery import (
    AccountHistoryInfo,
    AccountMappingInfo,
    ApproveResult,
    AuditEntry,
    DiscoveredAccountDetail,
    DiscoveredAccountInfo,
    DiscoveryAgentInfo,
    DiscoveryOverview,
    MappingRefInfo,
)
from qmt_gateway.domain.models import CreditDebt, OrderSnapshot

WORKBENCH_STRATEGY_ID: str = "wb_probe"

WORKBENCH_CALLER: CallerContext = CallerContext(
    caller_id="web:workbench",
    caller_kind="admin",
    allowed_accounts=None,
    allowed_owners=None,
    can_trade=True,
    observe_all=True,
)


def mask_broker_account(broker_account_id: str) -> str:
    tail = broker_account_id[-4:] if len(broker_account_id) >= 4 else broker_account_id
    return f"****{tail}"


# ---- Common Error Envelope (§5.3, §6.1) ----


class ApiError(msgspec.Struct, kw_only=True):
    code: str
    msg: str
    data: Any = None


class ErrorEnvelope(msgspec.Struct, kw_only=True):
    error: ApiError


# ---- §6.1 Shell Views ----


class AlertView(msgspec.Struct, kw_only=True):
    ts_us: int
    code: str
    level: str
    msg: str
    data: dict[str, Any] | None = None


class HealthView(msgspec.Struct, kw_only=True):
    ok: bool
    safe_mode: bool
    safe_mode_reason: str | None
    node_id: str
    db_uuid: str
    bound_addresses: list[str]
    agents_connected: int
    agents_total: int
    unknown_orders: int
    recent_alerts: list[AlertView]
    server_us: int


class HbView(msgspec.Struct, kw_only=True):
    aseq_head: int
    retx_len: int
    retx_overflow: bool
    disp_q: int
    disp_busy_ms: int
    gil_lag_p99_ms: float
    last_cb_us: int
    mode: str
    degraded: bool
    received_us: int | None


class PingView(msgspec.Struct, kw_only=True):
    last_rtt_us: int | None
    p50_rtt_us: int | None
    samples: int
    ok: bool
    error_code: str | None
    ts_us: int


class AgentView(msgspec.Struct, kw_only=True):
    agent_id: str
    provider: str
    connected: bool
    status: Literal["ONLINE", "DEGRADED", "OFFLINE"]
    transport: str | None
    dispatch_mode: str | None
    instance_id: str | None
    link_epoch: int
    instance_gen: int
    codec: str | None
    remote_ip: str | None
    accounts: dict[str, str]
    hb: HbView | None
    hb_age_ms: int | None
    ping: PingView | None
    busy: Literal["BENCH", "ORDER_LOOP"] | None


class AgentsResp(msgspec.Struct, kw_only=True):
    agents: list[AgentView]


class AccountView(msgspec.Struct, kw_only=True):
    account_id: str
    agent_id: str
    provider: str
    account_type: Literal["STOCK", "CREDIT"]
    broker_account_mask: str
    readiness: str


class AccountsResp(msgspec.Struct, kw_only=True):
    accounts: list[AccountView]


class DebtView(msgspec.Struct, kw_only=True):
    """Web JSON view mirroring CreditDebt's 17 fields with explicit nulls and zeros (no omit_defaults)."""

    compact_id: str | None = None
    kind: str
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
    renewal_status: int | None = None
    defer_times: int | None = None


def debt_to_view(d: CreditDebt) -> DebtView:
    return DebtView(
        compact_id=d.compact_id,
        kind=d.kind,
        symbol=d.symbol,
        name=d.name,
        open_date=d.open_date,
        due_date=d.due_date,
        orig_qty=d.orig_qty,
        remaining_qty=d.remaining_qty,
        orig_amount_e4=d.orig_amount_e4,
        remaining_amount_e4=d.remaining_amount_e4,
        interest_e4=d.interest_e4,
        repaid_amount_e4=d.repaid_amount_e4,
        total_interest_e4=d.total_interest_e4,
        repaid_interest_e4=d.repaid_interest_e4,
        rate_bp=d.rate_bp,
        renewal_status=d.renewal_status,
        defer_times=d.defer_times,
    )


class DebtsResp(msgspec.Struct, kw_only=True):
    account_id: str
    account_type: Literal["STOCK", "CREDIT"]
    broker_account_mask: str
    status: Literal["OK", "STALE", "NOT_CREDIT"]
    obs_us: int | None
    age_ms: int | None
    server_us: int
    stale_reason: ApiError | None
    debts: list[DebtView]


class CleanupReq(msgspec.Struct, kw_only=True):
    account_id: str | None = None


class CleanupItem(msgspec.Struct, kw_only=True):
    order_uid: int
    account_id: str
    cancel_state: str


class CleanupResp(msgspec.Struct, kw_only=True):
    strategy_id: str
    cancelled: list[CleanupItem]
    skipped: int


# ---- §6.2 Probe Views ----


class ProbeDef(msgspec.Struct, kw_only=True):
    id: str
    label: str
    scope: Literal["agent", "account", "symbol"]
    credit_only: bool
    needs_symbol: bool
    selftest: bool = True
    params_hint: dict[str, Any] | None = None


class ProbesListResp(msgspec.Struct, kw_only=True):
    probes: list[ProbeDef]


class ProbeReq(msgspec.Struct, kw_only=True):
    probe: str
    agent_id: str
    account_id: str | None = None
    symbol: str | None = None
    params: dict[str, Any] | None = None


class ProbeStep(msgspec.Struct, kw_only=True):
    name: str
    latency_us: int


class ProbeResp(msgspec.Struct, kw_only=True):
    probe: str
    status: Literal["OK", "FAIL", "SKIP"]
    agent_id: str
    account_id: str | None
    symbol: str | None
    started_us: int
    latency_us: int
    steps: list[ProbeStep]
    summary: str
    result: Any = None
    error: ApiError | None = None


class KBar(msgspec.Struct, kw_only=True):
    t_ms: int
    o_e4: int
    h_e4: int
    l_e4: int
    c_e4: int
    v: int
    a_e4: int | None


# ---- §6.3 Order-Loop Views ----


class Guard(msgspec.Struct, kw_only=True):
    id: str
    ok: bool
    msg: str


class PrefillResp(msgspec.Struct, kw_only=True):
    account_id: str
    account_type: Literal["STOCK", "CREDIT"]
    symbol: str
    name: str | None
    instrument_class: str
    lot_qty: int
    biz: str
    biz_options: list[str]
    price_type: str
    price_e4: int | None
    alt_price_e4: int | None
    tick_e4: int | None
    down_limit_e4: int | None
    up_limit_e4: int | None
    last_e4: int | None
    bid1_e4: int | None
    ask1_e4: int | None
    quote_age_ms: int | None
    guards: list[Guard]
    ok: bool


class LoopStartReq(msgspec.Struct, kw_only=True):
    account_id: str
    symbol: str
    biz: str
    qty: int
    price_e4: int
    auto_cancel: bool
    cancel_delay_ms: int
    confirm: str


class StageView(msgspec.Struct, kw_only=True):
    stage: str
    status: Literal["PENDING", "DONE", "FAILED", "SKIPPED"]
    at_us: int | None
    t_us: int | None
    dt_us: int | None
    implied: bool
    detail: str | None


class TagSegments(msgspec.Struct, kw_only=True):
    prefix: str
    node_id: str
    day: str
    counter: str
    check: str


class TagCheck(msgspec.Struct, kw_only=True):
    broker_tag: str
    echoed_remark: str | None
    length_ok: bool
    checksum_ok: bool
    equal: bool
    broker_order_id: str | None
    segments: TagSegments


class LoopView(msgspec.Struct, kw_only=True):
    run_id: str
    state: Literal["RUNNING", "PASSED", "FAILED", "ABORTED"]
    account_id: str
    agent_id: str
    symbol: str
    biz: str
    qty: int
    price_e4: int
    auto_cancel: bool
    cancel_delay_ms: int
    t0_us: int
    ended_us: int | None
    order_uid: int
    client_order_id: str
    broker_tag: str
    stages: list[StageView]
    tag_check: TagCheck | None
    order: OrderSnapshot
    error: ApiError | None


# ---- §6.4 Benchmark Views ----


class BenchStartReq(msgspec.Struct, kw_only=True):
    target: str
    agent_id: str
    account_id: str | None = None
    symbol: str | None = None
    warmup: int = 5
    rounds: int = 100
    interval_ms: int = 0
    # l1_subscribe_300 only: QMT sector to resolve (default 沪深300) and subscription cap (default 300, 1..500).
    sector: str | None = None
    symbol_count: int | None = None


class BenchStats(msgspec.Struct, kw_only=True):
    n: int
    min_us: int
    avg_us: float
    p50_us: int
    p90_us: int
    p95_us: int
    p99_us: int
    max_us: int
    stddev_us: float
    ops_per_s: float


class HbPeak(msgspec.Struct, kw_only=True):
    gil_lag_p99_ms: float
    disp_busy_ms: int
    disp_q: int


class BenchErrorItem(msgspec.Struct, kw_only=True):
    i: int
    code: str
    msg: str


class L1SubMetrics(msgspec.Struct, kw_only=True):
    """l1_subscribe_300 setup / load / teardown metrics (None = stage not reached)."""

    quote_source_agent_id: str | None
    sub_mode: str
    sector_total: int  # raw constituents returned by QMT get_sector_stocks
    valid_count: int  # unique ^[0-9]{6}.(SH|SZ)$ symbols before the symbol_count cap
    requested_count: int  # symbols resolved for this run (subscribe / prefill / per-round get_full_tick batch)
    subscribed_count: int  # symbols this benchmark holds upstream (QMT-rejected subscriptions excluded)
    newly_subscribed_count: int  # inactive -> active symbols that needed an upstream subscribe
    subscribe_failed_count: int  # per-symbol failures reported by QMT subscribe_quote
    sector_resolve_us: int | None
    subscribe_us: int | None
    prefill_us: int | None
    lvc_covered_count: int  # symbols with an LVC quote after prefill
    lvc_fresh_count: int  # ... of which not stale
    push_rows: int  # Agent-pushed rows for the symbols during MEASURE (incl. unchanged first frames)
    push_updates: int  # pushed rows that advanced the exchange timestamp
    push_symbols: int  # distinct symbols with >= 1 push update
    push_per_s: float
    push_window_us: int | None
    unsubscribe_us: int | None
    released_count: int  # symbols unsubscribed upstream immediately at teardown
    deferred_count: int  # unowned symbols whose upstream release was deferred (no ready quote source)
    prefill_error: ApiError | None = None
    teardown_error: ApiError | None = None


class BenchView(msgspec.Struct, kw_only=True):
    bench_id: str
    state: Literal["RUNNING", "DONE", "FAILED", "ABORTED"]
    target: str
    agent_id: str
    account_id: str | None
    symbol: str | None
    warmup: int
    rounds: int
    interval_ms: int
    started_us: int
    ended_us: int | None
    wall_us: int | None
    samples_us: list[int]
    errors: list[BenchErrorItem]
    error_count: int
    stats: BenchStats | None
    hb_before: HbView | None
    hb_after: HbView | None
    hb_after_fresh: bool
    hb_peak: HbPeak | None
    sector: str | None = None
    symbol_count: int | None = None
    l1: L1SubMetrics | None = None


class BenchProgress(msgspec.Struct, kw_only=True):
    bench_id: str
    phase: Literal["SETUP", "WARMUP", "MEASURE", "TEARDOWN"]
    done: int
    total: int
    reset: bool
    new_samples_us: list[int]
    error_count: int


def hb_to_view(hb: Any, received_us: int | None) -> HbView | None:
    if hb is None:
        return None
    return HbView(
        aseq_head=int(hb.aseq_head),
        retx_len=int(hb.retx_len),
        retx_overflow=bool(hb.retx_overflow),
        disp_q=int(hb.disp_q),
        disp_busy_ms=int(hb.disp_busy_ms),
        gil_lag_p99_ms=float(hb.gil_lag_p99_ms),
        last_cb_us=int(hb.last_cb_us),
        mode=str(hb.mode),
        degraded=bool(hb.degraded),
        received_us=received_us,
    )


# ---- Issue #40 Account Discovery & Mapping Views (§5.3) ----


class MappingRefView(msgspec.Struct, kw_only=True):
    account_id: str
    account_type: Literal["STOCK", "CREDIT"]
    source: Literal["CONFIG", "APPROVED"]


class DiscoveredAccountView(msgspec.Struct, kw_only=True):
    discovery_id: int
    agent_id: str
    provider: str
    broker_account_mask: str
    trust: Literal["UNVERIFIED"]
    reported_account_types: list[str]
    present: bool
    stale: bool
    first_seen_us: int
    last_reported_us: int
    status: Literal["PENDING", "IGNORED", "APPROVED"]
    effective_status: Literal[
        "PENDING",
        "IGNORED",
        "CONFIGURED",
        "APPROVED_PENDING_RESTART",
        "APPROVED_ACTIVE",
    ]
    mapping: MappingRefView | None
    type_report_mismatch: bool
    version: int
    decided_by: str | None
    decided_us: int | None
    decision_note: str | None


class DiscoveryAgentView(msgspec.Struct, kw_only=True):
    agent_id: str
    provider: str
    connected: bool
    last_register: Literal["ACCEPTED", "REJECTED_ACCOUNT_MISMATCH", "NONE"]
    last_register_us: int | None
    missing: int
    unexpected: int


class DiscoveryListResp(msgspec.Struct, kw_only=True):
    agents: list[DiscoveryAgentView]
    items: list[DiscoveredAccountView]
    server_us: int


class AccountHistoryView(msgspec.Struct, kw_only=True):
    account_id: str
    agent_id: str
    account_type: Literal["STOCK", "CREDIT"]
    enabled: bool


class AuditView(msgspec.Struct, kw_only=True):
    id: int
    ts_us: int
    actor: str
    action: str
    target: str | None
    detail: dict[str, Any] | None


class DiscoveredAccountDetailResp(msgspec.Struct, kw_only=True):
    item: DiscoveredAccountView
    broker_account_id: str
    audit: list[AuditView]
    history: list[AccountHistoryView]


class ApproveDiscoveredReq(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    operator: str
    expected_version: int
    account_id: str
    account_type: Literal["STOCK", "CREDIT"]
    confirm_account_type: Literal["STOCK", "CREDIT"]
    ack_type_mismatch: bool = False
    direct_repay_symbol: str = ""
    note: str = ""


class DecisionReq(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    operator: str
    expected_version: int
    note: str = ""


class ModifyMappingReq(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    operator: str
    expected_version: int
    account_type: Literal["STOCK", "CREDIT"] | None = None
    confirm_account_type: Literal["STOCK", "CREDIT"] | None = None
    ack_type_change: bool = False
    direct_repay_symbol: str | None = None
    note: str = ""


class RevokeMappingReq(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    operator: str
    expected_version: int
    reason: str


class AccountMappingView(msgspec.Struct, kw_only=True):
    account_id: str
    agent_id: str
    provider: str
    broker_account_mask: str
    account_type: Literal["STOCK", "CREDIT"]
    direct_repay_symbol: str
    source: Literal["CONFIG", "APPROVED"]
    overlay_redundant: bool
    state: Literal["ACTIVE", "REVOKED"] | None
    effective: bool
    pending_restart: bool
    readiness: str | None
    risk_configured: bool
    referenced_by_strategies: list[str]
    version: int | None
    discovery_id: int | None
    created_by: str | None
    created_us: int | None
    updated_by: str | None
    updated_us: int | None


class AccountMappingsResp(msgspec.Struct, kw_only=True):
    items: list[AccountMappingView]


class ApproveResp(msgspec.Struct, kw_only=True):
    mapping: AccountMappingView
    item: DiscoveredAccountView
    restart_required: Literal[True]
    agent_json_entry: dict[str, str]
    next_steps: list[str]


class AuditListResp(msgspec.Struct, kw_only=True):
    items: list[AuditView]


def _lit_account_type(val: str) -> Literal["STOCK", "CREDIT"]:
    return "CREDIT" if val == "CREDIT" else "STOCK"


def mapping_ref_to_view(m: MappingRefInfo) -> MappingRefView:
    return MappingRefView(
        account_id=m.account_id,
        account_type=_lit_account_type(m.account_type.value),
        source=m.source,
    )


def discovered_to_view(item: DiscoveredAccountInfo) -> DiscoveredAccountView:
    return DiscoveredAccountView(
        discovery_id=item.discovery_id,
        agent_id=item.agent_id,
        provider=item.provider,
        broker_account_mask=mask_broker_account(item.broker_account_id),
        trust=item.trust,
        reported_account_types=list(item.reported_account_types),
        present=item.present,
        stale=item.stale,
        first_seen_us=item.first_seen_us,
        last_reported_us=item.last_reported_us,
        status=item.status,
        effective_status=item.effective_status,
        mapping=mapping_ref_to_view(item.mapping) if item.mapping is not None else None,
        type_report_mismatch=item.type_report_mismatch,
        version=item.version,
        decided_by=item.decided_by,
        decided_us=item.decided_us,
        decision_note=item.decision_note,
    )


def discovery_agent_to_view(a: DiscoveryAgentInfo) -> DiscoveryAgentView:
    return DiscoveryAgentView(
        agent_id=a.agent_id,
        provider=a.provider,
        connected=a.connected,
        last_register=a.last_register,
        last_register_us=a.last_register_us,
        missing=a.missing,
        unexpected=a.unexpected,
    )


def discovery_overview_to_resp(ov: DiscoveryOverview) -> DiscoveryListResp:
    return DiscoveryListResp(
        agents=[discovery_agent_to_view(a) for a in ov.agents],
        items=[discovered_to_view(i) for i in ov.items],
        server_us=ov.server_us,
    )


def audit_to_view(a: AuditEntry) -> AuditView:
    return AuditView(
        id=a.id,
        ts_us=a.ts_us,
        actor=a.actor,
        action=a.action,
        target=a.target,
        detail=a.detail,
    )


def history_to_view(h: AccountHistoryInfo) -> AccountHistoryView:
    return AccountHistoryView(
        account_id=h.account_id,
        agent_id=h.agent_id,
        account_type=_lit_account_type(h.account_type.value),
        enabled=h.enabled,
    )


def discovered_detail_to_resp(d: DiscoveredAccountDetail) -> DiscoveredAccountDetailResp:
    return DiscoveredAccountDetailResp(
        item=discovered_to_view(d.item),
        broker_account_id=d.broker_account_id,
        audit=[audit_to_view(a) for a in d.audit],
        history=[history_to_view(h) for h in d.history],
    )


def account_mapping_to_view(m: AccountMappingInfo) -> AccountMappingView:
    return AccountMappingView(
        account_id=m.account_id,
        agent_id=m.agent_id,
        provider=m.provider,
        broker_account_mask=mask_broker_account(m.broker_account_id),
        account_type=_lit_account_type(m.account_type.value),
        direct_repay_symbol=m.direct_repay_symbol,
        source=m.source,
        overlay_redundant=m.overlay_redundant,
        state=m.state,
        effective=m.effective,
        pending_restart=m.pending_restart,
        readiness=m.readiness,
        risk_configured=m.risk_configured,
        referenced_by_strategies=list(m.referenced_by_strategies),
        version=m.version,
        discovery_id=m.discovery_id,
        created_by=m.created_by,
        created_us=m.created_us,
        updated_by=m.updated_by,
        updated_us=m.updated_us,
    )


def approve_result_to_resp(res: ApproveResult) -> ApproveResp:
    return ApproveResp(
        mapping=account_mapping_to_view(res.mapping),
        item=discovered_to_view(res.item),
        restart_required=res.restart_required,
        agent_json_entry=dict(res.agent_json_entry),
        next_steps=list(res.next_steps),
    )
