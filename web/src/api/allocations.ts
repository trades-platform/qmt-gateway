/* 共享账户分账前端 API 客户端（alloc §8.1–§8.2, B9/B10）。 */

import { request } from "./client";

export type FreezeReason =
  | "DRIFT"
  | "NEGATIVE"
  | "OVERFILL"
  | "SETTLE_CONFLICT"
  | "ROLLOVER_UNCONFIRMED"
  | "MANUAL";

export interface AllocPositionView {
  symbol: string;
  total_qty: number;
  sellable_qty: number;
  reserved_sell_qty: number;
  free_sellable_qty: number;
  cost_e4: number;
  last_px_e4: number | null;
  unrealized_pnl_e4: number | null;
  pnl_stale: boolean;
}

export interface AllocOwnerView {
  owner: string;
  display_name?: string | null;
  state: "ACTIVE" | "RETIRED";
  trade_suspended: boolean;
  version: number;
  cash_e4: number;
  reserved_cash_e4: number;
  free_cash_e4: number;
  unrealized_pnl_e4: number | null;
  pnl_stale: boolean;
  positions: AllocPositionView[];
}

export interface AllocUnassignedPosView {
  symbol: string;
  total_qty: number;
  sellable_qty: number;
  locked_qty: number;
  last_px_e4: number | null;
  pnl_stale: boolean;
}

export interface AllocUnassignedView {
  owner: "UNASSIGNED";
  cash_e4: number | null;
  positions: AllocUnassignedPosView[];
}

export interface AllocDeficitView {
  owner: string;
  kind: "cash" | "position";
  symbol: string | null;
  value?: number;
  total_qty?: number;
  sellable_qty?: number;
}

export interface AllocFreezeView {
  symbol: string;
  reason: FreezeReason;
  side: "BUY" | "SELL" | "BOTH";
  ts_us: number;
}

export interface AllocCreditLockView {
  kind: "ORDER" | "ADMIN";
  holder_order_uid: number | null;
  admin_request_id: string | null;
  acquired_us: number;
}

export interface AllocCreditBlockView {
  reason: string;
  scope_key: string;
  severity: "TRANSIENT" | "MANUAL";
  blocked_ops: string[];
  evidence_key: string;
  actor: string;
  ts_us: number;
}

export interface AllocCreditContractView {
  contract_key: string;
  owner: string | null;
  symbol: string;
  open_day: string | null;
  due_day: string | null;
  state: "OPEN" | "CLOSED" | "DISPUTED";
  principal_e4: number;
  interest_e4: number;
  fee_e4: number;
  margin_bp: number | null;
  version: number;
  last_fact_id: number;
}

export interface AllocCreditOwnerView {
  fin_limit_e4: number | null;
  principal_debt_e4: number | null;
  interest_e4: number | null;
  fee_e4: number | null;
  pending_net_e4: number | null;
  free_limit_e4: number | null;
  cover_e4: number | null;
}

export interface AllocCreditAccountView {
  fin_quota_available_e4: number | null;
  available_margin_e4: number | null;
  maintenance_ratio_bp: number | null;
}

export interface AllocCreditUnassignedView {
  u_cash_e4: number | null;
  u_limit_e4: number | null;
  u_principal_e4: number | null;
  u_interest_e4: number | null;
  u_fee_e4: number | null;
  missing_compact_ids: string[];
}

export type CreditEvidenceClass = "BROKER" | "TEST";

export interface CreditCapEntryView {
  value: unknown;
  evidence_key: string;
  evidence_class: CreditEvidenceClass;
  broker?: string | null;
  account_type?: string;
  terminal_ver?: string | null;
  valid_until?: number | null;
}

export interface CreditTestModeView {
  max_fin_limit_e4: number;
  max_order_notional_e4: number;
  expires_us: number;
}

export interface CreditThresholdsView {
  block_bp: number;
  emergency_bp: number;
  warn_bp: number;
  margin_bp_default: number;
  buffer_e4: number;
  due_warn_days: number;
}

export interface CreditFlowWmView {
  mode?: string;
  cutoff_us?: number;
  t2_us?: number;
  snapshot_key?: string;
  [k: string]: unknown;
}

export interface CreditUnsettledOrderView {
  order_uid: number;
  strategy_id: string;
  symbol: string;
  biz: string;
  side: string;
  state: string;
  state_source: string;
  qty: number;
  filled_qty: number;
  price_e4: number;
  amount_e4: number | null;
  credit_phase: string;
  proved_debit_e4: number;
  proved_not_exec_e4: number;
  proved_financed_e4: number;
  proved_financed_qty: number;
  unproven_qty: number;
  created_us: number;
  updated_us: number;
}

export interface CreditPreflightSuggestedCap {
  value: unknown;
  source: string;
  why: string;
}

export interface CreditPreflightCompactView {
  compact_id: string;
  symbol: string;
  principal_e4: number | null;
  interest_e4: number | null;
  open_date: string | null;
  due_date: string | null;
  due_soon: boolean;
  overdue: boolean;
}

export interface CreditPreflightExistingDebt {
  total_debt_e4: number | null;
  compacts: CreditPreflightCompactView[];
  adopt_ids: string[];
  requires_debt_owner: boolean;
}

export interface CreditPreflightResp {
  account_id: string;
  account_type: "CREDIT";
  alloc_state: string | null;
  broker: {
    total_debt_e4: number | null;
    fin_debt_e4: number | null;
    slo_debt_e4: number | null;
    open_compacts: number | null;
    fin_quota_max_e4: number | null;
    fin_quota_available_e4: number | null;
  };
  snapshot: {
    status: "VALID" | "RETRY" | "BLOCK";
    reasons: string[];
    t2_us: number | null;
    age_ms: number | null;
  };
  flow: {
    mode: string;
    cutoff_us: number | null;
    gap: boolean;
  };
  open_orders: {
    non_terminal: number;
    unproven: number;
  };
  existing_debt?: CreditPreflightExistingDebt;
  pre_enable_external_today: {
    orders: number;
    trades: number;
    order_ids: string[];
    trade_ids: string[];
  };
  suggested_caps: Record<string, CreditPreflightSuggestedCap>;
  blockers: string[];
  can_enable: boolean;
}

export interface AllocCreditSummaryView {
  stage: "S0" | "S1" | null;
  debt_owner: string | null;
  risk_rev: number;
  caps_version: number;
  snapshot_key: string | null;
  ready: boolean;
  caps?: Record<string, unknown> | null;
  has_test_evidence?: boolean;
  test_evidence_fields?: string[];
  test_mode?: CreditTestModeView | null;
  flow_mode?: string | null;
  flow_wm?: CreditFlowWmView | null;
  thresholds?: CreditThresholdsView | null;
  lock: AllocCreditLockView | null;
  blocks: AllocCreditBlockView[];
  block_reasons: string[];
  contracts: AllocCreditContractView[];
  unsettled_orders?: CreditUnsettledOrderView[];
  owners: Record<string, AllocCreditOwnerView>;
  account: AllocCreditAccountView;
  unassigned: AllocCreditUnassignedView;
}

export interface AccountAllocationsResp {
  account_id: string;
  account_type?: "STOCK" | "CREDIT";
  enabled: boolean;
  state: "ENABLING" | "ACTIVE" | "DISABLING" | "DISABLED";
  account_day?: string;
  config_rev?: number;
  members_version?: number;
  fee_ver?: number;
  config?: Record<string, unknown>;
  owners: AllocOwnerView[];
  unassigned: AllocUnassignedView | null;
  deficits: AllocDeficitView[];
  freezes: AllocFreezeView[];
  credit?: AllocCreditSummaryView | null;
}

export const allocationsApi = {
  get: (acc: string, signal?: AbortSignal) =>
    request<AccountAllocationsResp>("GET", `/accounts/${encodeURIComponent(acc)}/allocations`, undefined, signal).then(
      (r) => r.data,
    ),

  enable: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      owners: string[];
      fee_ver?: number | null;
      config?: Record<string, unknown>;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/enable`,
      body,
    ).then((r) => r.data),

  disable: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      expected_members_version: number;
      confirm_traders: string[];
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/disable`,
      body,
    ).then((r) => r.data),

  cancelEnable: (
    acc: string,
    body: { confirm_account_id: string; expected_members_version: number; request_id: string; actor: string },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/cancel-enable`,
      body,
    ).then((r) => r.data),

  addOwner: (
    acc: string,
    body: { confirm_account_id: string; expected_members_version: number; sid: string; request_id: string; actor: string },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/add-owner`,
      body,
    ).then((r) => r.data),

  retireOwner: (
    acc: string,
    body: { confirm_account_id: string; expected_members_version: number; sid: string; request_id: string; actor: string },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/retire-owner`,
      body,
    ).then((r) => r.data),

  reactivateOwner: (
    acc: string,
    body: { confirm_account_id: string; expected_members_version: number; sid: string; request_id: string; actor: string },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/reactivate-owner`,
      body,
    ).then((r) => r.data),

  transfer: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      kind: "cash" | "position";
      from_owner: string;
      to_owner: string;
      amount_e4?: number;
      symbol?: string | null;
      sellable_qty?: number;
      locked_qty?: number;
      cost_e4?: number | null;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/transfer`,
      body,
    ).then((r) => r.data),

  adjust: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      owner: string;
      symbol?: string | null;
      cash_delta_e4?: number;
      qty_delta?: number;
      sellable_delta?: number;
      cost_delta_e4?: number;
      note: string;
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/adjust`,
      body,
    ).then((r) => r.data),

  corpAction: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      symbol: string;
      record_day: string;
      bonus_num?: number;
      bonus_den?: number;
      dividend_e4_per_share?: number;
      note?: string;
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/corp-action`,
      body,
    ).then((r) => r.data),

  unfreeze: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      symbol: string;
      reason: FreezeReason;
      note?: string;
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/unfreeze`,
      body,
    ).then((r) => r.data),

  settleOrder: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      order_uid: number;
      manual_qty: number;
      manual_amount_e4: number;
      note: string;
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/settle-order`,
      body,
    ).then((r) => r.data),

  reconcile: (acc: string, body: { confirm_account_id: string; actor: string }) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/reconcile`,
      body,
    ).then((r) => r.data),

  updateConfig: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      expected_alloc_config_rev: number;
      fee_ver: number;
      config: Record<string, unknown>;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<Record<string, unknown>>(
      "PUT",
      `/accounts/${encodeURIComponent(acc)}/allocations/config`,
      body,
    ).then((r) => r.data),

  creditContracts: (
    acc: string,
    params?: { owner?: string; include_closed?: boolean },
    signal?: AbortSignal,
  ) => {
    const qs = new URLSearchParams();
    if (params?.owner) qs.set("owner", params.owner);
    if (params?.include_closed) qs.set("include_closed", "true");
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return request<{ items: AllocCreditContractView[] }>(
      "GET",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/contracts${suffix}`,
      undefined,
      signal,
    ).then((r) => r.data);
  },

  creditLimitTransfer: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      from_owner: string;
      to_owner: string;
      amount_e4: number;
      expected_risk_rev?: number | null;
      expected_snapshot_key?: string | null;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/limit-transfer`,
      body,
    ).then((r) => r.data),

  creditUnblock: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      reason: string;
      scope_key: string;
      expected_risk_rev?: number | null;
      expected_snapshot_key?: string | null;
      actor: string;
      note?: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/unblock`,
      body,
    ).then((r) => r.data),

  creditSwitchDebtOwner: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      new_debt_owner: string | null;
      expected_risk_rev?: number | null;
      expected_snapshot_key?: string | null;
      actor: string;
      note?: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/debt-owner`,
      body,
    ).then((r) => r.data),

  creditPreflight: (acc: string, signal?: AbortSignal) =>
    request<CreditPreflightResp>(
      "GET",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/preflight`,
      undefined,
      signal,
    ).then((r) => r.data),

  creditEnable: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      owners: string[];
      caps: Record<string, unknown>;
      ack_text: string;
      debt_owner?: string | null;
      fee_ver?: number | null;
      config?: Record<string, unknown>;
      test_mode?: CreditTestModeView | null;
      expected_adopt_ids?: string[];
      account_day?: string | null;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/enable`,
      body,
    ).then((r) => r.data),

  creditUpdateCaps: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      expected_caps_version: number;
      caps: Record<string, unknown>;
      test_mode?: CreditTestModeView | null;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<Record<string, unknown>>(
      "PUT",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/caps`,
      body,
    ).then((r) => r.data),

  creditDisable: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      expected_members_version: number;
      confirm_traders: string[];
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/disable`,
      body,
    ).then((r) => r.data),

  creditRecordFact: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      fact_key: string;
      kind: string;
      note: string;
      order_uid?: number | null;
      corrects_fact_id?: number | null;
      source?: Record<string, unknown>;
      legs?: Array<Record<string, unknown>>;
      new_contract?: Record<string, unknown> | null;
      close_contract_key?: string | null;
      expected_risk_rev?: number | null;
      expected_snapshot_key?: string | null;
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/facts`,
      body,
    ).then((r) => r.data),

  creditSettleOrder: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      order_uid: number;
      note: string;
      fact_key?: string | null;
      source?: Record<string, unknown>;
      legs?: Array<Record<string, unknown>>;
      close_contract_key?: string | null;
      expected_risk_rev?: number | null;
      expected_snapshot_key?: string | null;
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/credit/settle-order`,
      body,
    ).then((r) => r.data),
};
