/* 共享账户分账前端 API 客户端。 */

import { request } from "./client";
import type { ReclaimedView } from "./strategies";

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
  fin_debt_e4?: number;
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
  /** 还能分给策略的金额：普通账户为剩余现金；两融账户含可融资额度，不等于可转出的现金 */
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

export interface CreditThresholdsView {
  r_min_bp: number;
  warn_bp: number;
  due_warn_days: number;
}

export interface CreditCompactView {
  compact_id: string;
  kind: string;
  symbol: string;
  principal_e4: number | null;
  interest_e4: number | null;
  open_date: string | null;
  due_date: string | null;
  due_soon: boolean;
  overdue: boolean;
}

export interface CreditDeviationAlertView {
  code: string;
  level: string;
  maint_bp?: number | null;
  r_min_bp?: number | null;
  warn_bp?: number | null;
  strategy_fin_debt_e4?: number | null;
  broker_fin_debt_e4?: number | null;
  claims_e4?: number | null;
  actual_e4?: number | null;
  inflight_buy_e4?: number | null;
  gap_e4?: number | null;
  tolerance_e4?: number | null;
  count?: number;
}

export interface AllocCreditOwnerView {
  fin_debt_e4: number | null;
  principal_debt_e4: number | null;
  interest_e4: number | null;
  fee_e4: number | null;
}

export interface AllocCreditAccountView {
  total_asset_e4: number | null;
  total_debt_e4: number | null;
  available_cash_e4: number | null;
  fin_quota_available_e4: number | null;
  available_margin_e4: number | null;
  maintenance_ratio_bp: number | null;
  broker_maintenance_ratio_bp: number | null;
  delta_l_max_e4: number | null;
  capacity_e4: number | null;
  sum_strategy_fin_debt_e4: number | null;
  has_slo: boolean;
  fin_compact_count: number;
  fin_principal_sum_e4: number | null;
  fin_interest_sum_e4: number | null;
}

export interface AllocCreditSummaryView {
  ready: boolean;
  thresholds: CreditThresholdsView;
  owners: Record<string, AllocCreditOwnerView>;
  compacts: CreditCompactView[];
  due_soon_compacts: CreditCompactView[];
  deviation_alerts: CreditDeviationAlertView[];
  account: AllocCreditAccountView;
  risk_rev?: number;
  block_reasons?: string[];
}

export interface AccountAllocationsResp {
  account_id: string;
  account_type?: "STOCK" | "CREDIT";
  enabled: boolean;
  state: "ENABLING" | "ACTIVE" | "DISABLING" | "DISABLED";
  account_day?: string;
  config_rev?: number;
  members_version?: number;
  fee_ver?: number | null;
  config?: Record<string, unknown>;
  owners: AllocOwnerView[];
  unassigned: AllocUnassignedView | null;
  deficits: AllocDeficitView[];
  credit?: AllocCreditSummaryView | null;
  default_confirm_traders?: string[];
}

export type FeeSource = "OPERATOR" | "DEFAULT" | "LEGACY";

export interface FeeTierParamsInput {
  commission_ppm: number;
  min_commission_e4: number;
  stamp_duty_ppm: number;
  transfer_fee_ppm: number;
}

export interface FeeTierView extends FeeTierParamsInput {
  fee_ver: number | null;
}

export interface AccountFeeTiersInput {
  stock: FeeTierParamsInput;
  fund: FeeTierParamsInput;
  bond: FeeTierParamsInput;
}

export interface AccountFeeTiersView {
  stock: FeeTierView;
  fund: FeeTierView;
  bond: FeeTierView;
}

export interface AccountFeeHistoryItemView {
  rev: number;
  source: FeeSource;
  tiers: AccountFeeTiersView;
  actor: string;
  note: string | null;
  created_us: number;
}

export interface AccountFeesResp {
  account_id: string;
  account_type: "STOCK" | "CREDIT";
  configured: boolean;
  rev: number;
  source: FeeSource;
  tiers: AccountFeeTiersView;
  actor: string | null;
  note: string | null;
  created_us: number | null;
  history?: AccountFeeHistoryItemView[];
}

export interface AllocEnableHoldingInput {
  symbol: string;
  qty: number;
  sellable_qty: number;
  cost_e4?: number | null;
}

export interface AllocEnableMemberInput {
  sid: string;
  cash_e4: number;
  holdings: AllocEnableHoldingInput[];
}

export interface AllocPrecheckItemView {
  code: string;
  ok: boolean;
  need_e4: number | null;
  have_e4: number | null;
  detail: string;
}

export interface AllocPrecheckResp {
  account_id: string;
  account_type: "STOCK" | "CREDIT";
  ok: boolean;
  items: AllocPrecheckItemView[];
  warnings: string[];
  external_open_orders?: {
    count: number;
    symbols: string[];
    message?: string;
  };
  available_cash_e4: number | null;
  delta_l_max_e4: number | null;
  capacity_e4: number | null;
  total_requested_cash_e4: number | null;
  existing_claimed_cash_e4?: number | null;
  remaining_capacity_e4?: number | null;
  broker_positions: Array<{
    symbol: string;
    total_qty: number;
    available_qty: number;
    remaining_total_qty?: number;
    remaining_available_qty?: number;
    cost_price_e4: number | null;
  }>;
  credit_overview?: {
    total_asset_e4: number | null;
    total_debt_e4: number | null;
    fin_debt_e4: number | null;
    slo_debt_e4: number | null;
    fin_quota_available_e4: number | null;
    computed_maint_bp: number | null;
    fin_compact_count: number;
    fin_principal_sum_e4: number | null;
    fin_interest_sum_e4: number | null;
    has_slo: boolean;
  };
}

export const allocationsApi = {
  get: (acc: string, signal?: AbortSignal) =>
    request<AccountAllocationsResp>("GET", `/accounts/${encodeURIComponent(acc)}/allocations`, undefined, signal).then(
      (r) => r.data,
    ),

  getFees: (acc: string, signal?: AbortSignal) =>
    request<AccountFeesResp>("GET", `/accounts/${encodeURIComponent(acc)}/fees`, undefined, signal).then((r) => r.data),

  updateFees: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      expected_rev: number;
      tiers: AccountFeeTiersInput;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<AccountFeesResp>("PUT", `/accounts/${encodeURIComponent(acc)}/fees`, body).then((r) => r.data),

  precheck: (
    acc: string,
    body: {
      members: AllocEnableMemberInput[];
      config?: Record<string, unknown>;
      r_min_bp?: number | null;
    },
  ) =>
    request<AllocPrecheckResp>(
      "POST",
      `/accounts/${encodeURIComponent(acc)}/allocations/precheck`,
      body,
    ).then((r) => r.data),

  enable: (
    acc: string,
    body: {
      confirm_account_id: string;
      request_id: string;
      owners?: string[];
      members?: AllocEnableMemberInput[];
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
    body: {
      confirm_account_id: string;
      expected_members_version: number;
      reclaim_owner_version: number;
      sid: string;
      request_id: string;
      actor: string;
    },
  ) =>
    request<{
      account_id: string;
      sid: string;
      state: string;
      members_version: number;
      reclaimed?: ReclaimedView;
    }>("POST", `/accounts/${encodeURIComponent(acc)}/allocations/retire-owner`, body).then((r) => r.data),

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
      debt_delta_e4?: number;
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
      fee_ver?: number | null;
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
};
