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

export interface AccountAllocationsResp {
  account_id: string;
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
};
