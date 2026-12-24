/* 恢复锁核对清单与解锁前端 API 客户端（§5.3, R3 rule ①, B9/B10）。 */

import { request } from "./client";

export interface RestoreTargetGlobalView {
  batch_id?: string;
  paused: boolean;
  reason: string | null;
  actor?: string | null;
}

export interface RestoreItemView {
  id: string;
  batch_id: string;
  kind: "OP" | "PARTICIPANT" | "CREDENTIAL";
  item_key: string;
  ord: number;
  state: "OPEN" | "REDONE" | "DISCARDED" | "CONFIRMED" | "NA" | "DEFERRED";
  detail: Record<string, unknown>;
  actor: string | null;
  note: string | null;
  updated_us: number;
}

export interface RestoreIntentView {
  strategy_id: string;
  client_order_id: string;
  seq_epoch: string;
  account_id: string;
  symbol: string;
  side: "BUY" | "SELL";
  qty: number;
  price_e4: number;
  state: "OPEN" | "NOT_SENT" | "ACCOUNTED";
  actor: string | null;
  note: string | null;
  created_us: number;
  resolved_us: number | null;
}

export interface RestoreOrphanView {
  account_id: string;
  broker_trade_id: string;
  trading_day: string;
  symbol: string;
  side: "BUY" | "SELL";
  qty: number;
  price_e4: number;
  amount_e4: number;
}

export interface RestoreStatusResp {
  restore_pending: boolean;
  batch_id: string | null;
  batch_mismatch: boolean;
  batch_mismatch_reason: string | null;
  actual_global_paused: boolean;
  actual_global_reason: string | null;
  restore_prev_global: RestoreTargetGlobalView | null;
  restore_target_global: RestoreTargetGlobalView | null;
  self_audit_ok: boolean;
  self_audit_errors: string[];
  unreconciled_accounts: string[];
  unresolved_orphans_count: number;
  orphans?: RestoreOrphanView[];
  open_items_count: number;
  open_intents_count: number;
  can_unlock: boolean;
  items: RestoreItemView[];
  intents: RestoreIntentView[];
}

export interface ResolveItemResp {
  id: string;
  state: string;
  batch_id: string;
  credential_version?: number;
  secret?: string;
  result?: Record<string, unknown>;
}

export interface UnlockRestoreResp {
  unlocked: boolean;
  batch_id: string;
  global_paused: boolean;
  global_reason: string | null;
  deferred_strategies: string[];
}

export const restoreApi = {
  status: (signal?: AbortSignal) =>
    request<RestoreStatusResp>("GET", "/restore/status", undefined, signal).then((r) => r.data),

  resolveItem: (
    itemId: string,
    body: { action: string; batch_id?: string | null; note?: string | null; actor: string },
  ) =>
    request<ResolveItemResp>("POST", `/restore/items/${encodeURIComponent(itemId)}/resolve`, body).then((r) => r.data),

  resolveIntent: (
    sid: string,
    cid: string,
    body: { state: "NOT_SENT" | "ACCOUNTED"; note?: string | null; actor: string },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/restore/intents/${encodeURIComponent(sid)}/${encodeURIComponent(cid)}`,
      body,
    ).then((r) => r.data),

  acknowledgeOrphan: (
    accountId: string,
    brokerTradeId: string,
    body: { resolution: "EXTERNAL" | "ADJUSTED"; note: string; actor: string },
  ) =>
    request<Record<string, unknown>>(
      "POST",
      `/restore/orphans/${encodeURIComponent(accountId)}/${encodeURIComponent(brokerTradeId)}`,
      body,
    ).then((r) => r.data),

  unlock: (body: { confirm: string; batch_id?: string | null; actor: string }) =>
    request<UnlockRestoreResp>("POST", "/restore/unlock", body).then((r) => r.data),
};
