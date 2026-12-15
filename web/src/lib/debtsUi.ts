/* Workbench 模式 3 · 信用负债纯函数状态机与文案格式（Issue #34）。 */

import type { AccountView, ApiError, DebtsResp } from "../api/types";
import { fmtEpochUs } from "./format";

export interface DebtsFetchError {
  accountId: string;
  status: number;
  code: string;
  msg: string;
}

export interface DebtsViewInput {
  account: AccountView | null;
  loading: boolean;
  data: DebtsResp | null;
  error: DebtsFetchError | null;
}

export type DebtsViewState =
  | { kind: "no-account"; message: string }
  | { kind: "not-credit"; accountId: string; brokerMask: string; message: string }
  | { kind: "loading"; accountId: string; brokerMask: string }
  | { kind: "error"; accountId: string; brokerMask: string; status: number; code: string; msg: string }
  | { kind: "empty"; data: DebtsResp; refreshing: boolean; message: string }
  | { kind: "ready"; data: DebtsResp; refreshing: boolean }
  | { kind: "stale"; data: DebtsResp; reason: ApiError | null; empty: boolean; refreshing: boolean };

const HARD_ERROR_STATUS = new Set([401, 403, 404]);

/**
 * 纯函数视图状态机：严格按当前选中账户过滤 data 与 error（防止切账户串台），覆盖全部 7 种展示态。
 */
export function debtsViewState(input: DebtsViewInput): DebtsViewState {
  const { account, loading, data, error } = input;
  if (!account) {
    return { kind: "no-account", message: "请在顶部选择信用账户（CREDIT）查看两融负债合约" };
  }
  if (account.account_type !== "CREDIT") {
    return {
      kind: "not-credit",
      accountId: account.account_id,
      brokerMask: account.broker_account_mask,
      message: "普通账户无两融负债",
    };
  }

  // 防串台：同时丢弃不属于当前选中账户的历史响应与历史错误
  const activeData = data && data.account_id === account.account_id ? data : null;
  const activeError = error && error.accountId === account.account_id ? error : null;
  if (activeData && activeData.status === "NOT_CREDIT") {
    return {
      kind: "not-credit",
      accountId: account.account_id,
      brokerMask: activeData.broker_account_mask,
      message: "普通账户无两融负债",
    };
  }

  if (
    activeError !== null &&
    (activeData === null || activeError.code === "E_FORBIDDEN" || HARD_ERROR_STATUS.has(activeError.status))
  ) {
    return {
      kind: "error",
      accountId: account.account_id,
      brokerMask: account.broker_account_mask,
      status: activeError.status,
      code: activeError.code,
      msg: activeError.msg,
    };
  }

  if (activeData === null) {
    return {
      kind: "loading",
      accountId: account.account_id,
      brokerMask: account.broker_account_mask,
    };
  }

  if (activeData.status === "STALE" || activeError !== null) {
    const reason: ApiError | null =
      activeData.stale_reason ??
      (activeError ? { code: activeError.code, msg: activeError.msg, data: null } : null);
    return {
      kind: "stale",
      data: activeData,
      reason,
      empty: activeData.debts.length === 0,
      refreshing: loading,
    };
  }

  if (activeData.debts.length === 0) {
    return {
      kind: "empty",
      data: activeData,
      refreshing: loading,
      message: "无未了结两融合约",
    };
  }

  return {
    kind: "ready",
    data: activeData,
    refreshing: loading,
  };
}

/** 毫秒缓存年龄 → 人类可读中文秒/分描述。 */
export function formatAgeLabel(ageMs: number | null | undefined): string {
  if (ageMs === null || ageMs === undefined || !Number.isFinite(ageMs)) return "--";
  const sec = Math.max(0, Math.round(ageMs / 1000));
  if (sec < 60) return `${sec} 秒前`;
  const min = Math.floor(sec / 60);
  const rem = sec % 60;
  return rem === 0 ? `${min} 分前` : `${min} 分 ${rem} 秒前`;
}

/** STALE 告警条文案：标明离线/降级原因、缓存时刻与滞后时间。 */
export function staleBannerText(data: DebtsResp, reason: ApiError | null): string {
  const timeStr = fmtEpochUs(data.obs_us, "time");
  const ageStr = formatAgeLabel(data.age_ms);
  const code = reason?.code ?? "STALE";
  const prefix = code === "E_AGENT_OFFLINE" ? "Agent 离线" : "数据非最新";
  return `${prefix}：显示 ${timeStr} 缓存（${ageStr}）· ${code}`;
}
