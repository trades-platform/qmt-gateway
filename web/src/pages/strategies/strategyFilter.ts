/* 策略列表筛选：纯前端、纯函数，不影响全局操作与收益合计的口径。 */

import type { StrategySummaryView } from "../../api/strategies";

import { procState } from "./helpers";

export type StrategyScope = "active" | "archived" | "all";
export type StrategyStatusGroup = "running" | "idle" | "problem";

export interface StrategyFilter {
  scope: StrategyScope;
  query: string;
  status: "" | StrategyStatusGroup | "risk_paused";
  /** `none`：未指定模式 */
  mode: "" | "live" | "paper" | "observe" | "none";
  /** `none`：未配置托管方式 */
  kind: "" | "managed" | "external_host" | "unmanaged_sdk" | "none";
  /** 空、`UNASSIGNED_ACCOUNT` 或账户 ID */
  account: string;
}

export interface StrategyFilterMeta {
  /** 各范围的策略数，不受其他条件影响 */
  scope: Record<StrategyScope, number>;
  /** 应用除状态外的全部条件后，各状态的策略数 */
  status: Record<StrategyFilter["status"], number>;
  /** 全部策略中出现过的取值 */
  modes: ReadonlySet<string>;
  kinds: ReadonlySet<string>;
  accounts: ReadonlySet<string>;
  /** 当前没有显示出来的异常策略数 */
  hiddenProblems: number;
}

export const UNASSIGNED_ACCOUNT = "__unassigned__";

export const DEFAULT_STRATEGY_FILTER: StrategyFilter = {
  scope: "active",
  query: "",
  status: "",
  mode: "",
  kind: "",
  account: "",
};

const BUSY_STATES: readonly string[] = ["RUNNING", "STARTING", "STOPPING", "RESTART_WAIT"];

/** 风控暂停、待重启不算异常，仍归入运行中；已归档的策略没有分组。 */
export function strategyStatusGroup(s: StrategySummaryView): StrategyStatusGroup | null {
  if (s.state === "ARCHIVED") return null;
  const proc = procState(s);
  if (s.state === "INVALID" || proc === "FAILED" || proc === "BACKOFF") return "problem";
  if (BUSY_STATES.includes(proc) || (s.kind !== "managed" && s.connected)) return "running";
  return "idle";
}

function matchesExceptStatus(s: StrategySummaryView, f: StrategyFilter): boolean {
  if (f.scope !== "all" && (s.state === "ARCHIVED") !== (f.scope === "archived")) return false;
  if (f.mode !== "" && (s.mode ?? "none") !== f.mode) return false;
  if (f.kind !== "" && (s.kind ?? "none") !== f.kind) return false;
  if (f.account === UNASSIGNED_ACCOUNT && s.allowed_accounts.length > 0) return false;
  if (f.account !== "" && f.account !== UNASSIGNED_ACCOUNT && !s.allowed_accounts.includes(f.account)) return false;
  const text = [s.sid, s.display_name ?? "", s.entry ?? ""].join("\n").toLowerCase();
  return f.query
    .toLowerCase()
    .split(/\s+/)
    .every((word) => text.includes(word));
}

function matchesStatus(s: StrategySummaryView, status: StrategyFilter["status"]): boolean {
  if (status === "") return true;
  if (status === "risk_paused") return s.state !== "ARCHIVED" && s.risk_paused;
  return strategyStatusGroup(s) === status;
}

/** 保持原有顺序，已归档的排在最后。 */
export function filterStrategies(items: readonly StrategySummaryView[], f: StrategyFilter): StrategySummaryView[] {
  const hit = items.filter((s) => matchesExceptStatus(s, f) && matchesStatus(s, f.status));
  return [...hit.filter((s) => s.state !== "ARCHIVED"), ...hit.filter((s) => s.state === "ARCHIVED")];
}

/** 范围是视图，不算筛选条件。 */
export function hasActiveFilter(f: StrategyFilter): boolean {
  return f.query.trim() !== "" || f.status !== "" || f.mode !== "" || f.kind !== "" || f.account !== "";
}

/** 已归档的策略没有运行状态，切过去时清空状态条件。 */
export function withScope(f: StrategyFilter, scope: StrategyScope): StrategyFilter {
  return { ...f, scope, status: scope === "archived" ? "" : f.status };
}

export function clearFilters(f: StrategyFilter): StrategyFilter {
  return { ...DEFAULT_STRATEGY_FILTER, scope: f.scope };
}

export function filterMeta(
  items: readonly StrategySummaryView[],
  shown: readonly StrategySummaryView[],
  f: StrategyFilter,
): StrategyFilterMeta {
  const archived = items.filter((s) => s.state === "ARCHIVED").length;
  const pool = items.filter((s) => matchesExceptStatus(s, f));
  const count = (status: StrategyFilter["status"]): number => pool.filter((s) => matchesStatus(s, status)).length;
  const shownSids = new Set(shown.map((s) => s.sid));
  return {
    scope: { active: items.length - archived, archived, all: items.length },
    status: {
      "": pool.length,
      running: count("running"),
      idle: count("idle"),
      problem: count("problem"),
      risk_paused: count("risk_paused"),
    },
    modes: new Set(items.map((s) => s.mode ?? "none")),
    kinds: new Set(items.map((s) => s.kind ?? "none")),
    accounts: new Set(items.flatMap((s) => (s.allowed_accounts.length > 0 ? s.allowed_accounts : [UNASSIGNED_ACCOUNT]))),
    hiddenProblems: items.filter((s) => strategyStatusGroup(s) === "problem" && !shownSids.has(s.sid)).length,
  };
}
