/* 列表页与详情页共享的策略数据和操作，由 StrategiesLayout 提供。 */

import { createContext, useContext, type MutableRefObject } from "react";

import type { PerfWindowKey, StrategiesListResp, StrategySummaryView } from "../../api/strategies";

import type { PerfSelection, PerfState } from "./perf";
import type { PnlState } from "./pnl";
import type { ConfirmableAction } from "./StrategyDialogs";
import type { StrategyEntriesState } from "./strategyEntries";
import type { StrategyFilter, StrategyFilterFacts } from "./strategyFilter";

export interface StrategiesState {
  data: StrategiesListResp | null;
  loading: boolean;
  safeMode: boolean;
  /** 正在提交操作的策略；`*` 表示批量恢复 */
  busySid: string | null;
  error: string | null;
  /** 最近一次轮询失败：`data` 是旧数据，不能据此判断能否停机 */
  pollFailed: boolean;
  perf: PerfState;
  /** 由 `perf` 派生，只含金额 */
  pnl: PnlState;
  /** 组合业绩面板的选择；进详情再返回时保留。窗口同时作用于列表 */
  perfGroup: PerfSelection;
  setPerfGroup: (g: PerfSelection) => void;
  perfWindow: PerfWindowKey;
  setPerfWindow: (w: PerfWindowKey) => void;
  entries: StrategyEntriesState;
  refresh: () => void;

  selectedRestoreSids: ReadonlySet<string>;
  toggleRestoreSid: (sid: string) => void;
  restoreSelected: () => void;
  /** 列表页离开时的滚动位置，返回时恢复 */
  listScroll: MutableRefObject<number>;
  /** 列表筛选；进详情再返回时保留 */
  listFilter: StrategyFilter;
  setListFilter: (f: StrategyFilter) => void;
  filterFacts: StrategyFilterFacts;
  /** 列表此刻显示的策略，也是「当前筛选」组合的成员 */
  shown: readonly StrategySummaryView[];

  openStopAll: () => void;
  openCreate: () => void;
  openConfirm: (s: StrategySummaryView, action: ConfirmableAction) => void;
  openRename: (s: StrategySummaryView) => void;
  openEdit: (s: StrategySummaryView) => void;
  openLimits: (s: StrategySummaryView) => void;
  openCredential: (s: StrategySummaryView) => void;
  resume: (s: StrategySummaryView) => void;
  cancelApply: (s: StrategySummaryView) => void;
  toggleArchive: (s: StrategySummaryView) => void;
}

export const StrategiesContext = createContext<StrategiesState | null>(null);

export function useStrategies(): StrategiesState {
  const ctx = useContext(StrategiesContext);
  if (!ctx) throw new Error("useStrategies 必须在 StrategiesLayout 内使用");
  return ctx;
}

/** 组合的历史收益。策略 ID 不能含 `~`，所以不会与任何策略的详情页重名。 */
export const PORTFOLIO_PATH = "/strategies/~portfolio";

export function strategyPath(sid: string, tab?: string): string {
  return `/strategies/${encodeURIComponent(sid)}${tab ? `?tab=${tab}` : ""}`;
}
