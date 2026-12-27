/* 详情页标签注册表：新增一个标签 = 新建一个组件并在此追加一项，顶栏和其他标签不用改。
 * id 会出现在网址 `?tab=<id>` 中，发布后不要改名。 */

import type { ComponentType } from "react";

import type { StrategySummaryView } from "../../../api/strategies";
import { isPendingRestart } from "../helpers";

import { ConfigTab } from "./ConfigTab";
import { LimitsTab } from "./LimitsTab";
import { LogsTab } from "./LogsTab";
import { OrdersTab } from "./OrdersTab";
import { OverviewTab } from "./OverviewTab";
import { PnlTab } from "./PnlTab";

/** 标签组件的入参；共享数据和操作用 `useStrategies()` 取。 */
export interface StrategyTabContext {
  s: StrategySummaryView;
}

export interface StrategyTab {
  id: string;
  label: string;
  /** 缺省为始终显示 */
  visible?: (ctx: StrategyTabContext) => boolean;
  /** 标签名旁的简短提示，null 不显示 */
  badge?: (ctx: StrategyTabContext) => string | null;
  /** 占满剩余高度并在内部滚动，而不是整页滚动 */
  fill?: boolean;
  Component: ComponentType<StrategyTabContext>;
}

export const STRATEGY_TABS: readonly StrategyTab[] = [
  { id: "overview", label: "概览", Component: OverviewTab },
  { id: "pnl", label: "收益", Component: PnlTab },
  { id: "orders", label: "委托与成交", Component: OrdersTab },
  { id: "logs", label: "日志", fill: true, Component: LogsTab },
  {
    id: "config",
    label: "配置与版本",
    badge: ({ s }) => (isPendingRestart(s) ? "待重启生效" : null),
    Component: ConfigTab,
  },
  { id: "limits", label: "限额与凭证", Component: LimitsTab },
];

export function visibleTabs(ctx: StrategyTabContext, tabs = STRATEGY_TABS): StrategyTab[] {
  return tabs.filter((t) => t.visible?.(ctx) ?? true);
}

/** 网址里的标签不存在或当前不可见时，回到第一个标签（概览）。 */
export function resolveTab(tabs: readonly StrategyTab[], id: string | null): StrategyTab {
  return tabs.find((t) => t.id === id) ?? tabs[0]!;
}
