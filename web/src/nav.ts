/* 可扩展单导航壳层（§7.1）：首期仅 1 项。新增页面 = 在此追加一项。 */

import { createElement, type ReactNode } from "react";
import type { RouteObject } from "react-router-dom";

import { AllocationsPage } from "./pages/allocations/AllocationsPage";
import { MetricsPage } from "./pages/metrics/MetricsPage";
import { RestorePage } from "./pages/restore/RestorePage";
import { StrategyDetailPage } from "./pages/strategies/detail/StrategyDetailPage";
import { StrategiesLayout } from "./pages/strategies/StrategiesLayout";
import { PortfolioReturnsPage } from "./pages/strategies/returns/PortfolioReturnsPage";
import { StrategiesPage } from "./pages/strategies/StrategiesPage";
import { WorkbenchPage } from "./pages/workbench/WorkbenchPage";
import { WorkerDetailPage } from "./pages/workers/WorkerDetailPage";
import { WorkersLayout } from "./pages/workers/WorkersLayout";
import { WorkersPage } from "./pages/workers/WorkersPage";

export interface NavItem {
  path: string;
  label: string;
  icon: string;
  element: ReactNode;
  children?: RouteObject[];
}

export const NAV: NavItem[] = [
  { path: "/workbench", label: "联调与延时测试", icon: "⚡", element: createElement(WorkbenchPage) },
  {
    path: "/strategies",
    label: "策略控制与配置",
    icon: "▶",
    element: createElement(StrategiesLayout),
    // 固定子路径必须以 ~ 开头：策略 ID 只能用字母、数字和 _.-，可以叫 new 或 portfolio，但不可能含 ~
    children: [
      { index: true, element: createElement(StrategiesPage) },
      { path: "~portfolio", element: createElement(PortfolioReturnsPage) },
      { path: ":sid", element: createElement(StrategyDetailPage) },
    ],
  },
  {
    path: "/workers",
    label: "后台服务",
    icon: "⏱",
    element: createElement(WorkersLayout),
    children: [
      { index: true, element: createElement(WorkersPage) },
      { path: ":workerId", element: createElement(WorkerDetailPage) },
    ],
  },
  { path: "/metrics", label: "调用监控", icon: "∿", element: createElement(MetricsPage) },
  { path: "/allocations", label: "共享账户分账", icon: "⚖", element: createElement(AllocationsPage) },
  { path: "/restore", label: "备份恢复清单", icon: "🔒", element: createElement(RestorePage) },
];
