/* 可扩展单导航壳层（§7.1）：首期仅 1 项。新增页面 = 在此追加一项。 */

import { createElement, type ReactNode } from "react";

import { AccountsPage } from "./pages/accounts/AccountsPage";
import { WorkbenchPage } from "./pages/workbench/WorkbenchPage";

export interface NavItem {
  path: string;
  label: string;
  icon: string;
  element: ReactNode;
}

export const NAV: NavItem[] = [
  { path: "/workbench", label: "联调与延时测试", icon: "⚡", element: createElement(WorkbenchPage) },
  { path: "/accounts", label: "账户发现与映射", icon: "🗂", element: createElement(AccountsPage) },
];
