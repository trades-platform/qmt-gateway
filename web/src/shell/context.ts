/* 壳层共享状态：轮询数据 + Agent/Account 选择。 */

import { createContext, useContext } from "react";

import type { AccountView, AgentView, HealthView } from "../api/types";

export interface ShellState {
  health: HealthView | null;
  agents: AgentView[];
  accounts: AccountView[];
  agentId: string | null;
  accountId: string | null;
  setAgentId: (id: string) => void;
  setAccountId: (id: string) => void;
  /** 当前选中 Agent（可能为 null） */
  agent: AgentView | null;
  /** 当前选中账户（可能为 null） */
  account: AccountView | null;
  /** 是否已持有访问令牌（TokenGate 登录完成后为 true） */
  hasToken: boolean;
  refresh: () => void;
}

/** 系统设置弹窗由 Layout 持有，页面可通过它直达某个分类。 */
export interface SettingsDialogState {
  isOpen: boolean;
  open: (section?: string) => void;
}

export const SettingsDialogContext = createContext<SettingsDialogState>({ isOpen: false, open: () => undefined });

export function useSettingsDialog(): SettingsDialogState {
  return useContext(SettingsDialogContext);
}

export const ShellContext = createContext<ShellState | null>(null);

export function useShell(): ShellState {
  const ctx = useContext(ShellContext);
  if (!ctx) throw new Error("useShell 必须在 ShellContext.Provider 内使用");
  return ctx;
}
