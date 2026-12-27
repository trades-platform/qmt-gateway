import { useCallback, useEffect, useMemo, useState, type ReactNode } from "react";
import { createBrowserRouter, Navigate, Outlet, RouterProvider } from "react-router-dom";

import { api, captureHashToken, getToken, onUnauthorized } from "./api/client";
import type { AccountView, AgentView, HealthView } from "./api/types";
import { NAV } from "./nav";
import {
  SettingsDialogContext,
  ShellContext,
  useShell,
  type SettingsDialogState,
  type ShellState,
} from "./shell/context";
import { QuoteFallbackNotice } from "./shell/QuoteFallbackNotice";
import { SideNav } from "./shell/SideNav";
import { FALLBACK_SECTION } from "./shell/settings/sectionIds";
import { DEFAULT_SETTINGS_SECTION } from "./shell/settings/sections";
import { SystemSettingsDialog } from "./shell/settings/SystemSettingsDialog";
import { TokenGate } from "./shell/TokenGate";
import { TopBar } from "./shell/TopBar";
import { ToastHost } from "./ui/Toast";

const AGENT_KEY = "qgw.wb.agent";
const ACCOUNT_KEY = "qgw.wb.account";
const POLL_MS = 2000;

function readStorage(key: string): string | null {
  try {
    return localStorage.getItem(key);
  } catch {
    return null;
  }
}

function writeStorage(key: string, value: string): void {
  try {
    localStorage.setItem(key, value);
  } catch {
    /* ignore */
  }
}

function Layout(): ReactNode {
  const { health } = useShell();
  const [settingsSection, setSettingsSection] = useState<string | null>(null);
  const closeSettings = useCallback(() => setSettingsSection(null), []);
  const dialog = useMemo<SettingsDialogState>(
    () => ({
      isOpen: settingsSection !== null,
      open: (section) => setSettingsSection(section ?? DEFAULT_SETTINGS_SECTION),
    }),
    [settingsSection],
  );
  return (
    <SettingsDialogContext.Provider value={dialog}>
      <div className="app-shell">
        <TopBar />
        {health?.quote_fallback && (
          <QuoteFallbackNotice status={health.quote_fallback} onOpen={() => dialog.open(FALLBACK_SECTION)} />
        )}
        <div className="app-body">
          <SideNav onOpenSettings={() => dialog.open()} />
          <main className="app-main">
            <Outlet />
          </main>
        </div>
        {settingsSection !== null && (
          <SystemSettingsDialog initialSection={settingsSection} onClose={closeSettings} />
        )}
      </div>
    </SettingsDialogContext.Provider>
  );
}

const router = createBrowserRouter([
  {
    path: "/",
    element: <Layout />,
    children: [
      { index: true, element: <Navigate to="/workbench" replace /> },
      ...NAV.map((n) => ({ path: n.path, element: n.element, children: n.children })),
      { path: "*", element: <Navigate to="/workbench" replace /> },
    ],
  },
]);

export function App(): ReactNode {
  const [needsToken, setNeedsToken] = useState<boolean>(() => getToken() === null);
  const [health, setHealth] = useState<HealthView | null>(null);
  const [agents, setAgents] = useState<AgentView[]>([]);
  const [accounts, setAccounts] = useState<AccountView[]>([]);
  const [agentId, setAgentIdState] = useState<string | null>(() => readStorage(AGENT_KEY));
  const [accountId, setAccountIdState] = useState<string | null>(() => readStorage(ACCOUNT_KEY));

  // 任何 401 → 弹出 TokenGate
  useEffect(() => onUnauthorized(() => setNeedsToken(true)), []);

  const refresh = useCallback((): void => {
    if (getToken() === null) return;
    void Promise.allSettled([api.health(), api.agents(), api.accounts()]).then(([h, g, a]) => {
      if (h.status === "fulfilled") setHealth(h.value);
      if (g.status === "fulfilled") setAgents(g.value.agents);
      if (a.status === "fulfilled") setAccounts(a.value.accounts);
    });
  }, []);

  // 2000ms 并行轮询；document.hidden 暂停
  useEffect(() => {
    if (needsToken) return;
    refresh();
    const timer = window.setInterval(() => {
      if (!document.hidden) refresh();
    }, POLL_MS);
    const onVis = (): void => {
      if (!document.hidden) refresh();
    };
    document.addEventListener("visibilitychange", onVis);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", onVis);
    };
  }, [needsToken, refresh]);

  // Agent 选择失效时回退到首个
  useEffect(() => {
    if (agents.length === 0) return;
    if (agentId === null || !agents.some((a) => a.agent_id === agentId)) {
      const first = agents[0]!;
      setAgentIdState(first.agent_id);
      writeStorage(AGENT_KEY, first.agent_id);
    }
  }, [agents, agentId]);

  // 账户下拉只列所选 Agent 的账户；切 Agent 自动选其首个账户
  useEffect(() => {
    if (agentId === null) return;
    const scoped = accounts.filter((a) => a.agent_id === agentId);
    if (scoped.length === 0) return;
    if (accountId === null || !scoped.some((a) => a.account_id === accountId)) {
      const first = scoped[0]!;
      setAccountIdState(first.account_id);
      writeStorage(ACCOUNT_KEY, first.account_id);
    }
  }, [accounts, agentId, accountId]);

  const setAgentId = useCallback((id: string) => {
    setAgentIdState(id);
    writeStorage(AGENT_KEY, id);
  }, []);
  const setAccountId = useCallback((id: string) => {
    setAccountIdState(id);
    writeStorage(ACCOUNT_KEY, id);
  }, []);

  const shell = useMemo<ShellState>(
    () => ({
      health,
      agents,
      accounts,
      agentId,
      accountId,
      setAgentId,
      setAccountId,
      agent: agents.find((a) => a.agent_id === agentId) ?? null,
      account: accounts.find((a) => a.account_id === accountId) ?? null,
      hasToken: !needsToken,
      refresh,
    }),
    [health, agents, accounts, agentId, accountId, setAgentId, setAccountId, needsToken, refresh],
  );

  return (
    <ShellContext.Provider value={shell}>
      <RouterProvider router={router} />
      <ToastHost />
      {needsToken && (
        <TokenGate
          onDone={() => {
            setNeedsToken(false);
            refresh();
          }}
        />
      )}
    </ShellContext.Provider>
  );
}

export function bootstrap(): void {
  captureHashToken();
}
