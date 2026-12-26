import type { ReactNode } from "react";

import { useShell } from "./context";
import { AccountPicker } from "./AccountPicker";
import { AgentPicker } from "./AgentPicker";
import { CleanupButton } from "./CleanupButton";
import { HealthBadge } from "./HealthBadge";

/** 48px 顶栏：左 节点健康｜中 Agent/Account 选择器｜右 撤掉测试挂单（仅存在未终态测试单时显示，常驻入口在工作台）。 */
export function TopBar(): ReactNode {
  const { health, agents, accounts, agentId, accountId, setAgentId, setAccountId } = useShell();
  const agentAccounts = accounts.filter((a) => a.agent_id === agentId);

  return (
    <header className="topbar">
      <HealthBadge health={health} />
      <div className="topbar-center">
        <AgentPicker agents={agents} value={agentId} onChange={setAgentId} />
        <AccountPicker accounts={agentAccounts} value={accountId} onChange={setAccountId} />
      </div>
      <div className="topbar-right">
        {(health?.open_wb_probe_orders ?? 0) > 0 && <CleanupButton />}
      </div>
    </header>
  );
}
