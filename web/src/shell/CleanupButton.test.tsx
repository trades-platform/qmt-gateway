import type { ReactNode } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { StaticRouter } from "react-router-dom/server";
import { describe, expect, it } from "vitest";

import type { HealthView } from "../api/types";
import { WorkbenchPage } from "../pages/workbench/WorkbenchPage";
import { ShellContext, type ShellState } from "./context";
import { TopBar } from "./TopBar";

const noop = (): void => undefined;

function render(node: ReactNode, openOrders: number | null): string {
  const health = {
    node_id: "1",
    recent_alerts: [],
    open_wb_probe_orders: openOrders,
  } as unknown as HealthView;
  const shell: ShellState = {
    health: openOrders === null ? null : health,
    agents: [],
    accounts: [],
    agentId: null,
    accountId: null,
    setAgentId: noop,
    setAccountId: noop,
    agent: null,
    account: null,
    hasToken: false,
    refresh: noop,
  };
  return renderToStaticMarkup(
    <StaticRouter location="/workbench">
      <ShellContext.Provider value={shell}>{node}</ShellContext.Provider>
    </StaticRouter>,
  );
}

describe("撤掉测试挂单入口", () => {
  it("顶栏仅在存在未终态测试挂单时显示，并标出数量", () => {
    expect(render(<TopBar />, null)).not.toContain("撤掉测试挂单");
    expect(render(<TopBar />, 0)).not.toContain("撤掉测试挂单");
    expect(render(<TopBar />, 2)).toContain("撤掉测试挂单（2）");
  });

  it("工作台入口常驻，计数为 0 或未知时也可点击", () => {
    for (const count of [null, 0]) {
      const button = /<button[^>]*>撤掉测试挂单<\/button>/.exec(render(<WorkbenchPage />, count))?.[0];
      expect(button, String(count)).toBeDefined();
      expect(button, String(count)).not.toContain("disabled");
    }
  });
});
