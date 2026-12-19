import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import type {
  AccountMappingView,
  DiscoveredAccountDetailResp,
  DiscoveredAccountView,
  DiscoveryAgentView,
} from "../../api/types";
import { AccountsView } from "./AccountsPage";
import { ApproveDialog } from "./ApproveDialog";
import { IgnoreDialog } from "./IgnoreDialog";
import { MappingActionsDialog } from "./MappingActionsDialog";

const PENDING_ITEM: DiscoveredAccountView = {
  discovery_id: 7,
  agent_id: "htsc-01",
  provider: "htsc",
  broker_account_mask: "****0003",
  trust: "UNVERIFIED",
  reported_account_types: ["CREDIT"],
  present: true,
  stale: false,
  first_seen_us: 1_764_633_600_000_000,
  last_reported_us: 1_764_633_600_000_000,
  status: "PENDING",
  effective_status: "PENDING",
  mapping: null,
  type_report_mismatch: false,
  version: 1,
  decided_by: null,
  decided_us: null,
  decision_note: null,
};

const IGNORED_ITEM: DiscoveredAccountView = {
  ...PENDING_ITEM,
  discovery_id: 8,
  broker_account_mask: "****0009",
  status: "IGNORED",
  effective_status: "IGNORED",
  version: 2,
};

const DETAIL_RESP: DiscoveredAccountDetailResp = {
  item: PENDING_ITEM,
  broker_account_id: "8880003",
  audit: [],
  history: [{ account_id: "htsc_hist_03", agent_id: "htsc-01", account_type: "CREDIT", enabled: false }],
};

const AGENTS: DiscoveryAgentView[] = [
  {
    agent_id: "htsc-01",
    provider: "htsc",
    connected: false,
    last_register: "REJECTED_ACCOUNT_MISMATCH",
    last_register_us: 1_764_633_600_000_000,
    missing: 0,
    unexpected: 1,
  },
];

const MAPPINGS: AccountMappingView[] = [
  {
    account_id: "htsc_stock_01",
    agent_id: "htsc-01",
    provider: "htsc",
    broker_account_mask: "****0001",
    account_type: "STOCK",
    direct_repay_symbol: "",
    source: "CONFIG",
    overlay_redundant: false,
    state: null,
    effective: true,
    pending_restart: false,
    readiness: "READY",
    risk_configured: true,
    referenced_by_strategies: ["alpha1"],
    version: null,
    discovery_id: null,
    created_by: null,
    created_us: null,
    updated_by: null,
    updated_us: null,
  },
  {
    account_id: "htsc_credit_03",
    agent_id: "htsc-01",
    provider: "htsc",
    broker_account_mask: "****0003",
    account_type: "CREDIT",
    direct_repay_symbol: "",
    source: "APPROVED",
    overlay_redundant: false,
    state: "ACTIVE",
    effective: false,
    pending_restart: true,
    readiness: null,
    risk_configured: false,
    referenced_by_strategies: [],
    version: 1,
    discovery_id: 7,
    created_by: "web:workbench:ops",
    created_us: 1_764_633_600_000_000,
    updated_by: "web:workbench:ops",
    updated_us: 1_764_633_600_000_000,
  },
];

const NOOP = (): void => undefined;

describe("AccountsPage 与弹窗安全不变量渲染测试", () => {
  it("ApproveDialog：账户类型与二次确认初始绝不预选，提交按钮禁用，并展示历史 ID 与冲突错误", () => {
    const html = renderToStaticMarkup(
      <ApproveDialog
        item={PENDING_ITEM}
        safeMode={false}
        initialDetail={DETAIL_RESP}
        initialError={{
          code: "E_CONFLICT",
          reason: "physical_history_conflict",
          historicalAccountId: "htsc_hist_03",
          message: "该物理账户在历史台账中已绑定逻辑账户 htsc_hist_03",
        }}
        onClose={NOOP}
        onApproved={NOOP}
      />,
    );
    expect(html).toContain("UNVERIFIED");
    expect(html).toContain("register.accounts");
    expect(html).toContain("8880003");
    // 两个 Segmented 初始均为未选中（零 aria-checked="true"）
    expect(html).not.toContain('aria-checked="true"');
    expect(html).toContain("复用历史逻辑 ID：htsc_hist_03");
    expect(html).toContain('<button type="submit" class="btn btn-primary" disabled="">确认批准映射</button>');
    expect(html).toContain("allowed_accounts");
    // T-121S：绝无复制 agent.json 或探测大 QMT 文案
    expect(html).not.toContain("复制 agent.json");
  });

  it("SAFE_MODE：展示只读告警横幅并禁用所有写操作按钮", () => {
    const html = renderToStaticMarkup(
      <AccountsView
        safeMode={true}
        safeModeReason="commit_failed"
        activeTab="discovered"
        onTabChange={NOOP}
        filter="all"
        onFilterChange={NOOP}
        agentFilter=""
        onAgentFilterChange={NOOP}
        agents={AGENTS}
        discovered={[PENDING_ITEM, IGNORED_ITEM]}
        mappings={MAPPINGS}
        audits={[]}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenApprove={NOOP}
        onOpenIgnore={NOOP}
        onOpenMappingAction={NOOP}
      />,
    );
    expect(html).toContain("SAFE_MODE 只读保护生效");
    expect(html).toContain("commit_failed");
    expect(html).toContain("disabled=\"\">映射审批</button>");
    expect(html).toContain("disabled=\"\">忽略</button>");
    expect(html).toContain("disabled=\"\">恢复待审批</button>");
    expect(html).toContain("多报 1 / 少报 0");
    expect(html).toContain("R11 运维提示");
  });

  it("已映射账户页签：区分 CONFIG 与 APPROVED，展示待重启徽标与默认风控告警", () => {
    const html = renderToStaticMarkup(
      <AccountsView
        safeMode={false}
        safeModeReason={null}
        activeTab="mappings"
        onTabChange={NOOP}
        filter="pending"
        onFilterChange={NOOP}
        agentFilter=""
        onAgentFilterChange={NOOP}
        agents={AGENTS}
        discovered={[PENDING_ITEM]}
        mappings={MAPPINGS}
        audits={[]}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onOpenApprove={NOOP}
        onOpenIgnore={NOOP}
        onOpenMappingAction={NOOP}
      />,
    );
    expect(html).toContain("CONFIG (YAML)");
    expect(html).toContain("APPROVED (DB 覆盖层)");
    expect(html).toContain("待重启生效");
    expect(html).toContain("未配置独立风控限额");
    expect(html).toContain("YAML 只读");
  });

  it("IgnoreDialog 与 MappingActionsDialog 正确渲染忽略/恢复/修改/撤销流程", () => {
    const ignHtml = renderToStaticMarkup(
      <IgnoreDialog mode="ignore" item={PENDING_ITEM} safeMode={false} onClose={NOOP} onDone={NOOP} />,
    );
    expect(ignHtml).toContain("忽略待映射账户");
    expect(ignHtml).toContain("确认忽略");

    const unignHtml = renderToStaticMarkup(
      <IgnoreDialog mode="unignore" item={IGNORED_ITEM} safeMode={false} onClose={NOOP} onDone={NOOP} />,
    );
    expect(unignHtml).toContain("恢复为待审批");
    expect(unignHtml).toContain("确认恢复");

    const revHtml = renderToStaticMarkup(
      <MappingActionsDialog
        mode="revoke"
        mapping={MAPPINGS[1]!}
        safeMode={false}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(revHtml).toContain("撤销 DB 覆盖层映射");
    expect(revHtml).toContain("确认撤销");
  });
});
