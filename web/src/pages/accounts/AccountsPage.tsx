import { useCallback, useEffect, useMemo, useState, type ReactNode } from "react";

import { api } from "../../api/client";
import type {
  AccountMappingView,
  AuditView,
  DiscoveredAccountView,
  DiscoveryAgentView,
} from "../../api/types";
import {
  effectiveStatusMeta,
  formatApiConflictError,
  formatTsUs,
  lastRegisterMeta,
} from "../../lib/accountDiscovery";
import { useShell } from "../../shell/context";
import { Button } from "../../ui/Button";
import { DataTable, type Column } from "../../ui/DataTable";
import { Dot } from "../../ui/Dot";
import { Segmented } from "../../ui/Segmented";
import { Spinner } from "../../ui/Spinner";
import { Tabs, type TabItem } from "../../ui/Tabs";
import { Tag } from "../../ui/Tag";

import { ApproveDialog } from "./ApproveDialog";
import { IgnoreDialog } from "./IgnoreDialog";
import { MappingActionsDialog } from "./MappingActionsDialog";

export type AccountsTab = "discovered" | "mappings" | "agents" | "audit";
export type DiscoveryFilter = "pending" | "ignored" | "all";

const FILTER_OPTIONS: readonly { value: DiscoveryFilter; label: string }[] = [
  { value: "pending", label: "待映射" },
  { value: "ignored", label: "已忽略" },
  { value: "all", label: "全部" },
];

const POLL_MS = 4000;

export interface AccountsViewProps {
  safeMode: boolean;
  safeModeReason: string | null;
  activeTab: AccountsTab;
  onTabChange: (tab: AccountsTab) => void;
  filter: DiscoveryFilter;
  onFilterChange: (f: DiscoveryFilter) => void;
  agentFilter: string;
  onAgentFilterChange: (aid: string) => void;
  agents: DiscoveryAgentView[];
  discovered: DiscoveredAccountView[];
  mappings: AccountMappingView[];
  audits: AuditView[];
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
  onOpenApprove: (item: DiscoveredAccountView) => void;
  onOpenIgnore: (item: DiscoveredAccountView, mode: "ignore" | "unignore") => void;
  onOpenMappingAction: (mapping: AccountMappingView, mode: "modify" | "revoke") => void;
}

export function AccountsView({
  safeMode,
  safeModeReason,
  activeTab,
  onTabChange,
  filter,
  onFilterChange,
  agentFilter,
  onAgentFilterChange,
  agents,
  discovered,
  mappings,
  audits,
  loading,
  error,
  onRefresh,
  onOpenApprove,
  onOpenIgnore,
  onOpenMappingAction,
}: AccountsViewProps): ReactNode {
  const pendingCount = useMemo(
    () => discovered.filter((d) => d.effective_status === "PENDING").length,
    [discovered],
  );
  const restartCount = useMemo(() => mappings.filter((m) => m.pending_restart).length, [mappings]);
  const mismatchAgentCount = useMemo(
    () => agents.filter((a) => a.last_register === "REJECTED_ACCOUNT_MISMATCH").length,
    [agents],
  );

  const tabItems: TabItem[] = [
    {
      id: "discovered",
      label: (
        <span>
          待映射发现账户 {pendingCount > 0 && <Tag tone="warn">{pendingCount}</Tag>}
        </span>
      ),
    },
    {
      id: "mappings",
      label: (
        <span>
          已映射账户 ({mappings.length}){" "}
          {restartCount > 0 && <Tag tone="accent">待重启 {restartCount}</Tag>}
        </span>
      ),
    },
    {
      id: "agents",
      label: (
        <span>
          Agent 上报对齐状态{" "}
          {mismatchAgentCount > 0 && <Tag tone="warn">失配 {mismatchAgentCount}</Tag>}
        </span>
      ),
    },
    { id: "audit", label: `审批审计 (${audits.length})` },
  ];

  const discoveredCols: Column<DiscoveredAccountView>[] = [
    {
      key: "agent_id",
      title: "Agent / 券商",
      width: 150,
      render: (r) => (
        <span className="mono">
          {r.agent_id} <span className="muted">({r.provider})</span>
        </span>
      ),
    },
    {
      key: "broker_account_mask",
      title: "资金账号（掩码）",
      mono: true,
      width: 130,
      render: (r) => r.broker_account_mask,
    },
    {
      key: "reported_types",
      title: "Agent 声明类型（未经验证）",
      titleTooltip: "来自 Agent register.accounts 声明；trust=UNVERIFIED，不可默认信任",
      width: 230,
      render: (r) => (
        <span className="cell-tags">
          <Tag tone="warn">UNVERIFIED</Tag>
          {r.reported_account_types.length > 0 ? (
            r.reported_account_types.map((t) => (
              <Tag key={t} tone={t === "CREDIT" ? "accent" : "default"}>
                {t}
              </Tag>
            ))
          ) : (
            <span className="muted">未声明</span>
          )}
          {r.type_report_mismatch && <Tag tone="danger">与配置类型不符</Tag>}
        </span>
      ),
    },
    {
      key: "effective_status",
      title: "状态",
      width: 185,
      render: (r) => {
        const meta = effectiveStatusMeta(r.effective_status);
        return (
          <span className="cell-tags">
            <Tag tone={meta.tone}>{meta.label}</Tag>
            {r.mapping && <code className="mono">{r.mapping.account_id}</code>}
          </span>
        );
      },
    },
    {
      key: "presence",
      title: "最近声明",
      width: 180,
      render: (r) => (
        <span className="cell-tags">
          <Tag tone={r.present ? "ok" : "default"}>{r.present ? "最近一次声明中" : "未在最新声明"}</Tag>
          {r.stale && <Tag tone="warn">超 7 天未报</Tag>}
        </span>
      ),
    },
    {
      key: "last_reported_us",
      title: "最近上报时间",
      mono: true,
      width: 165,
      render: (r) => formatTsUs(r.last_reported_us),
    },
    {
      key: "actions",
      title: "操作",
      width: 210,
      render: (r) => (
        <span className="cell-actions">
          {r.effective_status === "PENDING" && (
            <>
              <Button size="sm" variant="primary" disabled={safeMode} onClick={() => onOpenApprove(r)}>
                映射审批
              </Button>
              <Button size="sm" disabled={safeMode} onClick={() => onOpenIgnore(r, "ignore")}>
                忽略
              </Button>
            </>
          )}
          {r.effective_status === "IGNORED" && (
            <Button size="sm" disabled={safeMode} onClick={() => onOpenIgnore(r, "unignore")}>
              恢复待审批
            </Button>
          )}
          {r.effective_status !== "PENDING" && r.effective_status !== "IGNORED" && (
            <span className="muted">--</span>
          )}
        </span>
      ),
    },
  ];

  const mappingCols: Column<AccountMappingView>[] = [
    {
      key: "account_id",
      title: "逻辑账户 ID",
      mono: true,
      width: 160,
      render: (r) => r.account_id,
    },
    {
      key: "agent_id",
      title: "Agent / 资金号",
      mono: true,
      width: 180,
      render: (r) => `${r.agent_id} · ${r.broker_account_mask}`,
    },
    {
      key: "account_type",
      title: "账户类型",
      width: 100,
      render: (r) => <Tag tone={r.account_type === "CREDIT" ? "accent" : "default"}>{r.account_type}</Tag>,
    },
    {
      key: "source",
      title: "来源与生效状态",
      width: 260,
      render: (r) => (
        <span className="cell-tags">
          {r.source === "CONFIG" ? (
            <Tag tone="default">CONFIG (YAML)</Tag>
          ) : (
            <Tag tone="accent">APPROVED (DB 覆盖层)</Tag>
          )}
          {r.overlay_redundant && <Tag tone="ok">已固化</Tag>}
          {r.state === "REVOKED" && <Tag tone="danger">已撤销</Tag>}
          {r.pending_restart && <Tag tone="warn">待重启生效</Tag>}
          {!r.pending_restart && r.effective && <Tag tone="ok">已生效</Tag>}
        </span>
      ),
    },
    {
      key: "risk_and_strat",
      title: "风控与策略可见性",
      width: 260,
      wrap: true,
      render: (r) => (
        <span className="cell-tags">
          {r.risk_configured ? (
            <Tag tone="ok">已配独立风控</Tag>
          ) : (
            <Tag tone="warn">未配置独立风控限额</Tag>
          )}
          {r.referenced_by_strategies.length > 0 ? (
            <span className="mono muted">策略: {r.referenced_by_strategies.join(", ")}</span>
          ) : (
            <span className="muted">未授权策略</span>
          )}
        </span>
      ),
    },
    {
      key: "actions",
      title: "操作",
      width: 180,
      render: (r) => {
        if (r.source === "CONFIG" && !r.overlay_redundant) {
          return <span className="muted">YAML 只读</span>;
        }
        if (r.source === "CONFIG" && r.overlay_redundant) {
          return (
            <Button size="sm" disabled={safeMode} onClick={() => onOpenMappingAction(r, "revoke")}>
              清理冗余覆盖层
            </Button>
          );
        }
        if (r.state !== "ACTIVE") {
          return <span className="muted">已撤销</span>;
        }
        return (
          <span className="cell-actions">
            <Button size="sm" disabled={safeMode} onClick={() => onOpenMappingAction(r, "modify")}>
              修改
            </Button>
            <Button size="sm" variant="danger" disabled={safeMode} onClick={() => onOpenMappingAction(r, "revoke")}>
              撤销
            </Button>
          </span>
        );
      },
    },
  ];

  const agentCols: Column<DiscoveryAgentView>[] = [
    {
      key: "agent_id",
      title: "Agent",
      mono: true,
      width: 150,
      render: (r) => (
        <span className="cell-tags">
          <Dot tone={r.connected ? "ok" : "muted"} />
          <span>{r.agent_id}</span>
        </span>
      ),
    },
    { key: "provider", title: "券商", mono: true, width: 100, render: (r) => r.provider },
    {
      key: "last_register",
      title: "最近注册对齐状态",
      width: 260,
      render: (r) => {
        const meta = lastRegisterMeta(r.last_register, r.missing, r.unexpected);
        return <Tag tone={meta.tone}>{meta.label}</Tag>;
      },
    },
    { key: "unexpected", title: "多报账户数", numeric: true, width: 110, render: (r) => String(r.unexpected) },
    { key: "missing", title: "少报账户数", numeric: true, width: 110, render: (r) => String(r.missing) },
    {
      key: "last_register_us",
      title: "最近注册时间",
      mono: true,
      width: 180,
      render: (r) => formatTsUs(r.last_register_us),
    },
  ];

  const auditCols: Column<AuditView>[] = [
    { key: "id", title: "#", numeric: true, width: 64, render: (r) => String(r.id) },
    { key: "ts_us", title: "时间", mono: true, width: 165, render: (r) => formatTsUs(r.ts_us) },
    { key: "actor", title: "操作人", mono: true, width: 180, render: (r) => r.actor },
    {
      key: "action",
      title: "动作",
      mono: true,
      width: 220,
      render: (r) => <Tag tone={r.action.includes("REVOKE") ? "danger" : "accent"}>{r.action}</Tag>,
    },
    { key: "target", title: "对象", mono: true, width: 150, render: (r) => r.target ?? "--" },
    {
      key: "detail",
      title: "审计详情",
      wrap: true,
      width: 280,
      render: (r) => (
        <span className="mono muted" style={{ fontSize: 11 }}>
          {r.detail ? JSON.stringify(r.detail) : "--"}
        </span>
      ),
    },
  ];

  return (
    <div className="acct-page">
      <div className="acct-head">
        <div>
          <h2>账户发现与映射审批</h2>
          <p className="muted">
            事实来源仅限已认证 Agent 在 <code className="mono">register.accounts</code> 中的声明（未经验证；网关不探测大
            QMT）。映射必须人工双重确认类型后入库，<strong>重启网关后生效</strong>。
          </p>
        </div>
        <Button size="sm" onClick={onRefresh} disabled={loading}>
          {loading ? <Spinner /> : "刷新"}
        </Button>
      </div>

      {safeMode && (
        <div className="banner banner-danger" role="alert">
          <strong>SAFE_MODE 只读保护生效</strong>
          {safeModeReason ? `（${safeModeReason}）` : ""}：全部审批、忽略、修改、撤销操作已禁用。
        </div>
      )}

      {restartCount > 0 && (
        <div className="banner banner-warn">
          当前有 <strong>{restartCount}</strong> 条覆盖层映射处于 <Tag tone="warn">待重启生效</Tag> 状态：请重启{" "}
          <code className="mono">qmt-gateway</code> / <code className="mono">qmt-gateway-web</code>{" "}
          使映射进入路由；重启后 Agent 将自动重连。
        </div>
      )}

      <div className="acct-notice">
        <span>
          <strong>安全边界</strong>：审批结果写入 <code className="mono">gateway.db</code> 覆盖层并落审计，
          <strong>不会修改</strong>策略的 <code className="mono">allowed_accounts</code>。
        </span>
        <span>
          <strong>R11 运维提示</strong>：向 <code className="mono">agent.json</code>{" "}
          新增未映射账户并重启策略后，该 Agent 会因集合不匹配被网关拒绝（期间其既有账户离线），建议盘后操作，审批后重启网关即可自动恢复。
        </span>
      </div>

      <div className="acct-agent-strip">
        {agents.map((a) => {
          const meta = lastRegisterMeta(a.last_register, a.missing, a.unexpected);
          return (
            <div key={a.agent_id} className="acct-agent-pill">
              <Dot tone={a.connected ? "ok" : a.last_register === "REJECTED_ACCOUNT_MISMATCH" ? "warn" : "muted"} />
              <span className="mono">{a.agent_id}</span>
              <Tag tone={meta.tone}>{meta.label}</Tag>
            </div>
          );
        })}
      </div>

      {error && <div className="banner banner-danger">{error}</div>}

      <Tabs items={tabItems} active={activeTab} onChange={(id) => onTabChange(id as AccountsTab)} />

      {activeTab === "discovered" && (
        <div className="acct-panel">
          <div className="acct-toolbar">
            <Segmented
              ariaLabel="发现状态筛选"
              options={FILTER_OPTIONS}
              value={filter}
              onChange={(v) => onFilterChange(v)}
            />
            <select
              aria-label="按 Agent 筛选"
              value={agentFilter}
              onChange={(e) => onAgentFilterChange(e.target.value)}
            >
              <option value="">全部 Agent</option>
              {agents.map((a) => (
                <option key={a.agent_id} value={a.agent_id}>
                  {a.agent_id} ({a.provider})
                </option>
              ))}
            </select>
          </div>
          <DataTable
            columns={discoveredCols}
            rows={discovered}
            rowKey={(r) => r.discovery_id}
            empty={filter === "pending" ? "暂无待映射声明账户" : "暂无匹配记录"}
          />
        </div>
      )}

      {activeTab === "mappings" && (
        <div className="acct-panel">
          <DataTable
            columns={mappingCols}
            rows={mappings}
            rowKey={(r, idx) => `${r.account_id}-${r.source}-${r.state ?? "cfg"}-${idx}`}
            empty="暂无已映射账户"
          />
        </div>
      )}

      {activeTab === "agents" && (
        <div className="acct-panel">
          <DataTable
            columns={agentCols}
            rows={agents}
            rowKey={(r) => r.agent_id}
            empty="gateway.yaml 中未配置任何 Agent"
          />
        </div>
      )}

      {activeTab === "audit" && (
        <div className="acct-panel">
          <DataTable
            columns={auditCols}
            rows={audits}
            rowKey={(r) => r.id}
            empty="暂无账户审批审计记录"
          />
        </div>
      )}
    </div>
  );
}

export function AccountsPage(): ReactNode {
  const { health, hasToken, refresh: refreshShell } = useShell();
  const safeMode = Boolean(health?.safe_mode);
  const safeModeReason = health?.safe_mode_reason ?? null;

  const [activeTab, setActiveTab] = useState<AccountsTab>("discovered");
  const [filter, setFilter] = useState<DiscoveryFilter>("pending");
  const [agentFilter, setAgentFilter] = useState<string>("");
  const [agents, setAgents] = useState<DiscoveryAgentView[]>([]);
  const [discovered, setDiscovered] = useState<DiscoveredAccountView[]>([]);
  const [mappings, setMappings] = useState<AccountMappingView[]>([]);
  const [audits, setAudits] = useState<AuditView[]>([]);
  const [loading, setLoading] = useState<boolean>(false);
  const [error, setError] = useState<string | null>(null);

  const [approveTarget, setApproveTarget] = useState<DiscoveredAccountView | null>(null);
  const [ignoreTarget, setIgnoreTarget] = useState<{
    item: DiscoveredAccountView;
    mode: "ignore" | "unignore";
  } | null>(null);
  const [mappingTarget, setMappingTarget] = useState<{
    mapping: AccountMappingView;
    mode: "modify" | "revoke";
  } | null>(null);

  const loadAll = useCallback(async (): Promise<void> => {
    if (!hasToken) return;
    setLoading(true);
    try {
      const [discRes, mapRes, audRes] = await Promise.all([
        api.accountDiscovery({ status: filter, agentId: agentFilter || undefined }),
        api.accountMappings(),
        api.accountMappingAudit({ limit: 100 }),
      ]);
      setAgents(discRes.agents);
      setDiscovered(discRes.items);
      setMappings(mapRes.items);
      setAudits(audRes.items);
      setError(null);
    } catch (err: unknown) {
      setError(formatApiConflictError(err).message);
    } finally {
      setLoading(false);
    }
  }, [hasToken, filter, agentFilter]);

  useEffect(() => {
    if (!hasToken) return;
    void loadAll();
    const timer = window.setInterval(() => {
      if (!document.hidden) void loadAll();
    }, POLL_MS);
    return () => window.clearInterval(timer);
  }, [hasToken, loadAll]);

  const reloadAfterMutation = useCallback((): void => {
    refreshShell();
    void loadAll();
  }, [refreshShell, loadAll]);

  return (
    <>
      <AccountsView
        safeMode={safeMode}
        safeModeReason={safeModeReason}
        activeTab={activeTab}
        onTabChange={setActiveTab}
        filter={filter}
        onFilterChange={setFilter}
        agentFilter={agentFilter}
        onAgentFilterChange={setAgentFilter}
        agents={agents}
        discovered={discovered}
        mappings={mappings}
        audits={audits}
        loading={loading}
        error={error}
        onRefresh={() => void loadAll()}
        onOpenApprove={(item) => setApproveTarget(item)}
        onOpenIgnore={(item, mode) => setIgnoreTarget({ item, mode })}
        onOpenMappingAction={(mapping, mode) => setMappingTarget({ mapping, mode })}
      />

      {approveTarget && (
        <ApproveDialog
          item={approveTarget}
          safeMode={safeMode}
          onClose={() => setApproveTarget(null)}
          onApproved={() => reloadAfterMutation()}
        />
      )}

      {ignoreTarget && (
        <IgnoreDialog
          mode={ignoreTarget.mode}
          item={ignoreTarget.item}
          safeMode={safeMode}
          onClose={() => setIgnoreTarget(null)}
          onDone={() => {
            setIgnoreTarget(null);
            reloadAfterMutation();
          }}
        />
      )}

      {mappingTarget && (
        <MappingActionsDialog
          mode={mappingTarget.mode}
          mapping={mappingTarget.mapping}
          safeMode={safeMode}
          onClose={() => setMappingTarget(null)}
          onDone={() => {
            setMappingTarget(null);
            reloadAfterMutation();
          }}
        />
      )}
    </>
  );
}
