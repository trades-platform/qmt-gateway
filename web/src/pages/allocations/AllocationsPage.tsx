/* 共享账户分账页面（统一支持普通股票与两融信用账户，纯告警监控，无全局冻结）。 */

import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";
import { useSearchParams } from "react-router-dom";

import { allocationsApi, type AccountAllocationsResp, type AccountFeesResp } from "../../api/allocations";
import { strategiesApi, type StrategySummaryView } from "../../api/strategies";
import { fmtDate8 } from "../../lib/format";
import { useShell } from "../../shell/context";
import { Button } from "../../ui/Button";
import { PagePanel, PageTabs } from "../../ui/PageTabs";
import { Spinner } from "../../ui/Spinner";
import { SymbolText } from "../../ui/SymbolLabel";
import { Tag } from "../../ui/Tag";

import { formatStrategyError } from "../strategies/helpers";
import { AccountFeesDialog } from "./AccountFeesDialog";
import { AllocActionDialog, type AllocDialogKind } from "./AllocationDialogs";
import { RetireOwnerDialog } from "./ExitDialogs";
import { CreditPanel, SettingsPanel, UnassignedPanel } from "./AllocPanels";
import { allocTabs, sortedAlerts, type AllocTab } from "./allocTabs";
import { deviationAlertLabel } from "./helpers";
import { MemberLedger } from "./MemberLedger";
import { toMembers } from "./memberLedgerData";

export interface AllocActionPreset {
  sid?: string;
  symbol?: string;
}

export interface AllocationsViewProps {
  accounts: string[];
  selectedAcc: string;
  onSelectAcc: (acc: string) => void;
  data: AccountAllocationsResp | null;
  accountFees?: AccountFeesResp | null;
  feesError?: string | null;
  safeMode: boolean;
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
  onOpenAction: (kind: AllocDialogKind, preset?: AllocActionPreset) => void;
  onRetire: (sid: string) => void;
  onOpenFees?: () => void;
  /** 变化时台账恢复默认筛选，避免新成员被筛掉 */
  ledgerEpoch?: number;
  /** URL 中的页签；无效时用第一个页签 */
  tab?: string | null;
  onTab?: (tab: AllocTab) => void;
}

function accountStateLabel(state: AccountAllocationsResp["state"]): string {
  if (state === "ACTIVE") return "已启用";
  if (state === "ENABLING") return "启用中";
  if (state === "DISABLING") return "停用中";
  return "未启用";
}

export function AllocationsView({
  accounts,
  selectedAcc,
  onSelectAcc,
  data,
  accountFees = null,
  feesError = null,
  safeMode,
  loading,
  error,
  onRefresh,
  onOpenAction,
  onRetire,
  onOpenFees,
  ledgerEpoch = 0,
  tab = null,
  onTab = () => undefined,
}: AllocationsViewProps): ReactNode {
  const alerts = data ? sortedAlerts(data) : [];
  const severe = alerts.some((a) => a.code === "ALLOC_MAINT_BELOW_R_MIN");
  const feesUnchecked = Boolean(accountFees && accountFees.source !== "OPERATOR");
  const act = (kind: AllocDialogKind) => (): void => onOpenAction(kind);
  const tabs = data?.enabled ? allocTabs(data, accountFees, feesError) : [];
  // 没有指定，或这个账户没有该页签时，用它的第一个页签
  const active = (tabs.find((t) => t.id === tab) ?? tabs[0])?.id;

  const ledger = data && (
    <MemberLedger
      key={`${data.account_id}-${ledgerEpoch}`}
      owners={toMembers(data)}
      credit={data.account_type === "CREDIT"}
      canAdd={data.enabled}
      safeMode={safeMode}
      onAdd={act("add_owner")}
      onBatch={act("batch_target")}
      onRetire={onRetire}
      onReactivate={(sid) => onOpenAction("reactivate_owner", { sid })}
    />
  );

  return (
    <div className="b10-page">
      <div className="b10-toolbar">
        <h2 className="b10-title">共享账户分账</h2>
        <select aria-label="选择账户" value={selectedAcc} onChange={(e) => onSelectAcc(e.target.value)}>
          {accounts.map((a) => (
            <option key={a} value={a}>
              {a}
            </option>
          ))}
        </select>
        {data && data.state !== "ACTIVE" && (
          <Tag tone={data.state === "DISABLED" ? "default" : "warn"}>{accountStateLabel(data.state)}</Tag>
        )}
        {data && (
          <span className="muted">
            {[
              data.account_type === "CREDIT" ? "两融账户" : "普通账户",
              data.account_day && `账日 ${fmtDate8(data.account_day)}`,
            ]
              .filter(Boolean)
              .join(" · ")}
          </span>
        )}
        {data &&
          !data.enabled &&
          (feesError ? <Tag tone="warn">费率读取失败</Tag> : feesUnchecked && <Tag tone="warn">默认费率 · 待核对</Tag>)}
        <span className="spacer" />
        {data?.state === "DISABLED" && (
          <Button size="sm" variant="primary" disabled={safeMode} onClick={act("enable")}>
            启用共享分账
          </Button>
        )}
        {data?.state === "ENABLING" && (
          <Button size="sm" variant="danger" disabled={safeMode} onClick={act("cancel_enable")}>
            取消启用
          </Button>
        )}
        {data?.enabled ? (
          <Button size="sm" variant="primary" disabled={safeMode} onClick={act("transfer")}>
            划拨
          </Button>
        ) : (
          <Button size="sm" disabled={safeMode || !selectedAcc} onClick={() => onOpenFees?.()}>
            账户费率
          </Button>
        )}
        <Button size="sm" disabled={safeMode || !selectedAcc} onClick={act("reconcile")}>
          全量对账
        </Button>
        <Button size="sm" onClick={onRefresh} disabled={loading}>
          {loading ? <Spinner /> : "刷新"}
        </Button>
      </div>

      {safeMode && <div className="banner banner-danger">安全模式：分账操作已禁用。</div>}
      {error && (
        <div className="banner banner-danger">
          <SymbolText>{error}</SymbolText>
        </div>
      )}
      {alerts.length > 0 && (
        <div className={`banner ${severe ? "banner-danger" : "banner-warn"} alloc-notice`} role="status">
          <span>{deviationAlertLabel(alerts[0]!)}</span>
          {alerts.length > 1 && active && active !== "credit" && (
            <button type="button" className="link-btn" onClick={() => onTab("credit")}>
              另有 {alerts.length - 1} 条提醒
            </button>
          )}
        </div>
      )}
      {data?.enabled && (data.unassigned === null || (data.account_type === "CREDIT" && !data.credit?.ready)) && (
        <div className="banner banner-warn alloc-notice">
          <span>
            {data.unassigned === null
              ? "还没有券商快照，暂时算不出未归属余量和可划拨上限。"
              : "两融数据同步中，部分数字待核实。"}
          </span>
          <Button size="sm" disabled={safeMode} onClick={act("reconcile")}>
            全量对账
          </Button>
        </div>
      )}

      {data?.enabled && active ? (
        <>
          <PageTabs ariaLabel="分账功能" tabs={tabs} active={active} onChange={onTab} />
          {/* 全部保持挂载：切换页签不丢台账的筛选和展开 */}
          {data.account_type === "CREDIT" && (
            <PagePanel id="credit" active={active === "credit"}>
              <CreditPanel data={data} />
            </PagePanel>
          )}
          <PagePanel id="unassigned" active={active === "unassigned"}>
            <UnassignedPanel data={data} />
          </PagePanel>
          <PagePanel id="members" active={active === "members"}>
            {ledger}
          </PagePanel>
          <PagePanel id="settings" active={active === "settings"}>
            <SettingsPanel
              data={data}
              fees={accountFees}
              feesError={feesError}
              safeMode={safeMode}
              onAction={onOpenAction}
              onFees={() => onOpenFees?.()}
            />
          </PagePanel>
        </>
      ) : (
        <div className="panel">
          {data && data.owners.length > 0 ? (
            ledger
          ) : (
            <div className="ledger-empty" role="status">
              {data ? (
                <>
                  <strong>还没有启用共享分账</strong>
                  <div className="muted">启用后，每个策略有独立的资金和持仓额度。</div>
                </>
              ) : error ? (
                <>
                  <strong>分账数据加载失败</strong>
                  <div className="b10-actions">
                    <Button size="sm" onClick={onRefresh}>
                      重试
                    </Button>
                  </div>
                </>
              ) : (
                <strong>
                  <Spinner /> 正在加载分账数据
                </strong>
              )}
            </div>
          )}
        </div>
      )}
    </div>
  );
}

export function AllocationsPage(): ReactNode {
  const { accounts, accountId, health } = useShell();
  const [params, setParams] = useSearchParams();
  const safeMode = Boolean(health?.safe_mode);
  const allAccounts = accounts.map((a) => a.account_id);
  const [selectedAcc, setSelectedAcc] = useState<string>(accountId ?? allAccounts[0] ?? "");
  const [data, setData] = useState<AccountAllocationsResp | null>(null);
  const [accountFees, setAccountFees] = useState<AccountFeesResp | null>(null);
  const [feesError, setFeesError] = useState<string | null>(null);
  const [strategies, setStrategies] = useState<StrategySummaryView[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [activeModal, setActiveModal] = useState<
    | { type: "action"; kind: AllocDialogKind; preset?: AllocActionPreset }
    | { type: "retire"; sid: string }
    | { type: "fees" }
    | null
  >(null);

  const [ledgerEpoch, setLedgerEpoch] = useState(0);
  const abortRef = useRef<AbortController | null>(null);
  const reqSeqRef = useRef(0);

  useEffect(() => {
    if (!selectedAcc && allAccounts.length > 0) {
      setSelectedAcc(allAccounts[0]!);
    }
  }, [selectedAcc, allAccounts]);

  const refresh = useCallback(
    async (accOverride?: string) => {
      const targetAcc = accOverride ?? selectedAcc;
      if (!targetAcc) return;
      abortRef.current?.abort();
      const ac = new AbortController();
      abortRef.current = ac;
      const mySeq = ++reqSeqRef.current;
      setLoading(true);
      setError(null);
      setFeesError(null);
      try {
        const [allocRes, feesOutcome, stratRes] = await Promise.all([
          allocationsApi.get(targetAcc, ac.signal),
          allocationsApi
            .getFees(targetAcc, ac.signal)
            .then((v) => ({ ok: true as const, data: v }))
            .catch((e: unknown) => ({ ok: false as const, err: e })),
          strategiesApi.list(ac.signal).catch(() => ({ items: [] as StrategySummaryView[] })),
        ]);
        if (ac.signal.aborted || reqSeqRef.current !== mySeq) return;
        setData(allocRes);
        if (feesOutcome.ok) {
          setAccountFees(feesOutcome.data);
          setFeesError(null);
        } else {
          setAccountFees(null);
          setFeesError(formatStrategyError(feesOutcome.err));
        }
        setStrategies(stratRes.items);
      } catch (err) {
        if (ac.signal.aborted || reqSeqRef.current !== mySeq) return;
        setData(null);
        setError(formatStrategyError(err));
      } finally {
        if (reqSeqRef.current === mySeq) {
          setLoading(false);
        }
      }
    },
    [selectedAcc],
  );

  const handleSelectAcc = useCallback((nextAcc: string) => {
    abortRef.current?.abort();
    setData(null);
    setAccountFees(null);
    setFeesError(null);
    setError(null);
    setActiveModal(null);
    setSelectedAcc(nextAcc);
  }, []);

  useEffect(() => {
    void refresh(selectedAcc);
    return () => {
      abortRef.current?.abort();
    };
  }, [selectedAcc, refresh]);

  return (
    <>
      <AllocationsView
        accounts={allAccounts}
        selectedAcc={selectedAcc}
        onSelectAcc={handleSelectAcc}
        data={data}
        accountFees={accountFees}
        feesError={feesError}
        safeMode={safeMode}
        loading={loading}
        error={error}
        onRefresh={() => void refresh()}
        onOpenAction={(kind, preset) => setActiveModal({ type: "action", kind, preset })}
        onRetire={(sid) => setActiveModal({ type: "retire", sid })}
        onOpenFees={() => setActiveModal({ type: "fees" })}
        ledgerEpoch={ledgerEpoch}
        tab={params.get("tab")}
        onTab={(tab) =>
          setParams(
            (prev) => {
              const next = new URLSearchParams(prev);
              next.set("tab", tab);
              return next;
            },
            { replace: true },
          )
        }
      />
      {activeModal?.type === "action" && (
        <AllocActionDialog
          accountId={selectedAcc}
          kind={activeModal.kind}
          alloc={data}
          strategies={strategies}
          preset={activeModal.preset}
          onClose={() => setActiveModal(null)}
          onDone={() => {
            if (activeModal.kind === "add_owner" || activeModal.kind === "reactivate_owner")
              setLedgerEpoch((n) => n + 1);
            void refresh();
          }}
        />
      )}
      {activeModal?.type === "retire" && (
        <RetireOwnerDialog
          accountId={selectedAcc}
          sid={activeModal.sid}
          onClose={() => setActiveModal(null)}
          onDone={() => void refresh()}
        />
      )}
      {activeModal?.type === "fees" && selectedAcc && (
        <AccountFeesDialog
          accountId={selectedAcc}
          fees={accountFees}
          feesError={feesError}
          allocEnabled={Boolean(data?.enabled)}
          onClose={() => setActiveModal(null)}
          onDone={() => void refresh()}
        />
      )}
    </>
  );
}
