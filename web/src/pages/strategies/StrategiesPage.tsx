/* 策略统一控制与配置页面（§7.1–§7.2, §9.6–§9.9, B10）。 */

import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";

import {
  newRequestId,
  strategiesApi,
  type StrategiesListResp,
  type StrategyConfigDetailResp,
  type StrategyFullStatusResp,
  type StrategyRevisionsResp,
  type StrategySummaryView,
} from "../../api/strategies";
import { useShell } from "../../shell/context";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import {
  formatStrategyError,
  formatStrategyLabel,
  isPendingRestart,
  reconcileRestoreSelection,
  runnerDisabledText,
  strategyControls,
  strategyRowStatus,
} from "./helpers";
import {
  ConfirmActionDialog,
  CredentialOnceModal,
  LimitsAutoRestoreDialog,
  RenameStrategyDialog,
  RevisionsDialog,
  StopAllDialog,
  StrategyConfigDialog,
  type ConfirmableAction,
} from "./StrategyDialogs";
import { shouldReloadEntries, useStrategyEntries } from "./strategyEntries";
import { StrategyLogPanel } from "./StrategyLogPanel";

export interface StrategiesViewProps {
  data: StrategiesListResp | null;
  selectedSid: string | null;
  selectedStatus: StrategyFullStatusResp | null;
  selectedRestoreSids: ReadonlySet<string>;
  busySid: string | null;
  safeMode: boolean;
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
  onSelectSid: (sid: string) => void;
  onToggleRestoreSid: (sid: string) => void;
  onRestoreSelected: () => void;
  onOpenStopAll: () => void;
  onOpenCreate: () => void;
  onStart: (s: StrategySummaryView) => void;
  onResume: (s: StrategySummaryView) => void;
  onOpenConfirm: (s: StrategySummaryView, action: ConfirmableAction) => void;
  onOpenRename?: (s: StrategySummaryView) => void;
  onOpenEdit: (s: StrategySummaryView) => void;
  onOpenRevisions: (s: StrategySummaryView) => void;
  onOpenLimits: (s: StrategySummaryView) => void;
  onOpenCredential: (s: StrategySummaryView) => void;
  onApplyExternal: (s: StrategySummaryView) => void;
  onCancelApply: (s: StrategySummaryView) => void;
  onArchiveToggle: (s: StrategySummaryView) => void;
  logPanel?: ReactNode;
}

export function StrategiesView({
  data,
  selectedSid,
  selectedStatus,
  selectedRestoreSids,
  busySid,
  safeMode,
  loading,
  error,
  onRefresh,
  onSelectSid,
  onToggleRestoreSid,
  onRestoreSelected,
  onOpenStopAll,
  onOpenCreate,
  onStart,
  onResume,
  onOpenConfirm,
  onOpenRename,
  onOpenEdit,
  onOpenRevisions,
  onOpenLimits,
  onOpenCredential,
  onApplyExternal,
  onCancelApply,
  onArchiveToggle,
  logPanel,
}: StrategiesViewProps): ReactNode {
  const safe = data?.safe_to_shutdown ?? { safe: true, blockers: [] };
  const lastRun = data?.last_run ?? null;
  const runnerOffText = runnerDisabledText(data);
  const runnerOff = runnerOffText !== null;
  const displayNameBySid = new Map((data?.items ?? []).map((s) => [s.sid, s.display_name ?? null]));

  return (
    <div className="b10-page">
      <div className="b10-toolbar">
        <h2 className="b10-title">策略控制与配置</h2>
        <Tag tone={safe.safe ? "ok" : "warn"}>
          {safe.safe ? "safe_to_shutdown: 安全" : `safe_to_shutdown: 阻塞(${safe.blockers.length})`}
        </Tag>
        {data?.restore_pending && <Tag tone="danger">恢复锁生效中(禁下单)</Tag>}
        {runnerOff && <Tag tone="warn">托管不可用</Tag>}
        <span className="spacer" />
        <Button size="sm" variant="primary" disabled={safeMode} onClick={onOpenCreate}>
          + 新建策略
        </Button>
        <Button size="sm" variant="danger" disabled={safeMode} onClick={onOpenStopAll}>
          全部停止 (STOP-ALL)
        </Button>
        <Button size="sm" onClick={onRefresh} disabled={loading}>
          {loading ? <Spinner /> : "刷新"}
        </Button>
      </div>

      {safeMode && (
        <div className="banner banner-danger">
          当前处于 <strong>SAFE_MODE</strong> 只读保护，禁止启动/修改/归档策略。
        </div>
      )}
      {runnerOff && (
        <div className="banner banner-warn">
          <strong>托管策略无法启动：</strong>
          {runnerOffText}
        </div>
      )}
      {!safe.safe && safe.blockers.length > 0 && (
        <div className="banner banner-warn">
          <strong>暂不满足安全停机条件：</strong>
          {safe.blockers.map((b, i) => (
            <span key={i} className="mono b10-blocker">
              [{b.code}] {b.detail}
            </span>
          ))}
        </div>
      )}
      {lastRun && lastRun.count > 0 && (
        <div className="banner banner-ok b10-lastrun">
          <div>
            <strong>上次运行可恢复策略 ({lastRun.count})：</strong>
            <div className="b10-check-row">
              {lastRun.restorable.map((item) => (
                <label key={item.sid} className="b10-check mono">
                  <input
                    type="checkbox"
                    checked={selectedRestoreSids.has(item.sid)}
                    onChange={() => onToggleRestoreSid(item.sid)}
                  />
                  <span>
                    {formatStrategyLabel(item.sid, displayNameBySid.get(item.sid))} (rev {item.rev})
                  </span>
                </label>
              ))}
            </div>
          </div>
          <Button
            size="sm"
            variant="primary"
            disabled={safeMode || runnerOff || selectedRestoreSids.size === 0 || busySid !== null}
            onClick={onRestoreSelected}
          >
            一键恢复上次运行
          </Button>
        </div>
      )}
      {error && <div className="banner banner-danger">{error}</div>}

      <div className="panel">
        <div className="panel-head">
          <span className="title">策略列表 ({data?.items.length ?? 0})</span>
          <span className="spacer" />
          <span className="muted mono">gen #{data?.gen_id ?? "-"}</span>
        </div>
        <div className="panel-body">
          <table className="b10-table">
            <thead>
              <tr>
                <th>策略名称 / ID</th>
                <th>类型 / 模式</th>
                <th>状态</th>
                <th>版本指针 (cur / eff / rest)</th>
                <th>账户</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              {(data?.items ?? []).map((s) => {
                const status = strategyRowStatus(s);
                const controls = strategyControls(s);
                const pendingRestart = isPendingRestart(s);
                const isBusy = busySid === s.sid;
                const isSelected = selectedSid === s.sid;
                const isManaged = s.kind === "managed";
                const isArchived = s.state === "ARCHIVED";
                return (
                  <tr
                    key={s.sid}
                    className={[isSelected && "b10-row-selected", status.running && "b10-row-running"]
                      .filter(Boolean)
                      .join(" ")}
                    onClick={() => onSelectSid(s.sid)}
                  >
                    <td>
                      {s.display_name?.trim() ? (
                        <>
                          <div>
                            <strong>{s.display_name.trim()}</strong>
                          </div>
                          <div className="muted mono">{s.sid}</div>
                        </>
                      ) : (
                        <strong className="mono">{s.sid}</strong>
                      )}
                      {s.risk_paused && (
                        <div>
                          <Tag tone="danger">风控已暂停</Tag>
                        </div>
                      )}
                      {s.action === "switch_wait" && (
                        <div>
                          <Tag tone="warn">switch_wait → rev {s.target_rev ?? "?"}</Tag>
                        </div>
                      )}
                    </td>
                    <td>
                      <Tag>{s.kind ?? "-"}</Tag>{" "}
                      {s.mode && <Tag tone={s.mode === "live" ? "accent" : "default"}>{s.mode}</Tag>}
                    </td>
                    <td>
                      <div className={`b10-status b10-status-${status.tone}`}>{status.label}</div>
                      {status.detail && <div className="b10-hint b10-status-detail mono">{status.detail}</div>}
                      {isManaged && s.connected && <Tag tone="ok">已连接</Tag>}
                      {s.takeover_confirmed && <Tag tone="ok">已接管</Tag>}
                    </td>
                    <td className="mono">
                      {s.current_rev} / {s.effective_rev ?? "-"} / {s.restorable_rev ?? "-"}
                      {pendingRestart && (
                        <div>
                          <Tag tone="warn">待重启生效</Tag>
                        </div>
                      )}
                    </td>
                    <td className="mono">{s.allowed_accounts.join(", ") || "-"}</td>
                    <td onClick={(e) => e.stopPropagation()}>
                      <div className="b10-actions">
                        {isManaged && !isArchived && (
                          <>
                            {controls.start !== "hidden" && (
                              <Button
                                size="sm"
                                variant="primary"
                                disabled={safeMode || runnerOff || isBusy || controls.start === "disabled"}
                                onClick={() => onStart(s)}
                              >
                                启动
                              </Button>
                            )}
                            {controls.stop !== "hidden" && (
                              <Button
                                size="sm"
                                variant="danger"
                                disabled={safeMode || isBusy || controls.stop === "disabled"}
                                onClick={() => onOpenConfirm(s, "stop")}
                              >
                                {controls.stop === "disabled" ? "停止中..." : "停止"}
                              </Button>
                            )}
                            {controls.restart !== "hidden" && (
                              <Button
                                size="sm"
                                disabled={safeMode || runnerOff || isBusy || controls.restart === "disabled"}
                                onClick={() => onOpenConfirm(s, "restart")}
                              >
                                重启
                              </Button>
                            )}
                          </>
                        )}
                        {!isManaged && !isArchived && (
                          <Button
                            size="sm"
                            variant="primary"
                            disabled={safeMode || isBusy}
                            onClick={() => onApplyExternal(s)}
                          >
                            应用 rev {s.current_rev}
                          </Button>
                        )}
                        {s.action === "switch_wait" && (
                          <Button size="sm" disabled={safeMode || isBusy} onClick={() => onCancelApply(s)}>
                            取消切换
                          </Button>
                        )}
                        {!isArchived &&
                          (s.risk_paused ? (
                            <Button size="sm" disabled={safeMode || isBusy} onClick={() => onResume(s)}>
                              恢复风控
                            </Button>
                          ) : (
                            <Button
                              size="sm"
                              disabled={safeMode || isBusy}
                              onClick={() => onOpenConfirm(s, "pause")}
                            >
                              暂停风控
                            </Button>
                          ))}
                        {onOpenRename && (
                          <Button size="sm" disabled={safeMode} onClick={() => onOpenRename(s)}>
                            改名
                          </Button>
                        )}
                        {!isArchived && (
                          <Button size="sm" disabled={safeMode} onClick={() => onOpenEdit(s)}>
                            配置
                          </Button>
                        )}
                        <Button size="sm" onClick={() => onOpenRevisions(s)}>
                          历史
                        </Button>
                        {!isArchived && (
                          <Button size="sm" disabled={safeMode} onClick={() => onOpenLimits(s)}>
                            限额
                          </Button>
                        )}
                        {!isManaged && !isArchived && (
                          <Button size="sm" disabled={safeMode} onClick={() => onOpenCredential(s)}>
                            口令
                          </Button>
                        )}
                        <Button size="sm" disabled={safeMode || isBusy} onClick={() => onArchiveToggle(s)}>
                          {isArchived ? "取消归档" : "归档"}
                        </Button>
                      </div>
                    </td>
                  </tr>
                );
              })}
              {(!data || data.items.length === 0) && (
                <tr>
                  <td colSpan={6} className="muted">
                    暂无策略配置
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>

      {selectedSid &&
        (logPanel ?? (
          <StrategyLogPanel
            sid={selectedSid}
            logsStatus={selectedStatus?.logs_status}
            remoteStatus={selectedStatus?.remote_status}
          />
        ))}
    </div>
  );
}

export function StrategiesPage(): ReactNode {
  const { health, accounts } = useShell();
  const safeMode = Boolean(health?.safe_mode);
  const [data, setData] = useState<StrategiesListResp | null>(null);
  const { state: entriesState, reload: reloadEntries } = useStrategyEntries();
  const [selectedSid, setSelectedSid] = useState<string | null>(null);
  const [selectedStatus, setSelectedStatus] = useState<StrategyFullStatusResp | null>(null);
  const [selectedRestoreSids, setSelectedRestoreSids] = useState<Set<string>>(new Set());
  const [busySid, setBusySid] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  // N2: separate pollError vs actionError so 4s background polls NEVER wipe an action failure banner!
  const [pollError, setPollError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const knownRestorableSidsRef = useRef<Set<string> | null>(null);

  type ActiveStrategyModal =
    | { type: "confirm"; s: StrategySummaryView; action: ConfirmableAction }
    | { type: "rename"; s: StrategySummaryView }
    | { type: "stop_all" }
    | { type: "create" }
    | { type: "edit"; detail: StrategyConfigDetailResp }
    | { type: "revisions"; data: StrategyRevisionsResp }
    | { type: "limits"; detail: StrategyConfigDetailResp }
    | { type: "credential"; sid: string; version: number | null };

  const [activeModal, setActiveModal] = useState<ActiveStrategyModal | null>(null);
  const modalReqRef = useRef(0);

  const openModal = useCallback((next: ActiveStrategyModal | null) => {
    modalReqRef.current += 1;
    setActiveModal(next);
  }, []);

  const entriesReady = entriesState.status === "ready";
  useEffect(() => {
    if (!entriesReady) reloadEntries();
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 只在进入页面时加载一次，之后由弹窗或用户触发
  }, []);

  function openConfigModal(next: ActiveStrategyModal): void {
    if (shouldReloadEntries(entriesState)) reloadEntries();
    setActiveModal(next);
  }

  const refresh = useCallback(async () => {
    setLoading(true);
    try {
      const resp = await strategiesApi.list();
      setData(resp);
      setPollError(null);
      // B10-01 + N7: preserve operator unchecks across polls & list changes; only pre-check newly added sids!
      setSelectedRestoreSids((prev) => {
        const rec = reconcileRestoreSelection(prev, knownRestorableSidsRef.current, resp.last_run.restorable);
        knownRestorableSidsRef.current = rec.knownSids;
        return rec.selected;
      });
      setSelectedSid((cur) => cur ?? resp.items[0]?.sid ?? null);
    } catch (err) {
      setPollError(formatStrategyError(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void refresh();
    const t = window.setInterval(() => {
      if (!document.hidden) void refresh();
    }, 4000);
    return () => window.clearInterval(t);
  }, [refresh]);

  useEffect(() => {
    if (!selectedSid) {
      setSelectedStatus(null);
      return;
    }
    const ac = new AbortController();
    void strategiesApi
      .status(selectedSid, ac.signal)
      .then(setSelectedStatus)
      .catch(() => undefined);
    return () => ac.abort();
  }, [selectedSid, data?.gen_id]);

  async function handleResume(s: StrategySummaryView): Promise<void> {
    setBusySid(s.sid);
    setActionError(null);
    try {
      await strategiesApi.resume(s.sid, { request_id: newRequestId("strat-resume"), actor: "web:operator" });
      toast(`策略 ${s.sid} 风控暂停已解除`, "ok");
      await refresh();
    } catch (err) {
      setActionError(formatStrategyError(err));
    } finally {
      setBusySid(null);
    }
  }

  async function handleRestoreSelected(): Promise<void> {
    const sids = Array.from(selectedRestoreSids);
    if (sids.length === 0) return;
    setBusySid("*");
    setActionError(null);
    try {
      // B10-01: send ONLY the checked sids so unchecked strategies are NEVER started!
      const res = await strategiesApi.restoreLastRun({
        sids,
        request_id: newRequestId("restore-last-run"),
        actor: "web:operator",
      });
      toast(`已恢复启动 ${res.started.length} 个策略`, "ok");
      await refresh();
    } catch (err) {
      setActionError(formatStrategyError(err));
    } finally {
      setBusySid(null);
    }
  }

  async function handleCancelApply(s: StrategySummaryView): Promise<void> {
    setBusySid(s.sid);
    setActionError(null);
    try {
      await strategiesApi.cancelApply(s.sid, {
        expected_rev: s.action_rev,
        expected_run_id: s.run_id,
        actor: "web:operator",
      });
      toast(`已取消 ${s.sid} 切换屏障`, "ok");
      await refresh();
    } catch (err) {
      setActionError(formatStrategyError(err));
    } finally {
      setBusySid(null);
    }
  }

  async function handleUnarchive(s: StrategySummaryView): Promise<void> {
    setBusySid(s.sid);
    setActionError(null);
    try {
      await strategiesApi.unarchive(s.sid, { actor: "web:operator" });
      toast(`已取消归档 ${s.sid}`, "ok");
      await refresh();
    } catch (err) {
      setActionError(formatStrategyError(err));
    } finally {
      setBusySid(null);
    }
  }

  return (
    <>
      <StrategiesView
        data={data}
        selectedSid={selectedSid}
        selectedStatus={selectedStatus}
        selectedRestoreSids={selectedRestoreSids}
        busySid={busySid}
        safeMode={safeMode}
        loading={loading}
        error={actionError ?? pollError}
        onRefresh={() => {
          setActionError(null);
          void refresh();
        }}
        onSelectSid={setSelectedSid}
        onToggleRestoreSid={(sid) =>
          setSelectedRestoreSids((prev) => {
            const nxt = new Set(prev);
            if (nxt.has(sid)) nxt.delete(sid);
            else nxt.add(sid);
            return nxt;
          })
        }
        onRestoreSelected={() => void handleRestoreSelected()}
        onOpenStopAll={() => openModal({ type: "stop_all" })}
        onOpenCreate={() => {
          modalReqRef.current += 1;
          openConfigModal({ type: "create" });
        }}
        // N5: open Start dialog with target_rev choice (current / effective / restorable)
        onStart={(s) => openModal({ type: "confirm", s, action: "start" })}
        onResume={(s) => void handleResume(s)}
        onOpenConfirm={(s, action) => openModal({ type: "confirm", s, action })}
        onOpenRename={(s) => openModal({ type: "rename", s })}
        onOpenEdit={(s) => {
          const seq = ++modalReqRef.current;
          void strategiesApi
            .getConfig(s.sid)
            .then((detail) => {
              if (modalReqRef.current === seq) openConfigModal({ type: "edit", detail });
            })
            .catch((e) => setActionError(formatStrategyError(e)));
        }}
        onOpenRevisions={(s) => {
          const seq = ++modalReqRef.current;
          void strategiesApi
            .revisions(s.sid)
            .then((revData) => {
              if (modalReqRef.current === seq) setActiveModal({ type: "revisions", data: revData });
            })
            .catch((e) => setActionError(formatStrategyError(e)));
        }}
        onOpenLimits={(s) => {
          const seq = ++modalReqRef.current;
          void strategiesApi
            .getConfig(s.sid)
            .then((detail) => {
              if (modalReqRef.current === seq) setActiveModal({ type: "limits", detail });
            })
            .catch((e) => setActionError(formatStrategyError(e)));
        }}
        onOpenCredential={(s) => openModal({ type: "credential", sid: s.sid, version: s.credential_version })}
        // N1: explicit confirm modal for external apply & archive (NEVER silently auto-fill confirm_sid!)
        onApplyExternal={(s) => openModal({ type: "confirm", s, action: "apply" })}
        onCancelApply={(s) => void handleCancelApply(s)}
        onArchiveToggle={(s) => {
          if (s.state === "ARCHIVED") {
            void handleUnarchive(s);
          } else {
            openModal({ type: "confirm", s, action: "archive" });
          }
        }}
      />
      {activeModal?.type === "confirm" && (
        <ConfirmActionDialog
          strategy={activeModal.s}
          action={activeModal.action}
          onClose={() => openModal(null)}
          onDone={() => void refresh()}
        />
      )}
      {activeModal?.type === "rename" && (
        <RenameStrategyDialog
          strategy={activeModal.s}
          onClose={() => openModal(null)}
          onDone={() => void refresh()}
        />
      )}
      {activeModal?.type === "stop_all" && (
        <StopAllDialog onClose={() => openModal(null)} onDone={() => void refresh()} />
      )}
      {activeModal?.type === "create" && (
        <StrategyConfigDialog
          mode="create"
          existing={null}
          existingSids={(data?.items ?? []).map((s) => s.sid)}
          entriesState={entriesState}
          onReloadEntries={reloadEntries}
          availableAccounts={accounts.map((a) => a.account_id)}
          onClose={() => openModal(null)}
          onDone={() => void refresh()}
        />
      )}
      {activeModal?.type === "edit" && (
        <StrategyConfigDialog
          mode="edit"
          existing={activeModal.detail}
          entriesState={entriesState}
          onReloadEntries={reloadEntries}
          availableAccounts={accounts.map((a) => a.account_id)}
          onClose={() => openModal(null)}
          onDone={() => void refresh()}
        />
      )}
      {activeModal?.type === "revisions" && (
        <RevisionsDialog data={activeModal.data} onClose={() => openModal(null)} onDone={() => void refresh()} />
      )}
      {activeModal?.type === "limits" && (
        <LimitsAutoRestoreDialog
          detail={activeModal.detail}
          onClose={() => openModal(null)}
          onDone={() => void refresh()}
        />
      )}
      {activeModal?.type === "credential" && (
        <CredentialOnceModal
          sid={activeModal.sid}
          currentVersion={activeModal.version}
          onClose={() => openModal(null)}
          onDone={() => void refresh()}
        />
      )}
    </>
  );
}
