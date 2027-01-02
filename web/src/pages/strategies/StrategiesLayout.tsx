/* 策略页外层：4s 列表轮询、10s 业绩轮询、共享操作与弹窗。列表页和详情页在其中切换，不会重复轮询。 */

import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { Outlet, useLocation } from "react-router-dom";

import {
  newRequestId,
  strategiesApi,
  type PerfWindowKey,
  type StrategiesListResp,
  type StrategyConfigDetailResp,
  type StrategySummaryView,
} from "../../api/strategies";
import { useShell } from "../../shell/context";
import { toast } from "../../ui/Toast";

import { ArchiveStrategyDialog } from "../allocations/ExitDialogs";
import { formatStrategyError, reconcileRestoreSelection } from "./helpers";
import { filterFactsOf, pnlStateOf, selectionKey, usePerformance, type PerfSelection } from "./perf";
import { StrategiesContext, type StrategiesState } from "./strategiesContext";
import {
  ConfirmActionDialog,
  CredentialOnceModal,
  LimitsAutoRestoreDialog,
  RenameStrategyDialog,
  StopAllDialog,
  StrategyConfigDialog,
  type ConfirmableAction,
} from "./StrategyDialogs";
import { shouldReloadEntries, useStrategyEntries } from "./strategyEntries";
import { DEFAULT_STRATEGY_FILTER, filterStrategies, offersSelection, type StrategyFilter } from "./strategyFilter";

const POLL_MS = 4000;

type ActiveModal =
  | { type: "confirm"; s: StrategySummaryView; action: ConfirmableAction }
  | { type: "archive"; s: StrategySummaryView }
  | { type: "rename"; s: StrategySummaryView }
  | { type: "stop_all" }
  | { type: "create" }
  | { type: "edit"; detail: StrategyConfigDetailResp }
  | { type: "limits"; detail: StrategyConfigDetailResp }
  | { type: "credential"; sid: string; version: number | null };

export function StrategiesLayout(): ReactNode {
  const { health, accounts, hasToken } = useShell();
  const { pathname } = useLocation();
  const [data, setData] = useState<StrategiesListResp | null>(null);
  const [perfGroup, setPerfGroup] = useState<PerfSelection>("running");
  const [perfWindow, setPerfWindow] = useState<PerfWindowKey>("all");
  const { perf, reload: reloadPerf, select: selectSids } = usePerformance(hasToken, perfWindow);
  const { state: entries, reload: reloadEntries } = useStrategyEntries();
  const [selectedRestoreSids, setSelectedRestoreSids] = useState<Set<string>>(new Set());
  const [busySid, setBusySid] = useState<string | null>(null);
  const [loading, setLoading] = useState(false);
  // 轮询错误与操作错误分开保存，后台轮询成功不能清掉操作失败的提示
  const [pollError, setPollError] = useState<string | null>(null);
  const [actionError, setActionError] = useState<string | null>(null);
  const [modal, setModal] = useState<ActiveModal | null>(null);
  const knownRestorableSidsRef = useRef<Set<string> | null>(null);
  const listScroll = useRef(0);
  // 不写入 URL 或 localStorage：旧筛选可能藏起正在运行的策略，刷新后恢复默认
  const [listFilter, setFilter] = useState<StrategyFilter>(DEFAULT_STRATEGY_FILTER);
  const modalReqRef = useRef(0);
  const pollSeqRef = useRef({ issued: 0, applied: 0 });

  const setListFilter = useCallback((f: StrategyFilter) => {
    setFilter(f);
    if (!offersSelection(f)) setPerfGroup((g) => (g === "selected" ? "running" : g));
  }, []);
  const filterFacts = useMemo(() => filterFactsOf(perf.data), [perf.data]);
  const shown = useMemo(
    () => filterStrategies(data?.items ?? [], listFilter, filterFacts),
    [data, listFilter, filterFacts],
  );
  const pnl = useMemo(() => pnlStateOf(perf), [perf]);
  const selectedKey = perfGroup === "selected" ? selectionKey(shown.map((s) => s.sid)).key : null;
  useEffect(() => selectSids(selectedKey), [selectSids, selectedKey]);

  const openModal = useCallback((next: ActiveModal | null) => {
    modalReqRef.current += 1;
    setModal(next);
  }, []);

  // 换页后丢弃上一页的操作错误，以及仍在读取配置、尚未弹出的弹窗；已打开的弹窗保留（可能正显示一次性口令）
  useEffect(() => {
    modalReqRef.current += 1;
    setActionError(null);
  }, [pathname]);

  const entriesReady = entries.status === "ready";
  useEffect(() => {
    if (hasToken && !entriesReady) reloadEntries();
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 只在进入页面或登录后加载一次，之后由弹窗或用户触发
  }, [hasToken]);

  const refresh = useCallback(async () => {
    const seq = ++pollSeqRef.current.issued;
    // 较早发出的请求可能较晚返回，不能覆盖更新的结果
    const isStale = (): boolean => seq < pollSeqRef.current.applied;
    setLoading(true);
    try {
      const resp = await strategiesApi.list();
      if (isStale()) return;
      pollSeqRef.current.applied = seq;
      setData(resp);
      setPollError(null);
      // 保留用户取消的勾选，只默认勾选新出现的策略
      setSelectedRestoreSids((prev) => {
        const rec = reconcileRestoreSelection(prev, knownRestorableSidsRef.current, resp.last_run.restorable);
        knownRestorableSidsRef.current = rec.knownSids;
        return rec.selected;
      });
    } catch (err) {
      if (isStale()) return;
      pollSeqRef.current.applied = seq;
      setPollError(formatStrategyError(err));
    } finally {
      if (seq === pollSeqRef.current.issued) setLoading(false);
    }
  }, []);

  useEffect(() => {
    if (!hasToken) return;
    void refresh();
    const t = window.setInterval(() => {
      if (!document.hidden) void refresh();
    }, POLL_MS);
    return () => window.clearInterval(t);
  }, [refresh, hasToken]);

  async function run(busyKey: string, action: () => Promise<string>): Promise<void> {
    setBusySid(busyKey);
    setActionError(null);
    try {
      toast(await action(), "ok");
      reloadPerf();
      await refresh();
    } catch (err) {
      setActionError(formatStrategyError(err));
    } finally {
      setBusySid(null);
    }
  }

  function openWithConfig(s: StrategySummaryView, open: (detail: StrategyConfigDetailResp) => void): void {
    const seq = ++modalReqRef.current;
    void strategiesApi
      .getConfig(s.sid)
      .then((detail) => {
        if (modalReqRef.current === seq) open(detail);
      })
      .catch((e: unknown) => {
        if (modalReqRef.current === seq) setActionError(formatStrategyError(e));
      });
  }

  function openConfigModal(next: ActiveModal): void {
    if (shouldReloadEntries(entries)) reloadEntries();
    openModal(next);
  }

  const state: StrategiesState = {
    data,
    loading,
    safeMode: Boolean(health?.safe_mode),
    busySid,
    error: actionError ?? pollError,
    pollFailed: pollError !== null,
    perf,
    pnl,
    perfGroup,
    setPerfGroup,
    perfWindow,
    setPerfWindow,
    entries,
    refresh: () => {
      setActionError(null);
      void refresh();
      reloadPerf();
    },

    selectedRestoreSids,
    toggleRestoreSid: (sid) =>
      setSelectedRestoreSids((prev) => {
        const nxt = new Set(prev);
        if (nxt.has(sid)) nxt.delete(sid);
        else nxt.add(sid);
        return nxt;
      }),
    restoreSelected: () => {
      // 只提交勾选的策略，未勾选的绝不启动
      const sids = Array.from(selectedRestoreSids);
      if (sids.length === 0) return;
      void run("*", async () => {
        const res = await strategiesApi.restoreLastRun({
          sids,
          request_id: newRequestId("restore-last-run"),
          actor: "web:operator",
        });
        return `已恢复启动 ${res.started.length} 个策略`;
      });
    },
    listScroll,
    listFilter,
    setListFilter,
    filterFacts,
    shown,

    openStopAll: () => openModal({ type: "stop_all" }),
    openCreate: () => openConfigModal({ type: "create" }),
    openConfirm: (s, action) => openModal({ type: "confirm", s, action }),
    openRename: (s) => openModal({ type: "rename", s }),
    openEdit: (s) => openWithConfig(s, (detail) => openConfigModal({ type: "edit", detail })),
    openLimits: (s) => openWithConfig(s, (detail) => openModal({ type: "limits", detail })),
    openCredential: (s) => openModal({ type: "credential", sid: s.sid, version: s.credential_version }),
    resume: (s) =>
      void run(s.sid, async () => {
        await strategiesApi.resume(s.sid, { request_id: newRequestId("strat-resume"), actor: "web:operator" });
        return `策略 ${s.sid} 风控暂停已解除`;
      }),
    cancelApply: (s) =>
      void run(s.sid, async () => {
        await strategiesApi.cancelApply(s.sid, {
          expected_rev: s.action_rev,
          expected_run_id: s.run_id,
          actor: "web:operator",
        });
        return `已取消 ${s.sid} 切换屏障`;
      }),
    toggleArchive: (s) => {
      if (s.state !== "ARCHIVED") {
        openModal({ type: "archive", s });
        return;
      }
      void run(s.sid, async () => {
        await strategiesApi.unarchive(s.sid, { actor: "web:operator" });
        return `已取消归档 ${s.sid}。共享账户份额不会自动恢复，请到分账页激活成员并重新划拨`;
      });
    },
  };

  const close = (): void => openModal(null);
  const done = (): void => {
    reloadPerf();
    void refresh();
  };
  const availableAccounts = accounts.map((a) => a.account_id);

  return (
    <StrategiesContext.Provider value={state}>
      <Outlet />
      {modal?.type === "confirm" && (
        <ConfirmActionDialog strategy={modal.s} action={modal.action} onClose={close} onDone={done} />
      )}
      {modal?.type === "archive" && <ArchiveStrategyDialog sid={modal.s.sid} onClose={close} onDone={done} />}
      {modal?.type === "rename" && <RenameStrategyDialog strategy={modal.s} onClose={close} onDone={done} />}
      {modal?.type === "stop_all" && <StopAllDialog onClose={close} onDone={done} />}
      {modal?.type === "create" && (
        <StrategyConfigDialog
          mode="create"
          existing={null}
          existingSids={(data?.items ?? []).map((s) => s.sid)}
          entriesState={entries}
          onReloadEntries={reloadEntries}
          availableAccounts={availableAccounts}
          onClose={close}
          onDone={() => {
            // 否则新策略可能被当前筛选挡住
            setListFilter(DEFAULT_STRATEGY_FILTER);
            done();
          }}
        />
      )}
      {modal?.type === "edit" && (
        <StrategyConfigDialog
          mode="edit"
          existing={modal.detail}
          entriesState={entries}
          onReloadEntries={reloadEntries}
          availableAccounts={availableAccounts}
          onClose={close}
          onDone={done}
        />
      )}
      {modal?.type === "limits" && <LimitsAutoRestoreDialog detail={modal.detail} onClose={close} onDone={done} />}
      {modal?.type === "credential" && (
        <CredentialOnceModal sid={modal.sid} currentVersion={modal.version} onClose={close} onDone={done} />
      )}
    </StrategiesContext.Provider>
  );
}
