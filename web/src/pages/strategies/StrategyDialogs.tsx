/* 策略控制与配置管理弹窗集合：停机/重启/暂停确认、StopAll、新建/编辑草稿、历史回滚、限额与自动恢复、一次性口令。 */

import { useEffect, useRef, useState, type FormEvent, type ReactNode } from "react";

import {
  allocationsApi,
  type AccountAllocationsResp,
  type AllocPrecheckResp,
} from "../../api/allocations";
import {
  newRequestId,
  strategiesApi,
  type IssueCredentialResp,
  type StrategyConfigDetailResp,
  type StrategyEntrySchema,
  type StrategyInitialAllocationInput,
  type StrategyInitialHoldingInput,
  type StrategyRevisionsResp,
  type StrategySummaryView,
} from "../../api/strategies";
import { fmtInt } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import {
  fmtE4OrPending,
  precheckItemLabel,
  precheckWarningLabel,
  sumPositiveOwnerCashE4,
  yuanToE4,
} from "../allocations/helpers";
import {
  buildDefaultParamsFromSchema,
  DISCONNECT_GRACE_HINT,
  DUPLICATE_SESSION_OPTIONS,
  findSelectOption,
  formatStrategyError,
  launchRevisionOptions,
  mergeEditedStrategyConfig,
  mergeParamsOnEntrySwitch,
  ON_START_ORDERS_OPTIONS,
  resolveParamsProperties,
  STOP_ORDERS_OPTIONS,
  STRATEGY_KIND_OPTIONS,
  STRATEGY_MODE_OPTIONS,
  validateParamsAgainstSchema,
} from "./helpers";
import { ParamsForm } from "./ParamsForm";

export type ConfirmableAction = "start" | "stop" | "restart" | "pause" | "archive" | "apply";

export function ConfirmActionDialog({
  strategy,
  action,
  initialError = null,
  onClose,
  onDone,
}: {
  strategy: StrategySummaryView;
  action: ConfirmableAction;
  initialError?: string | null;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const [confirmSid, setConfirmSid] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const defaultReasonMap: Record<ConfirmableAction, string> = {
    start: "manual_start",
    stop: "manual_stop",
    restart: "manual_restart",
    pause: "manual_pause",
    archive: "manual_archive",
    apply: "manual_apply",
  };
  const [reason, setReason] = useState(defaultReasonMap[action]);
  const [targetRev, setTargetRev] = useState<string>(String(strategy.current_rev));
  const [cancelOpen, setCancelOpen] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(initialError);

  const needsConfirmSid = action !== "start";
  const canSubmit =
    !submitting &&
    (!needsConfirmSid || confirmSid === strategy.sid) &&
    reason.trim().length > 0 &&
    operator.trim().length > 0;
  const titleMap: Record<ConfirmableAction, string> = {
    start: `启动策略 ${strategy.sid}`,
    stop: `停止策略 ${strategy.sid}`,
    restart: `重启策略 ${strategy.sid}`,
    pause: `风控暂停策略 ${strategy.sid}`,
    archive: `归档策略 ${strategy.sid}`,
    apply: `应用外部策略配置 ${strategy.sid}`,
  };
  const revOptions = launchRevisionOptions(strategy);

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    if (!canSubmit) return;
    setSubmitting(true);
    setError(null);
    const reqId = newRequestId(`strat-${action}`);
    const trev = Number(targetRev);
    const chosenRev = Number.isInteger(trev) && trev > 0 ? trev : strategy.current_rev;
    try {
      if (action === "start") {
        const res = await strategiesApi.start(strategy.sid, {
          expected_rev: strategy.action_rev,
          expected_run_id: strategy.run_id,
          target_rev: chosenRev,
          request_id: reqId,
          actor: operator.trim(),
        });
        toast(
          res.risk_paused
            ? `策略 ${strategy.sid} 已启动 (rev ${chosenRev})，但风控暂停仍生效`
            : `策略 ${strategy.sid} 已启动 (rev ${chosenRev})`,
          res.risk_paused ? "warn" : "ok",
        );
      } else if (action === "stop") {
        await strategiesApi.stop(strategy.sid, {
          confirm_sid: confirmSid,
          expected_rev: strategy.action_rev,
          expected_run_id: strategy.run_id,
          reason: reason.trim(),
          request_id: reqId,
          actor: operator.trim(),
        });
        toast(`${titleMap[action]} 已提交`, "ok");
      } else if (action === "restart") {
        await strategiesApi.restart(strategy.sid, {
          confirm_sid: confirmSid,
          expected_rev: strategy.action_rev,
          expected_run_id: strategy.run_id,
          target_rev: chosenRev,
          reason: reason.trim(),
          request_id: reqId,
          actor: operator.trim(),
        });
        toast(`${titleMap[action]} 已提交`, "ok");
      } else if (action === "pause") {
        await strategiesApi.pause(strategy.sid, {
          confirm_sid: confirmSid,
          reason: reason.trim(),
          cancel_open: cancelOpen,
          request_id: reqId,
          actor: operator.trim(),
        });
        toast(`${titleMap[action]} 已提交`, "ok");
      } else if (action === "archive") {
        await strategiesApi.archive(strategy.sid, {
          confirm_sid: confirmSid,
          expected_rev: strategy.action_rev,
          expected_run_id: strategy.run_id,
          actor: operator.trim(),
        });
        toast(`已归档策略 ${strategy.sid}`, "ok");
      } else {
        const res = await strategiesApi.applyConfig(strategy.sid, {
          target_rev: chosenRev,
          expected_rev: strategy.action_rev,
          expected_run_id: strategy.run_id,
          confirm_sid: confirmSid,
          reason: reason.trim(),
          request_id: reqId,
          actor: operator.trim(),
        });
        toast(res.switched ? `已应用 rev ${chosenRev}` : "已进入切换屏障 switch_wait", "ok");
      }
      onDone();
      onClose();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal">
        <div className="modal-head">
          <span className="title">{titleMap[action]}</span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          {error && <div className="banner banner-danger">{error}</div>}
          {action === "archive" && (
            <div className="banner banner-warn">
              归档将关闭自动恢复并<strong>立即吊销</strong>外部策略口令，归档后不可启动或登录。
            </div>
          )}
          <div className="muted">
            CAS 版本：<code className="mono">action_rev={strategy.action_rev}</code> ·{" "}
            <code className="mono">run_id={strategy.run_id ?? "null"}</code>
          </div>
          {(action === "start" || action === "restart" || action === "apply") && (
            <label className="b10-field">
              <span>目标配置版本 (target_rev)</span>
              <select aria-label="目标配置版本" value={targetRev} onChange={(e) => setTargetRev(e.target.value)}>
                {revOptions.map((opt) => (
                  <option key={opt.rev} value={String(opt.rev)}>
                    {opt.label}
                  </option>
                ))}
              </select>
            </label>
          )}
          {action === "pause" && (
            <label className="b10-check">
              <input type="checkbox" checked={cancelOpen} onChange={(e) => setCancelOpen(e.target.checked)} />
              <span>同时撤销该策略全部未终态挂单 (cancel_open)</span>
            </label>
          )}
          <label className="b10-field">
            <span>操作人 (operator)</span>
            <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} required />
          </label>
          <label className="b10-field">
            <span>原因 (reason)</span>
            <input type="text" value={reason} onChange={(e) => setReason(e.target.value)} required />
          </label>
          {needsConfirmSid && (
            <label className="b10-field">
              <span>
                二次确认：请输入策略 ID <code className="mono">{strategy.sid}</code>
              </span>
              <input
                type="text"
                placeholder={strategy.sid}
                value={confirmSid}
                onChange={(e) => setConfirmSid(e.target.value)}
              />
            </label>
          )}
          <div className="modal-foot">
            <Button onClick={onClose} disabled={submitting}>
              取消
            </Button>
            <Button
              type="submit"
              variant={action === "stop" || action === "pause" || action === "archive" ? "danger" : "primary"}
              disabled={!canSubmit}
            >
              {submitting ? "提交中..." : "确认执行"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}

export function StopAllDialog({ onClose, onDone }: { onClose: () => void; onDone: () => void }): ReactNode {
  const [confirm, setConfirm] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [reason, setReason] = useState("operator_stop_all");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const canSubmit = !submitting && confirm === "STOP-ALL" && reason.trim().length > 0;

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    if (!canSubmit) return;
    setSubmitting(true);
    setError(null);
    try {
      const res = await strategiesApi.stopAll({
        confirm,
        reason: reason.trim(),
        request_id: newRequestId("stop-all"),
        actor: operator.trim() || "web:operator",
      });
      toast(`已停止 ${res.stopped.length} 个托管策略`, res.errors.length ? "warn" : "ok");
      onDone();
      onClose();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal">
        <div className="modal-head">
          <span className="title">一键停止全部托管策略 (STOP-ALL)</span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          {error && <div className="banner banner-danger">{error}</div>}
          <div className="banner banner-warn">
            该操作将停止全部运行中的托管策略，并同步清理已停止托管策略的期望状态及撤单任务。
          </div>
          <label className="b10-field">
            <span>操作人</span>
            <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} />
          </label>
          <label className="b10-field">
            <span>原因</span>
            <input type="text" value={reason} onChange={(e) => setReason(e.target.value)} />
          </label>
          <label className="b10-field">
            <span>
              请输入确认词 <code className="mono">STOP-ALL</code>
            </span>
            <input type="text" placeholder="STOP-ALL" value={confirm} onChange={(e) => setConfirm(e.target.value)} />
          </label>
          <div className="modal-foot">
            <Button onClick={onClose}>取消</Button>
            <Button type="submit" variant="danger" disabled={!canSubmit}>
              {submitting ? "执行中..." : "确认全部停止"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}

interface InitHoldingDraft {
  symbol: string;
  qty: string;
  sellableQty: string;
}

interface InitAccountAllocDraft {
  cashYuan: string;
  holdings: InitHoldingDraft[];
}

const EMPTY_INIT_ALLOC_DRAFT: InitAccountAllocDraft = {
  cashYuan: "0",
  holdings: [],
};

export function StrategyConfigDialog({
  mode,
  existing,
  entries,
  availableAccounts,
  initialSharedAllocs,
  initialAllocPrechecks,
  onClose,
  onDone,
}: {
  mode: "create" | "edit";
  existing: StrategyConfigDetailResp | null;
  entries: StrategyEntrySchema[];
  availableAccounts: string[];
  initialSharedAllocs?: Record<string, AccountAllocationsResp>;
  initialAllocPrechecks?: Record<string, AllocPrecheckResp>;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const cur = (existing?.current_config ?? {}) as Record<string, unknown>;
  const [sid, setSid] = useState(existing?.sid ?? "");
  const [displayName, setDisplayName] = useState(existing?.display_name ?? "");
  const [kind, setKind] = useState<string>(String(cur.kind ?? "managed"));
  const [runMode, setRunMode] = useState<string>(String(cur.mode ?? "paper"));
  const [entry, setEntry] = useState<string>(String(cur.entry ?? entries[0]?.entry ?? "strategies.sma_cross:SmaCrossStrategy"));
  const [accountsText, setAccountsText] = useState<string>(
    Array.isArray(cur.allowed_accounts)
      ? (cur.allowed_accounts as string[]).join(",")
      : (availableAccounts[0] ?? ""),
  );
  const [canTrade, setCanTrade] = useState<boolean>(Boolean(cur.can_trade ?? false));
  const [cod, setCod] = useState<boolean>(Boolean(cur.cancel_on_disconnect ?? false));
  const [takeover, setTakeover] = useState<boolean>(Boolean(cur.takeover_required ?? false));
  const [exclusive, setExclusive] = useState<boolean>(Boolean(cur.exclusive_accounts ?? false));
  const [dupSession, setDupSession] = useState<string>(String(cur.duplicate_session ?? "reject"));
  const [stopOrders, setStopOrders] = useState<string>(String(cur.stop_orders ?? "cancel"));
  const [onStartOrders, setOnStartOrders] = useState<string>(String(cur.on_start_orders ?? "cancel"));
  const [discGraceMs, setDiscGraceMs] = useState<string>(String(cur.disconnect_grace_ms ?? 3000));
  const [envPass, setEnvPass] = useState<string>(
    Array.isArray(cur.env_passthrough) ? (cur.env_passthrough as string[]).join(",") : "",
  );
  const initSchema = entries.find((e) => e.entry === entry);
  const [paramsObj, setParamsObj] = useState<Record<string, unknown>>(() =>
    cur.params && typeof cur.params === "object" && !Array.isArray(cur.params)
      ? { ...(cur.params as Record<string, unknown>) }
      : buildDefaultParamsFromSchema(initSchema),
  );
  const [paramsJson, setParamsJson] = useState<string>(() =>
    JSON.stringify(
      cur.params && typeof cur.params === "object" && !Array.isArray(cur.params)
        ? cur.params
        : buildDefaultParamsFromSchema(initSchema),
      null,
      2,
    ),
  );
  const [paramsMode, setParamsMode] = useState<"form" | "json">(() =>
    Object.keys(resolveParamsProperties(initSchema?.params_schema)).length > 0 ? "form" : "json",
  );
  const [paramsDraftErrors, setParamsDraftErrors] = useState<boolean>(false);
  const [paramsSubmitErrors, setParamsSubmitErrors] = useState<Record<string, string>>({});
  const [entrySwitchNotice, setEntrySwitchNotice] = useState<string | null>(null);
  const entryDraftsRef = useRef<Record<string, Record<string, unknown>>>({});
  const [confirmSid, setConfirmSid] = useState("");
  const [publishNow, setPublishNow] = useState(mode === "create");
  const [note, setNote] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  // Shared-account status & initial allocation drafts (create mode)
  const [allocByAcc, setAllocByAcc] = useState<Record<string, AccountAllocationsResp>>(() => ({
    ...(initialSharedAllocs ?? {}),
  }));
  const [initDrafts, setInitDrafts] = useState<Record<string, InitAccountAllocDraft>>({});
  const [precheckByAcc, setPrecheckByAcc] = useState<Record<string, AllocPrecheckResp | null>>(() => ({
    ...(initialAllocPrechecks ?? {}),
  }));
  const [precheckingAcc, setPrecheckingAcc] = useState<string | null>(null);
  const [reconcilingAcc, setReconcilingAcc] = useState<string | null>(null);
  const [reconcileHintByAcc, setReconcileHintByAcc] = useState<Record<string, boolean>>({});
  const [allocErrByAcc, setAllocErrByAcc] = useState<Record<string, string | null>>({});
  const fetchedAccsRef = useRef<Set<string>>(new Set(Object.keys(initialSharedAllocs ?? {})));

  const selectedAccounts = accountsText
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const selectedAccountsKey = selectedAccounts.join(",");

  useEffect(() => {
    const missing = selectedAccountsKey
      .split(",")
      .map((s) => s.trim())
      .filter((acc) => acc.length > 0 && !fetchedAccsRef.current.has(acc));
    if (missing.length === 0) return;
    const ac = new AbortController();
    for (const acc of missing) {
      fetchedAccsRef.current.add(acc);
      void allocationsApi
        .get(acc, ac.signal)
        .then((res) => {
          if (ac.signal.aborted) return;
          setAllocByAcc((prev) => ({ ...prev, [acc]: res }));
        })
        .catch(() => {
          if (ac.signal.aborted) return;
          fetchedAccsRef.current.delete(acc);
        });
    }
    return () => ac.abort();
  }, [selectedAccountsKey]);

  const activeSharedAccounts = selectedAccounts.filter((acc) => allocByAcc[acc]?.state === "ACTIVE");
  const unjoinedSharedAccounts =
    mode === "edit" && existing
      ? activeSharedAccounts.filter((acc) => {
          const info = allocByAcc[acc];
          return !info?.owners.some((o) => o.owner === existing.sid && o.state === "ACTIVE" && !o.trade_suspended);
        })
      : [];

  function getDraft(acc: string): InitAccountAllocDraft {
    return initDrafts[acc] ?? EMPTY_INIT_ALLOC_DRAFT;
  }

  function updateDraft(acc: string, updater: (curDraft: InitAccountAllocDraft) => InitAccountAllocDraft): void {
    setPrecheckByAcc((prev) => ({ ...prev, [acc]: null }));
    setAllocErrByAcc((prev) => ({ ...prev, [acc]: null }));
    setInitDrafts((prev) => ({
      ...prev,
      [acc]: updater(prev[acc] ?? EMPTY_INIT_ALLOC_DRAFT),
    }));
  }

  function parseAccountInitAlloc(acc: string): { payload: StrategyInitialAllocationInput | null; err: string | null } {
    const d = getDraft(acc);
    const cashE4 = yuanToE4(d.cashYuan.trim() || "0");
    if (cashE4 === null) {
      return {
        payload: null,
        err: `账户 ${acc} 初始资金格式不正确（须为非负数且最多 4 位小数）`,
      };
    }
    const holdings: StrategyInitialHoldingInput[] = [];
    const seenSyms = new Set<string>();
    for (const h of d.holdings) {
      const sym = h.symbol.trim().toUpperCase();
      if (!sym) continue;
      if (seenSyms.has(sym)) {
        return { payload: null, err: `账户 ${acc} 初始持仓包含重复股票代码 ${sym}` };
      }
      const q = Number.parseInt(h.qty, 10);
      const s = Number.parseInt(h.sellableQty, 10);
      if (!Number.isInteger(q) || q <= 0 || !Number.isInteger(s) || s < 0 || s > q) {
        return {
          payload: null,
          err: `账户 ${acc} 持仓 ${sym} 股数不合法（须满足 0 ≤ 可卖股数 ≤ 总股数且总股数 > 0）`,
        };
      }
      seenSyms.add(sym);
      holdings.push({ symbol: sym, qty: q, sellable_qty: s });
    }
    return {
      payload: { account_id: acc, cash_e4: cashE4, holdings },
      err: null,
    };
  }

  async function runAccountPrecheck(acc: string): Promise<void> {
    const { payload, err } = parseAccountInitAlloc(acc);
    if (err || !payload) {
      setAllocErrByAcc((prev) => ({ ...prev, [acc]: err ?? "参数格式不正确" }));
      return;
    }
    setPrecheckingAcc(acc);
    setAllocErrByAcc((prev) => ({ ...prev, [acc]: null }));
    setReconcileHintByAcc((prev) => ({ ...prev, [acc]: false }));
    try {
      const res = await allocationsApi.precheck(acc, {
        members: [
          {
            sid: sid.trim() || "new_strategy",
            cash_e4: payload.cash_e4,
            holdings: payload.holdings,
          },
        ],
      });
      setPrecheckByAcc((prev) => ({ ...prev, [acc]: res }));
    } catch (e) {
      const msg = formatStrategyError(e);
      setAllocErrByAcc((prev) => ({ ...prev, [acc]: msg }));
      if (msg.includes("reconcile") || msg.includes("snapshot") || msg.includes("对账") || msg.includes("409")) {
        setReconcileHintByAcc((prev) => ({ ...prev, [acc]: true }));
      }
    } finally {
      setPrecheckingAcc(null);
    }
  }

  async function handleQuickReconcileAcc(acc: string): Promise<void> {
    setReconcilingAcc(acc);
    setAllocErrByAcc((prev) => ({ ...prev, [acc]: null }));
    try {
      await allocationsApi.reconcile(acc, {
        confirm_account_id: acc,
        actor: operator.trim() || "web:operator",
      });
      toast(`账户 ${acc} 已完成全量对账，正在重新核对`, "ok");
      setReconcileHintByAcc((prev) => ({ ...prev, [acc]: false }));
      await runAccountPrecheck(acc);
    } catch (e) {
      setAllocErrByAcc((prev) => ({ ...prev, [acc]: formatStrategyError(e) }));
    } finally {
      setReconcilingAcc(null);
    }
  }

  const selectedSchema = entries.find((e) => e.entry === entry);
  const hasSelectedSchema = Object.keys(resolveParamsProperties(selectedSchema?.params_schema)).length > 0;
  const envPassthroughList = envPass
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const kindOption = findSelectOption(STRATEGY_KIND_OPTIONS, kind);
  const modeOption = kind === "unmanaged_sdk" ? undefined : findSelectOption(STRATEGY_MODE_OPTIONS, runMode);
  const dupOption = findSelectOption(DUPLICATE_SESSION_OPTIONS, dupSession);
  const stopOrdersOption = findSelectOption(STOP_ORDERS_OPTIONS, stopOrders);
  const onStartOrdersOption = findSelectOption(ON_START_ORDERS_OPTIONS, onStartOrders);

  function handleEntryChange(nextEntry: string): void {
    entryDraftsRef.current[entry] = paramsObj;
    setEntry(nextEntry);
    setParamsSubmitErrors({});
    setParamsDraftErrors(false);
    const nextSchema = entries.find((x) => x.entry === nextEntry);
    const nextHasSchema = Object.keys(resolveParamsProperties(nextSchema?.params_schema)).length > 0;
    const cached = entryDraftsRef.current[nextEntry];
    let nextParams: Record<string, unknown>;
    if (cached) {
      nextParams = cached;
      setEntrySwitchNotice(null);
    } else if (mode === "create") {
      nextParams = buildDefaultParamsFromSchema(nextSchema);
      setEntrySwitchNotice(null);
    } else {
      const { merged, droppedKeys, addedKeys } = mergeParamsOnEntrySwitch(paramsObj, nextSchema);
      nextParams = merged;
      if (droppedKeys.length > 0 || addedKeys.length > 0) {
        const parts: string[] = [];
        if (droppedKeys.length > 0) parts.push(`已移除不兼容旧字段：${droppedKeys.join("、")}`);
        if (addedKeys.length > 0) parts.push(`已补充新入口默认字段：${addedKeys.join("、")}`);
        setEntrySwitchNotice(`切换策略入口已自动迁移同名兼容参数（${parts.join("；")}）。`);
      } else {
        setEntrySwitchNotice(null);
      }
    }
    setParamsObj(nextParams);
    setParamsJson(JSON.stringify(nextParams, null, 2));
    setParamsMode(nextHasSchema ? "form" : "json");
  }

  const hasFailedPrecheck =
    mode === "create" &&
    activeSharedAccounts.some((acc) => {
      const pc = precheckByAcc[acc];
      return pc !== null && pc !== undefined && !pc.ok;
    });

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    setError(null);
    setParamsSubmitErrors({});

    const allowedAccounts = accountsText
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const envPassthrough = envPass
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);

    let parsedParams: Record<string, unknown> = {};
    if (kind === "unmanaged_sdk") {
      parsedParams =
        mode === "edit" && cur.params && typeof cur.params === "object" && !Array.isArray(cur.params)
          ? (cur.params as Record<string, unknown>)
          : {};
    } else if (paramsMode === "form" && hasSelectedSchema) {
      if (paramsDraftErrors) {
        setError("策略参数中存在格式错误，请先修正下方标红提示项。");
        return;
      }
      const { errors: vErrors } = validateParamsAgainstSchema(paramsObj, selectedSchema, envPassthrough);
      if (Object.keys(vErrors).length > 0) {
        setParamsSubmitErrors(vErrors);
        setError("策略参数校验未通过，请修正下方标红提示项后再提交。");
        return;
      }
      parsedParams = paramsObj;
    } else {
      try {
        const raw: unknown = JSON.parse(paramsJson || "{}");
        if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
          throw new Error("策略参数必须是 JSON 对象");
        }
        parsedParams = raw as Record<string, unknown>;
      } catch (err) {
        setError(`策略参数 JSON 格式错误：${err instanceof Error ? err.message : String(err)}`);
        return;
      }
    }

    const initialAllocations: StrategyInitialAllocationInput[] = [];
    if (mode === "create") {
      for (const acc of activeSharedAccounts) {
        const { payload, err } = parseAccountInitAlloc(acc);
        if (err || !payload) {
          setError(err ?? `账户 ${acc} 初始划拨参数格式不正确`);
          return;
        }
        initialAllocations.push(payload);
      }
    }

    // 合并到已有配置上，保留未在表单展示的字段
    const cfg = mergeEditedStrategyConfig(mode === "edit" ? (existing?.current_config ?? null) : null, {
      kind,
      mode: kind === "unmanaged_sdk" ? null : runMode,
      entry: kind === "unmanaged_sdk" ? null : entry.trim(),
      allowed_accounts: allowedAccounts,
      can_trade: canTrade,
      cancel_on_disconnect: cod,
      takeover_required: takeover,
      exclusive_accounts: exclusive,
      duplicate_session: dupSession,
      stop_orders: stopOrders,
      on_start_orders: onStartOrders,
      disconnect_grace_ms: Number(discGraceMs) || 3000,
      env_passthrough: envPassthrough,
      params: parsedParams,
    });

    setSubmitting(true);
    try {
      if (mode === "create") {
        await strategiesApi.create({
          sid: sid.trim(),
          display_name: displayName.trim() || null,
          config: cfg,
          request_id: newRequestId("strat-create"),
          actor: operator.trim() || "web:operator",
          publish: publishNow,
          note: note.trim() || null,
          ...(initialAllocations.length > 0 ? { initial_allocations: initialAllocations } : {}),
        });
        toast(`策略 ${sid.trim()} 创建成功`, "ok");
      } else if (existing) {
        await strategiesApi.saveConfig(existing.sid, {
          config: cfg,
          expected_config_rev: existing.current_rev,
          confirm_sid: confirmSid.trim() || null,
          request_id: newRequestId("strat-save"),
          actor: operator.trim() || "web:operator",
          note: note.trim() || null,
        });
        toast(`策略 ${existing.sid} 已保存新草稿版本 rev ${existing.current_rev + 1}`, "ok");
      }
      onDone();
      onClose();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal b10-modal-wide">
        <div className="modal-head">
          <span className="title">
            {mode === "create" ? "新建策略配置" : `编辑策略草稿 · ${existing?.sid} (current_rev=${existing?.current_rev})`}
          </span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          {error && <div className="banner banner-danger">{error}</div>}
          <div className="b10-grid-2">
            <label className="b10-field">
              <span>策略 ID (sid)</span>
              <input
                type="text"
                value={sid}
                disabled={mode === "edit"}
                onChange={(e) => setSid(e.target.value)}
                required
              />
            </label>
            {mode === "create" && (
              <label className="b10-field">
                <span>策略名称（展示用，可留空）</span>
                <input
                  type="text"
                  maxLength={64}
                  placeholder="如 沪深300双均线"
                  value={displayName}
                  onChange={(e) => setDisplayName(e.target.value)}
                />
                <span className="b10-hint">仅用于界面显示，不影响策略 ID 与运行；随时可改且不重启策略。</span>
              </label>
            )}
            <label className="b10-field">
              <span>策略托管方式</span>
              <select value={kind} onChange={(e) => setKind(e.target.value)}>
                {STRATEGY_KIND_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
              <span className={kindOption?.warn ? "b10-hint warn" : "b10-hint"}>{kindOption?.hint ?? ""}</span>
            </label>
            <label className="b10-field">
              <span>运行模式</span>
              <select value={runMode} onChange={(e) => setRunMode(e.target.value)} disabled={kind === "unmanaged_sdk"}>
                {STRATEGY_MODE_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
              <span className={modeOption?.warn ? "b10-hint warn" : "b10-hint"}>{modeOption?.hint ?? ""}</span>
            </label>
            <label className="b10-field">
              <span>策略入口 (strategies.&lt;mod&gt;:&lt;Class&gt;)</span>
              <input
                type="text"
                list="b10-strategy-entries"
                value={entry}
                disabled={kind === "unmanaged_sdk"}
                onChange={(e) => handleEntryChange(e.target.value)}
              />
              <datalist id="b10-strategy-entries">
                {entries.map((e) => (
                  <option key={e.entry} value={e.entry} />
                ))}
              </datalist>
            </label>
          </div>
          <div className="b10-field">
            <span>授权账户</span>
            {availableAccounts.length > 0 ? (
              <>
                {selectedAccounts.length > 0 && (
                  <div className="b10-inline-actions" style={{ flexWrap: "wrap", gap: 6, marginBottom: 6 }}>
                    {selectedAccounts.map((acc) => (
                      <Tag key={acc} tone="default">
                        <span className="mono">{acc}</span>{" "}
                        <button
                          type="button"
                          aria-label={`移除授权账户 ${acc}`}
                          style={{
                            border: "none",
                            background: "transparent",
                            color: "inherit",
                            cursor: "pointer",
                            padding: "0 2px",
                            fontWeight: 600,
                          }}
                          onClick={() => {
                            const next = selectedAccounts.filter((a) => a !== acc);
                            setAccountsText(next.join(","));
                          }}
                        >
                          ×
                        </button>
                      </Tag>
                    ))}
                  </div>
                )}
                <select
                  aria-label="选择授权账户"
                  value=""
                  disabled={availableAccounts.every((a) => selectedAccounts.includes(a))}
                  onChange={(e) => {
                    const picked = e.target.value;
                    if (!picked || selectedAccounts.includes(picked)) return;
                    setAccountsText([...selectedAccounts, picked].join(","));
                  }}
                >
                  <option value="">
                    {availableAccounts.every((a) => selectedAccounts.includes(a))
                      ? "所有可用账户均已添加"
                      : "+ 选择添加授权账户..."}
                  </option>
                  {availableAccounts
                    .filter((a) => !selectedAccounts.includes(a))
                    .map((acc) => (
                      <option key={acc} value={acc}>
                        {acc}
                      </option>
                    ))}
                </select>
              </>
            ) : (
              <input
                type="text"
                placeholder="暂无已发现账户，可手动输入（逗号分隔）"
                value={accountsText}
                onChange={(e) => setAccountsText(e.target.value)}
              />
            )}
          </div>

          {mode === "create" && activeSharedAccounts.length > 0 && (
            <div className="panel">
              <div className="panel-head">
                <span className="title">共享账户初始资金与持仓划拨（可选）</span>
              </div>
              <div className="panel-body">
                <div className="b10-hint">
                  所选账户已启用共享分账。创建策略时将自动加入该账户共享成员；以下初始资金与已有持仓均为可选（留空或填 0 表示暂不划拨，创建后仍可在共享账户分账页面随时调整）。
                </div>
                {canTrade && publishNow && !(cod && takeover && dupSession === "reject") && (
                  <div className="banner banner-warn">
                    交易已启用共享分账的账户时，须同时开启断线撤单、接管确认，并将重复连接处理设为拒绝。
                  </div>
                )}
                {activeSharedAccounts.map((acc) => {
                  const info = allocByAcc[acc];
                  const isCredit = info?.account_type === "CREDIT" || Boolean(info?.credit);
                  const draft = getDraft(acc);
                  const pc = precheckByAcc[acc] ?? null;
                  const accErr = allocErrByAcc[acc] ?? null;
                  const isPrechecking = precheckingAcc === acc;
                  const isReconciling = reconcilingAcc === acc;
                  const existingClaimsE4 = info ? sumPositiveOwnerCashE4(info.owners) : 0;
                  const refRemainingE4 = isCredit
                    ? info?.credit?.account.capacity_e4 !== null && info?.credit?.account.capacity_e4 !== undefined
                      ? Math.max(0, info.credit.account.capacity_e4 - existingClaimsE4)
                      : null
                    : (info?.unassigned?.cash_e4 ?? null);

                  return (
                    <div key={acc} className="b10-field">
                      <div className="b10-actions">
                        <strong className="mono">{acc}</strong>
                        <Tag tone="default">{isCredit ? "两融账户" : "普通股票账户"}</Tag>
                        {refRemainingE4 !== null && (
                          <span className="muted mono">
                            当前参考剩余可分配资金 {fmtE4OrPending(refRemainingE4)} 元
                          </span>
                        )}
                      </div>

                      {accErr && <div className="banner banner-danger">{accErr}</div>}

                      <label className="b10-field">
                        <span>初始资金（元）</span>
                        <input
                          type="text"
                          inputMode="decimal"
                          aria-label={`${acc} 初始资金（元）`}
                          placeholder="0（可留空）"
                          value={draft.cashYuan}
                          onChange={(e) => {
                            const v = e.target.value;
                            updateDraft(acc, (prev) => ({ ...prev, cashYuan: v }));
                          }}
                        />
                      </label>

                      <div className="b10-field">
                        <span>初始已有持仓（可选）</span>
                        {draft.holdings.map((h, hIdx) => (
                          <div key={hIdx} className="b10-actions">
                            <input
                              type="text"
                              placeholder="股票代码 如 600519.SH"
                              value={h.symbol}
                              onChange={(e) => {
                                const v = e.target.value;
                                updateDraft(acc, (prev) => ({
                                  ...prev,
                                  holdings: prev.holdings.map((hr, hi) => (hi === hIdx ? { ...hr, symbol: v } : hr)),
                                }));
                              }}
                            />
                            <input
                              type="number"
                              placeholder="总股数"
                              min={0}
                              value={h.qty}
                              onChange={(e) => {
                                const v = e.target.value;
                                updateDraft(acc, (prev) => ({
                                  ...prev,
                                  holdings: prev.holdings.map((hr, hi) => (hi === hIdx ? { ...hr, qty: v } : hr)),
                                }));
                              }}
                            />
                            <input
                              type="number"
                              placeholder="可卖股数"
                              min={0}
                              value={h.sellableQty}
                              onChange={(e) => {
                                const v = e.target.value;
                                updateDraft(acc, (prev) => ({
                                  ...prev,
                                  holdings: prev.holdings.map((hr, hi) =>
                                    hi === hIdx ? { ...hr, sellableQty: v } : hr,
                                  ),
                                }));
                              }}
                            />
                            <Button
                              type="button"
                              size="sm"
                              variant="ghost"
                              onClick={() =>
                                updateDraft(acc, (prev) => ({
                                  ...prev,
                                  holdings: prev.holdings.filter((_, hi) => hi !== hIdx),
                                }))
                              }
                            >
                              删除
                            </Button>
                          </div>
                        ))}
                        <div className="b10-actions">
                          <Button
                            type="button"
                            size="sm"
                            onClick={() =>
                              updateDraft(acc, (prev) => ({
                                ...prev,
                                holdings: [...prev.holdings, { symbol: "", qty: "0", sellableQty: "0" }],
                              }))
                            }
                          >
                            + 添加持仓
                          </Button>
                          <Button
                            type="button"
                            size="sm"
                            variant="primary"
                            onClick={() => void runAccountPrecheck(acc)}
                            disabled={isPrechecking || isReconciling}
                          >
                            {isPrechecking ? <Spinner /> : "核对"}
                          </Button>
                          {reconcileHintByAcc[acc] && (
                            <Button
                              type="button"
                              size="sm"
                              onClick={() => void handleQuickReconcileAcc(acc)}
                              disabled={isPrechecking || isReconciling}
                            >
                              {isReconciling ? <Spinner /> : "立即全量对账"}
                            </Button>
                          )}
                          {pc && (
                            <Tag tone={pc.ok ? "ok" : "danger"}>
                              {pc.ok ? "核对通过" : "核对未通过，请调整划拨额"}
                            </Tag>
                          )}
                        </div>
                      </div>

                      {pc && (
                        <>
                          <div className="b10-batch-summary mono">
                            {pc.account_type === "CREDIT" ? (
                              <div>
                                合计容量 <strong>{fmtE4OrPending(pc.capacity_e4)}</strong> 元（可用现金{" "}
                                {fmtE4OrPending(pc.available_cash_e4)} 元 + 担保比可新增融资{" "}
                                {fmtE4OrPending(pc.delta_l_max_e4)} 元）· 已有成员占用{" "}
                                <strong>{fmtE4OrPending(pc.existing_claimed_cash_e4 ?? 0)}</strong> 元 · 剩余可分配{" "}
                                <strong>{fmtE4OrPending(pc.remaining_capacity_e4 ?? pc.capacity_e4)}</strong> 元
                              </div>
                            ) : (
                              <div>
                                券商可用资金 <strong>{fmtE4OrPending(pc.available_cash_e4)}</strong> 元 · 已有成员占用{" "}
                                <strong>{fmtE4OrPending(pc.existing_claimed_cash_e4 ?? 0)}</strong> 元 · 剩余可分配{" "}
                                <strong>{fmtE4OrPending(pc.remaining_capacity_e4 ?? pc.capacity_e4)}</strong> 元
                              </div>
                            )}
                          </div>

                          {pc.warnings.length > 0 && (
                            <div className="banner banner-warn">
                              <ul className="b10-list">
                                {pc.warnings.map((w) => (
                                  <li key={w}>{precheckWarningLabel(w)}</li>
                                ))}
                              </ul>
                            </div>
                          )}

                          <table className="b10-table">
                            <thead>
                              <tr>
                                <th>核对项</th>
                                <th className="b10-num">需要</th>
                                <th className="b10-num">剩余可用</th>
                                <th>结果</th>
                              </tr>
                            </thead>
                            <tbody>
                              {pc.items.map((it) => {
                                const isQty = it.code.startsWith("HOLDING_");
                                return (
                                  <tr key={it.code}>
                                    <td>{precheckItemLabel(it.code)}</td>
                                    <td className="mono b10-num">
                                      {isQty ? `${fmtInt(it.need_e4)} 股` : `${fmtE4OrPending(it.need_e4)} 元`}
                                    </td>
                                    <td className="mono b10-num">
                                      {isQty ? `${fmtInt(it.have_e4)} 股` : `${fmtE4OrPending(it.have_e4)} 元`}
                                    </td>
                                    <td>
                                      <Tag tone={it.ok ? "ok" : "danger"}>{it.ok ? "通过" : "超出上限"}</Tag>
                                    </td>
                                  </tr>
                                );
                              })}
                            </tbody>
                          </table>
                        </>
                      )}
                    </div>
                  );
                })}
              </div>
            </div>
          )}

          {mode === "edit" && unjoinedSharedAccounts.length > 0 && (
            <div className="banner banner-warn">
              提示：账户 {unjoinedSharedAccounts.join("、")} 已启用共享分账，但当前策略尚未成为有效共享成员。保存草稿不受影响；若需在该账户交易并发布生效，请先前往「共享账户分账」页面添加成员并按需划拨资金或持仓。
            </div>
          )}
          <div className="b10-check-row">
            <label className="b10-check">
              <input type="checkbox" checked={canTrade} onChange={(e) => setCanTrade(e.target.checked)} />
              <span>允许下单交易</span>
            </label>
            <label className="b10-check">
              <input type="checkbox" checked={cod} onChange={(e) => setCod(e.target.checked)} />
              <span>断线自动撤单</span>
            </label>
            <label className="b10-check">
              <input type="checkbox" checked={takeover} onChange={(e) => setTakeover(e.target.checked)} />
              <span>启动前需接管确认</span>
            </label>
            <label className="b10-check">
              <input type="checkbox" checked={exclusive} onChange={(e) => setExclusive(e.target.checked)} />
              <span>独占账户（禁止共享）</span>
            </label>
            {mode === "create" && (
              <label className="b10-check">
                <input type="checkbox" checked={publishNow} onChange={(e) => setPublishNow(e.target.checked)} />
                <span>创建并立即发布</span>
              </label>
            )}
          </div>
          <div className="b10-grid-2">
            <label className="b10-field">
              <span>重复连接处理</span>
              <select value={dupSession} onChange={(e) => setDupSession(e.target.value)}>
                {DUPLICATE_SESSION_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
              <span className={dupOption?.warn ? "b10-hint warn" : "b10-hint"}>{dupOption?.hint ?? ""}</span>
            </label>
            <label className="b10-field">
              <span>策略与网关断线宽限（毫秒）</span>
              <input type="number" value={discGraceMs} onChange={(e) => setDiscGraceMs(e.target.value)} min={0} />
              <span className="b10-hint">{DISCONNECT_GRACE_HINT}</span>
            </label>
            <label className="b10-field">
              <span>停止时未成交挂单</span>
              <select value={stopOrders} onChange={(e) => setStopOrders(e.target.value)}>
                {STOP_ORDERS_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
              <span className={stopOrdersOption?.warn ? "b10-hint warn" : "b10-hint"}>
                {stopOrdersOption?.hint ?? ""}
              </span>
            </label>
            <label className="b10-field">
              <span>启动时遗留挂单</span>
              <select value={onStartOrders} onChange={(e) => setOnStartOrders(e.target.value)}>
                {ON_START_ORDERS_OPTIONS.map((opt) => (
                  <option key={opt.value} value={opt.value}>
                    {opt.label}
                  </option>
                ))}
              </select>
              <span className={onStartOrdersOption?.warn ? "b10-hint warn" : "b10-hint"}>
                {onStartOrdersOption?.hint ?? ""}
              </span>
            </label>
          </div>
          <label className="b10-field">
            <span>透传环境变量白名单（逗号分隔，仅限网关配置允许项）</span>
            <input type="text" placeholder="TICKFLOW_TOKEN" value={envPass} onChange={(e) => setEnvPass(e.target.value)} />
          </label>
          {kind !== "unmanaged_sdk" && (
            <ParamsForm
              entrySchema={selectedSchema}
              value={paramsObj}
              rawJsonText={paramsJson}
              mode={paramsMode}
              allowedAccounts={selectedAccounts}
              envPassthrough={envPassthroughList}
              isEditMode={mode === "edit"}
              onModeChange={setParamsMode}
              onChangeValue={(nextObj, nextJson) => {
                setParamsObj(nextObj);
                setParamsJson(nextJson);
                setParamsSubmitErrors({});
              }}
              onChangeRawJson={setParamsJson}
              onDraftErrorsChange={setParamsDraftErrors}
              externalErrors={paramsSubmitErrors}
              switchNotice={entrySwitchNotice}
            />
          )}
          <div className="b10-grid-2">
            <label className="b10-field">
              <span>操作人</span>
              <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} />
            </label>
            <label className="b10-field">
              <span>变更备注</span>
              <input type="text" value={note} onChange={(e) => setNote(e.target.value)} />
            </label>
          </div>
          {mode === "edit" && (
            <label className="b10-field">
              <span>若修改账户/交易权限/模式/运行类型，请输入策略 ID 确认 ({existing?.sid})</span>
              <input
                type="text"
                placeholder={existing?.sid}
                value={confirmSid}
                onChange={(e) => setConfirmSid(e.target.value)}
              />
            </label>
          )}
          <div className="modal-foot">
            <Button onClick={onClose}>取消</Button>
            <Button
              type="submit"
              variant="primary"
              disabled={submitting || (mode === "create" && (!sid.trim() || hasFailedPrecheck))}
            >
              {submitting ? "校验并保存..." : mode === "create" ? "创建策略" : "保存草稿版本"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}

export function RevisionsDialog({
  data,
  onClose,
  onDone,
}: {
  data: StrategyRevisionsResp;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const [busyRev, setBusyRev] = useState<number | null>(null);
  const [error, setError] = useState<string | null>(null);

  async function handleRollback(fromRev: number): Promise<void> {
    setBusyRev(fromRev);
    setError(null);
    try {
      await strategiesApi.rollback(data.sid, {
        from_rev: fromRev,
        expected_config_rev: data.current_rev,
        request_id: newRequestId("strat-rb"),
        actor: "web:operator",
        note: `rollback to rev ${fromRev}`,
      });
      toast(`已基于 rev ${fromRev} 创建新版本 rev ${data.current_rev + 1}`, "ok");
      onDone();
      onClose();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setBusyRev(null);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal b10-modal-wide">
        <div className="modal-head">
          <span className="title">配置历史与差异 · {data.sid}</span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <div className="modal-body">
          {error && <div className="banner banner-danger">{error}</div>}
          {data.revisions.map((r) => (
            <div key={r.rev} className="b10-rev-card">
              <div className="b10-rev-head">
                <strong className="mono">rev #{r.rev}</strong>
                <Tag>{r.kind}</Tag>
                {r.rev === data.current_rev && <Tag tone="accent">current</Tag>}
                {r.rev === data.effective_rev && <Tag tone="ok">effective</Tag>}
                {r.rev === data.restorable_rev && <Tag tone="ok">restorable</Tag>}
                <span className="muted">
                  {r.actor ?? "-"} · {r.note ?? ""}
                </span>
                <span className="spacer" />
                {r.rev !== data.current_rev && (
                  <Button size="sm" disabled={busyRev !== null} onClick={() => void handleRollback(r.rev)}>
                    {busyRev === r.rev ? "回滚中..." : `回滚到此版本(新建 rev ${data.current_rev + 1})`}
                  </Button>
                )}
              </div>
              {Object.keys(r.diff).length > 0 && <pre className="b10-diff mono">{JSON.stringify(r.diff, null, 2)}</pre>}
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}

export function LimitsAutoRestoreDialog({
  detail,
  onClose,
  onDone,
}: {
  detail: StrategyConfigDetailResp;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const [maxBuy, setMaxBuy] = useState(
    detail.limits.max_daily_buy_notional_e4 === null ? "" : String(detail.limits.max_daily_buy_notional_e4),
  );
  const [maxOpen, setMaxOpen] = useState(
    detail.limits.max_open_orders === null ? "" : String(detail.limits.max_open_orders),
  );
  const [maxRej, setMaxRej] = useState(
    detail.limits.max_consecutive_rejects === null ? "" : String(detail.limits.max_consecutive_rejects),
  );
  const [autoRestore, setAutoRestore] = useState(detail.auto_restore);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function saveLimits(): Promise<void> {
    setSubmitting(true);
    setError(null);
    try {
      await strategiesApi.updateLimits(detail.sid, {
        expected_limits_version: detail.limits.version,
        max_daily_buy_notional_e4: maxBuy.trim() ? Number(maxBuy) : null,
        max_open_orders: maxOpen.trim() ? Number(maxOpen) : null,
        max_consecutive_rejects: maxRej.trim() ? Number(maxRej) : null,
        request_id: newRequestId("strat-lim"),
        actor: "web:operator",
      });
      toast("限额已热更新", "ok");
      onDone();
      onClose();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  async function saveAutoRestore(): Promise<void> {
    setSubmitting(true);
    setError(null);
    try {
      await strategiesApi.updateAutoRestore(detail.sid, {
        auto_restore: autoRestore,
        expected_auto_restore_version: detail.auto_restore_version,
        request_id: newRequestId("strat-ar"),
        actor: "web:operator",
      });
      toast("自动恢复开关已更新", "ok");
      onDone();
      onClose();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal">
        <div className="modal-head">
          <span className="title">限额与自动恢复 · {detail.sid}</span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <div className="modal-body">
          {error && <div className="banner banner-danger">{error}</div>}
          <div className="b10-section">
            <div className="b10-section-title">
              风控限额 <code className="mono">limits_version={detail.limits.version}</code>
            </div>
            <label className="b10-field">
              <span>单日最大买入金额 (e4，留空不限)</span>
              <input type="number" value={maxBuy} onChange={(e) => setMaxBuy(e.target.value)} />
            </label>
            <label className="b10-field">
              <span>最大未终态挂单数 (max_open_orders)</span>
              <input type="number" value={maxOpen} onChange={(e) => setMaxOpen(e.target.value)} />
            </label>
            <label className="b10-field">
              <span>连续废单熔断阈值 (max_consecutive_rejects)</span>
              <input type="number" value={maxRej} onChange={(e) => setMaxRej(e.target.value)} />
            </label>
            <Button variant="primary" size="sm" disabled={submitting} onClick={() => void saveLimits()}>
              热更新限额
            </Button>
          </div>
          <div className="b10-section">
            <div className="b10-section-title">
              启动自动恢复 <code className="mono">auto_restore_version={detail.auto_restore_version}</code>
            </div>
            <label className="b10-check">
              <input type="checkbox" checked={autoRestore} onChange={(e) => setAutoRestore(e.target.checked)} />
              <span>允许随 Gateway 启动自动恢复 (auto_restore)</span>
            </label>
            <Button variant="primary" size="sm" disabled={submitting} onClick={() => void saveAutoRestore()}>
              保存自动恢复开关
            </Button>
          </div>
        </div>
      </div>
    </div>
  );
}

export function RenameStrategyDialog({
  strategy,
  onClose,
  onDone,
}: {
  strategy: StrategySummaryView;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const [name, setName] = useState(strategy.display_name ?? "");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const trimmed = name.trim();
  const hasControl = Array.from(trimmed).some((ch) => {
    const code = ch.charCodeAt(0);
    return code < 32 || code === 127;
  });
  const validationError =
    trimmed.length > 64
      ? "策略名称不能超过 64 个字符"
      : hasControl
        ? "策略名称不能包含控制字符"
        : null;

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    if (submitting || validationError) return;
    setSubmitting(true);
    setError(null);
    try {
      const nextVal = trimmed.length > 0 ? trimmed : null;
      await strategiesApi.setDisplayName(strategy.sid, nextVal);
      toast(nextVal ? `策略 ${strategy.sid} 已更名为「${nextVal}」` : `已清除策略 ${strategy.sid} 显示名称`, "ok");
      onDone();
      onClose();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal">
        <div className="modal-head">
          <span className="title">修改策略显示名称 · {strategy.sid}</span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          {error && <div className="banner banner-danger">{error}</div>}
          <label className="b10-field">
            <span>策略名称（展示用，留空则清除）</span>
            <input
              type="text"
              maxLength={64}
              placeholder="如 沪深300双均线（留空清除）"
              value={name}
              onChange={(e) => setName(e.target.value)}
            />
            {validationError ? (
              <span className="b10-hint warn">{validationError}</span>
            ) : (
              <span className="b10-hint">仅用于界面显示，不影响策略 ID、配置版本与运行状态；不会重启策略。</span>
            )}
          </label>
          <div className="modal-foot">
            <Button onClick={onClose} disabled={submitting}>
              取消
            </Button>
            <Button type="submit" variant="primary" disabled={submitting || Boolean(validationError)}>
              {submitting ? "保存中..." : "保存名称"}
            </Button>
          </div>
        </form>
      </div>
    </div>
  );
}

export function CredentialOnceModal({
  sid,
  currentVersion,
  initialResult = null,
  onClose,
  onDone,
}: {
  sid: string;
  currentVersion: number | null;
  initialResult?: IssueCredentialResp | null;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const [result, setResult] = useState<IssueCredentialResp | null>(initialResult);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  async function handleIssue(): Promise<void> {
    setSubmitting(true);
    setError(null);
    try {
      const resp = await strategiesApi.issueCredential(sid, {
        request_id: newRequestId("cred"),
        expected_credential_version: currentVersion,
        actor: "web:operator",
      });
      setResult(resp);
      onDone();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal">
        <div className="modal-head">
          <span className="title">外部策略口令签发 · {sid}</span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>
        <div className="modal-body">
          {error && <div className="banner banner-danger">{error}</div>}
          {result ? (
            result.already_issued || !result.secret ? (
              <div className="banner banner-warn">
                <strong>口令已签发（版本 v{result.credential_version}）</strong>
                <div>该请求为幂等重放（already_issued），服务端不保存明文口令，无法再次显示。如需新口令请重新发起轮换。</div>
              </div>
            ) : (
              <>
                <div className="banner banner-warn">
                  <strong>仅此一次显示！关闭弹窗后无法再次找回此口令。</strong>
                  <div>请立即复制并写入外部策略的受保护环境文件（POSIX 0600）。旧口令已立即失效。</div>
                </div>
                <div className="b10-secret-box mono" data-testid="issued-secret">
                  {result.secret}
                </div>
                <div className="muted">口令版本：v{result.credential_version}</div>
              </>
            )
          ) : (
            <>
              <div className="banner banner-warn">
                签发或轮换口令后，旧口令将<strong>立即失效</strong>且已有会话将被断开（无新旧并存期）。建议先停止策略再更换。
              </div>
              <div className="muted">
                当前口令版本：<code className="mono">{currentVersion ?? "未签发"}</code>
              </div>
              <div className="modal-foot">
                <Button onClick={onClose}>取消</Button>
                <Button variant="primary" disabled={submitting} onClick={() => void handleIssue()}>
                  {submitting ? "签发中..." : currentVersion ? "确认轮换口令" : "签发新口令"}
                </Button>
              </div>
            </>
          )}
          {result && (
            <div className="modal-foot">
              <Button variant="primary" onClick={onClose}>
                我已妥善保存，关闭
              </Button>
            </div>
          )}
        </div>
      </div>
    </div>
  );
}
