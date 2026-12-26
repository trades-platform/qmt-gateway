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
  type ConfigConfirmRequired,
  type IssueCredentialResp,
  type StrategyConfigDetailResp,
  type StrategyInitialAllocationInput,
  type StrategyInitialHoldingInput,
  type StrategyRevisionsResp,
  type StrategySummaryView,
} from "../../api/strategies";
import { fmtInt } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Modal } from "../../ui/Modal";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import { AllocActionDialog } from "../allocations/AllocationDialogs";
import {
  fmtE4OrPending,
  precheckItemLabel,
  precheckWarningLabel,
  sumPositiveOwnerCashE4,
  yuanToE4,
} from "../allocations/helpers";
import { ConfirmImpact } from "./ConfirmImpact";
import { EntryPicker, MissingSchemaNotice } from "./EntryPicker";
import {
  buildDefaultParamsFromSchema,
  confirmRequiredFrom,
  DEFAULT_DISCONNECT_GRACE_MS,
  DISCONNECT_GRACE_HINT,
  disconnectGraceError,
  DUPLICATE_SESSION_OPTIONS,
  findSelectOption,
  formatStrategyError,
  launchRevisionOptions,
  linkedAccountKey,
  mergeEditedStrategyConfig,
  mergeParamsOnEntrySwitch,
  ON_START_ORDERS_OPTIONS,
  partitionParamsByGroup,
  resolveParamsSchema,
  serverErrorField,
  STOP_ORDERS_OPTIONS,
  STRATEGY_KIND_OPTIONS,
  STRATEGY_MODE_OPTIONS,
  syncLinkedAccount,
  topLevelSymbols,
  validateParamsAgainstSchema,
} from "./helpers";
import {
  holdingsToBringIn,
  selfTradeConflicts,
  suggestIdentity,
  unassignedHoldings,
  type HoldingRow,
} from "./linkage";
import { SymbolInput } from "./paramWidgets";
import { ParamsFields, ParamsForm } from "./ParamsForm";
import type { StrategyEntriesState } from "./strategyEntries";
import { checkSymbol } from "./symbolInput";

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
    <Modal title={titleMap[action]} ariaLabel={titleMap[action]} size="md" busy={submitting} onClose={onClose}>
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
    </Modal>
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
    <Modal
      title="一键停止全部托管策略 (STOP-ALL)"
      ariaLabel="一键停止全部托管策略 (STOP-ALL)"
      size="md"
      busy={submitting}
      onClose={onClose}
    >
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
            <Button onClick={onClose} disabled={submitting}>取消</Button>
            <Button type="submit" variant="danger" disabled={!canSubmit}>
              {submitting ? "执行中..." : "确认全部停止"}
            </Button>
          </div>
      </form>
    </Modal>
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

function describeRow(r: HoldingRow): string {
  return `${r.symbol} ${fmtInt(Number(r.qty))} 股（可卖 ${fmtInt(Number(r.sellableQty))}）`;
}

/** 位于折叠的「高级设置」中的字段；服务端报错时自动展开。 */
const ADVANCED_FIELDS = new Set([
  "on_start_orders",
  "stop_orders",
  "duplicate_session",
  "disconnect_grace_ms",
  "env_passthrough",
]);

function parseJsonObject(text: string): Record<string, unknown> | null {
  try {
    const v: unknown = JSON.parse(text || "{}");
    return v && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : null;
  } catch {
    return null;
  }
}

export function StrategyConfigDialog({
  mode,
  existing,
  entriesState,
  onReloadEntries,
  availableAccounts,
  existingSids = [],
  initialSharedAllocs,
  initialAllocPrechecks,
  onClose,
  onDone,
}: {
  mode: "create" | "edit";
  existing: StrategyConfigDetailResp | null;
  entriesState: StrategyEntriesState;
  onReloadEntries: () => void;
  availableAccounts: string[];
  /** 已有策略 ID（含已归档），用于避免建议重名 */
  existingSids?: readonly string[];
  initialSharedAllocs?: Record<string, AccountAllocationsResp>;
  initialAllocPrechecks?: Record<string, AllocPrecheckResp>;
  onClose: () => void;
  onDone: () => void;
}): ReactNode {
  const cur = (existing?.current_config ?? {}) as Record<string, unknown>;
  const { entries } = entriesState;
  // null 表示用户没有改过，跟随建议值
  const [sidInput, setSidInput] = useState<string | null>(existing?.sid ?? null);
  const [displayNameInput, setDisplayNameInput] = useState<string | null>(null);
  const [kind, setKind] = useState<string>(String(cur.kind ?? "managed"));
  const [runMode, setRunMode] = useState<string>(String(cur.mode ?? "paper"));
  const [entry, setEntry] = useState<string>(String(cur.entry ?? entries[0]?.entry ?? ""));
  const [accountsText, setAccountsText] = useState<string>(
    Array.isArray(cur.allowed_accounts)
      ? (cur.allowed_accounts as string[]).join(",")
      : (availableAccounts[0] ?? ""),
  );
  const [canTrade, setCanTrade] = useState<boolean>(Boolean(cur.can_trade ?? false));
  const [cod, setCod] = useState<boolean>(Boolean(cur.cancel_on_disconnect ?? false));
  const [takeover, setTakeover] = useState<boolean>(Boolean(cur.takeover_required ?? false));
  const [dupSession, setDupSession] = useState<string>(String(cur.duplicate_session ?? "reject"));
  const [stopOrders, setStopOrders] = useState<string>(String(cur.stop_orders ?? "cancel"));
  const [onStartOrders, setOnStartOrders] = useState<string>(String(cur.on_start_orders ?? "cancel"));
  const [discGraceMs, setDiscGraceMs] = useState<string>(String(cur.disconnect_grace_ms ?? DEFAULT_DISCONNECT_GRACE_MS));
  const [envPass, setEnvPass] = useState<string>(
    Array.isArray(cur.env_passthrough) ? (cur.env_passthrough as string[]).join(",") : "",
  );
  const selectedSchema = entries.find((e) => e.entry === entry);
  const [paramsObj, setParamsObj] = useState<Record<string, unknown>>(() =>
    cur.params && typeof cur.params === "object" && !Array.isArray(cur.params)
      ? { ...(cur.params as Record<string, unknown>) }
      : syncLinkedAccount(
          buildDefaultParamsFromSchema(selectedSchema),
          resolveParamsSchema(selectedSchema?.params_schema),
          availableAccounts.slice(0, 1),
          true,
        ),
  );
  const [paramsJson, setParamsJson] = useState<string>(() => JSON.stringify(paramsObj, null, 2));
  const [paramsMode, setParamsMode] = useState<"form" | "json">("form");
  // 没有策略定义时，只有用户主动选择才手工编辑 JSON
  const [manualJson, setManualJson] = useState(false);
  const [primaryDraftErrors, setPrimaryDraftErrors] = useState(false);
  const [paramsDraftErrors, setParamsDraftErrors] = useState(false);
  const [submitAttempted, setSubmitAttempted] = useState(false);
  // 每次提交失败递增，用于滚动到第一个出错的字段
  const [failSeq, setFailSeq] = useState(0);
  const formRef = useRef<HTMLFormElement>(null);
  const [paramsSubmitErrors, setParamsSubmitErrors] = useState<Record<string, string>>({});
  const [entrySwitchNotice, setEntrySwitchNotice] = useState<string | null>(null);
  const entryDraftsRef = useRef<Record<string, Record<string, unknown>>>({});
  const [confirmSid, setConfirmSid] = useState("");
  const [impact, setImpact] = useState<ConfigConfirmRequired | null>(null);
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [advancedError, setAdvancedError] = useState<{ field: string; msg: string } | null>(null);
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
  const [allocDialog, setAllocDialog] = useState<{ acc: string; kind: "enable" | "update_config" } | null>(null);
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
    const inFlight = new Set(missing);
    for (const acc of missing) {
      fetchedAccsRef.current.add(acc);
      void allocationsApi
        .get(acc, ac.signal)
        .then((res) => {
          if (ac.signal.aborted) return;
          inFlight.delete(acc);
          setAllocByAcc((prev) => ({ ...prev, [acc]: res }));
        })
        .catch(() => {
          if (ac.signal.aborted) return;
          fetchedAccsRef.current.delete(acc);
        });
    }
    return () => {
      ac.abort();
      // 被中止的查询下次要重新发起，否则该账户的分账信息会一直缺失
      for (const acc of inFlight) fetchedAccsRef.current.delete(acc);
    };
  }, [selectedAccountsKey]);

  async function reloadAlloc(acc: string): Promise<void> {
    try {
      const res = await allocationsApi.get(acc);
      setAllocByAcc((prev) => ({ ...prev, [acc]: res }));
    } catch (e) {
      toast(`账户 ${acc} 的分账设置刷新失败：${formatStrategyError(e)}`, "warn");
    }
  }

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
      const check = checkSymbol(h.symbol);
      if (check.kind === "empty") continue;
      if (check.kind !== "ok") {
        return { payload: null, err: `账户 ${acc} 初始持仓代码 ${h.symbol} 有误：${check.message}` };
      }
      const sym = check.symbol;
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

  const resolvedSchema = resolveParamsSchema(selectedSchema?.params_schema);
  const hasSchema = selectedSchema?.params_schema !== undefined;
  const isStrategyHosted = kind !== "unmanaged_sdk";
  const inForm = hasSchema && paramsMode === "form";
  // JSON 模式下核心参数与源码双向同步；源码有语法错误时为 null
  const primaryValue = inForm ? paramsObj : parseJsonObject(paramsJson);

  const symbols = primaryValue && isStrategyHosted ? topLevelSymbols(resolvedSchema, primaryValue) : [];
  const suggestion =
    mode === "create" && isStrategyHosted && hasSchema && primaryValue
      ? suggestIdentity(entry, resolvedSchema, primaryValue, existingSids)
      : { sid: "", displayName: "" };
  const sid = sidInput ?? suggestion.sid;
  const displayName = displayNameInput ?? suggestion.displayName;
  const heldSymbols = unassignedHoldings(activeSharedAccounts, allocByAcc);
  const conflictAccounts = isStrategyHosted ? selfTradeConflicts(selectedSchema, selectedAccounts, allocByAcc) : [];

  const savedParams = (cur.params ?? {}) as Record<string, unknown>;
  const accountKey = selectedAccounts.length === 1 ? linkedAccountKey(resolvedSchema) : null;
  const savedAccount = accountKey !== null && entry === cur.entry ? savedParams[accountKey] : null;
  const followedAccount =
    accountKey === null
      ? null
      : {
          key: accountKey,
          account: selectedAccounts[0]!,
          replaces:
            typeof savedAccount === "string" && savedAccount && savedAccount !== selectedAccounts[0]
              ? savedAccount
              : null,
        };

  function updateParams(edited: Record<string, unknown>): void {
    const next = syncLinkedAccount(edited, resolvedSchema, selectedAccounts);
    setParamsObj(next);
    setParamsJson(JSON.stringify(next, null, 2));
    setParamsSubmitErrors({});
    setImpact(null);
  }

  useEffect(() => {
    // JSON 有语法错误时不改写源码，提交前会再对齐一次
    if (!hasSchema || !primaryValue) return;
    const next = syncLinkedAccount(primaryValue, resolvedSchema, selectedAccounts, mode === "create");
    if (next !== primaryValue) updateParams(next);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 只在账户、入口或定义变化时跟随
  }, [selectedAccountsKey, entry, hasSchema]);

  useEffect(() => {
    // 弹窗先于策略定义打开：定义到达后选中第一个入口
    if (mode === "create" && entry === "" && !manualJson && entries.length > 0) handleEntryChange(entries[0]!.entry);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 只在定义变化时执行
  }, [entries]);

  useEffect(() => {
    if (failSeq === 0) return;
    // 等折叠区展开后再定位
    const id = requestAnimationFrame(() =>
      formRef.current?.querySelector("[data-invalid]")?.scrollIntoView({ block: "center" }),
    );
    return () => cancelAnimationFrame(id);
  }, [failSeq]);

  function fail(msg: string): void {
    setError(msg);
    setFailSeq((n) => n + 1);
  }

  // 高级设置默认折叠，新建时按运行模式联动，避免漏开实盘必需的保护
  function handleRunModeChange(next: string): void {
    setRunMode(next);
    if (mode !== "create") return;
    if (next === "live") {
      setCod(true);
      setTakeover(true);
      setDupSession("reject");
    } else {
      setCanTrade(false);
      setCod(false);
    }
  }

  const graceError = disconnectGraceError(discGraceMs, isStrategyHosted && runMode === "live");
  // 实盘策略进程只接受启用了共享分账的账户
  const unsharedAccounts =
    isStrategyHosted && runMode === "live" ? selectedAccounts.filter((acc) => allocByAcc[acc]?.enabled === false) : [];
  const liveMissing =
    isStrategyHosted && runMode === "live"
      ? [
          !canTrade && "允许下单交易",
          !cod && "断线自动撤单",
          !takeover && "启动前需接管确认",
          dupSession !== "reject" && "重复连接处理设为拒绝",
          graceError !== null && "断线宽限不超过 10000 毫秒",
        ].filter((x): x is string => typeof x === "string")
      : [];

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
    if (manualJson && entries.length === 0) {
      // 没有定义可参照，手工填写的 JSON 保持不变
      setEntry(nextEntry);
      return;
    }
    entryDraftsRef.current[entry] = paramsObj;
    setEntry(nextEntry);
    setParamsSubmitErrors({});
    setSubmitAttempted(false);
    setImpact(null);
    const nextSchema = entries.find((x) => x.entry === nextEntry);
    const cached = entryDraftsRef.current[nextEntry];
    let nextParams: Record<string, unknown>;
    if (cached) {
      nextParams = cached;
      setEntrySwitchNotice(null);
    } else if (mode === "create") {
      nextParams = syncLinkedAccount(
        buildDefaultParamsFromSchema(nextSchema),
        resolveParamsSchema(nextSchema?.params_schema),
        selectedAccounts,
        true,
      );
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
    setParamsMode("form");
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
    setAdvancedError(null);
    setSubmitAttempted(true);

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
    } else if (inForm) {
      const { errors: vErrors } = validateParamsAgainstSchema(paramsObj, selectedSchema, envPassthrough);
      if (Object.keys(vErrors).length > 0) {
        setParamsSubmitErrors(vErrors);
        fail("策略参数校验未通过，请修正标红的项后再提交。");
        return;
      }
      parsedParams = paramsObj;
    } else if (!hasSchema && !manualJson) {
      if (mode === "create" || entry !== cur.entry) {
        fail("还没有所选策略的参数定义，暂时无法提交。");
        return;
      }
      // 定义不可用时仍可修改账户等设置，参数保持原样
      parsedParams = paramsObj;
    } else {
      const parsed = parseJsonObject(paramsJson);
      if (!parsed) {
        fail("策略参数 JSON 格式错误：请填写合法的 JSON 对象。");
        return;
      }
      parsedParams = syncLinkedAccount(parsed, resolvedSchema, selectedAccounts);
      if (parsedParams !== parsed) updateParams(parsedParams);
    }
    if (isStrategyHosted && (primaryDraftErrors || paramsDraftErrors)) {
      fail("有输入尚未完成或格式有误，请先处理标红的项。");
      return;
    }

    if (graceError) {
      setAdvancedOpen(true);
      setAdvancedError({ field: "disconnect_grace_ms", msg: graceError });
      fail(graceError);
      return;
    }

    const initialAllocations: StrategyInitialAllocationInput[] = [];
    if (mode === "create") {
      for (const acc of activeSharedAccounts) {
        const { payload, err } = parseAccountInitAlloc(acc);
        if (err || !payload) {
          fail(err ?? `账户 ${acc} 初始划拨参数格式不正确`);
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
      duplicate_session: dupSession,
      stop_orders: stopOrders,
      on_start_orders: onStartOrders,
      disconnect_grace_ms: Number(discGraceMs) || DEFAULT_DISCONNECT_GRACE_MS,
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
      const required = confirmRequiredFrom(err);
      const field = serverErrorField(err);
      setImpact(required);
      if (required) {
        fail("此修改需要确认：请核对影响，并输入策略 ID 后再次保存。");
      } else if (field?.startsWith("params.")) {
        setParamsSubmitErrors({ [field.slice("params.".length)]: "服务端校验未通过，请检查该项" });
        fail(formatStrategyError(err));
      } else if (field !== null && ADVANCED_FIELDS.has(field)) {
        const msg =
          field === "on_start_orders"
            ? "移除代码时，「启动时遗留挂单」须设为「先全部撤掉」，否则原代码的挂单会无人处理。"
            : formatStrategyError(err);
        setAdvancedOpen(true);
        setAdvancedError({ field, msg });
        fail(msg);
      } else {
        fail(formatStrategyError(err));
      }
    } finally {
      setSubmitting(false);
    }
  }

  const summary = [
    sid.trim() || "未填写策略 ID",
    modeOption?.label,
    selectedAccounts.join("、") || "未选择账户",
    symbols.length > 3 ? `${symbols[0]} 等 ${symbols.length} 个` : symbols.join("、"),
  ]
    .filter(Boolean)
    .join(" · ");
  const cfgTitle =
    mode === "create"
      ? "新建策略配置"
      : `编辑策略草稿 · ${existing?.sid} (current_rev=${existing?.current_rev})`;

  return (
    <>
    <Modal
      title={cfgTitle}
      ariaLabel={cfgTitle}
      size="xl"
      busy={submitting || allocDialog !== null}
      onClose={onClose}
    >
      <form ref={formRef} className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          <section className="b10-section">
            <h4 className="b10-section-title">策略与核心参数</h4>
            {isStrategyHosted && (
              <EntryPicker
                state={entriesState}
                entry={entry}
                manual={manualJson}
                onChange={handleEntryChange}
                onReload={onReloadEntries}
              />
            )}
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
                            className="b10-tag-remove"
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
            {!isStrategyHosted ? (
              <div className="b10-hint">此类策略由外部程序运行，代码与参数在外部程序中设置。</div>
            ) : !hasSchema ? (
              !manualJson && (
                <MissingSchemaNotice
                  state={entriesState}
                  entry={entry}
                  onReload={onReloadEntries}
                  onManual={() => {
                    setManualJson(true);
                    setParamsMode("json");
                  }}
                />
              )
            ) : partitionParamsByGroup(resolvedSchema).primary.length === 0 ? (
              <div className="b10-hint">此策略没有声明交易代码等核心参数，请查看下方「策略参数」。</div>
            ) : primaryValue === null ? (
              <div className="b10-hint warn">参数 JSON 有语法错误，修正后可在这里编辑核心参数。</div>
            ) : (
              <ParamsFields
                key={entry}
                entrySchema={selectedSchema}
                value={primaryValue}
                groups={["primary"]}
                allowedAccounts={selectedAccounts}
                envPassthrough={envPassthroughList}
                isEditMode={mode === "edit"}
                onChange={updateParams}
                onDraftErrorsChange={setPrimaryDraftErrors}
                externalErrors={paramsSubmitErrors}
                submitAttempted={submitAttempted}
                heldSymbols={heldSymbols}
                followedAccount={followedAccount}
              />
            )}
            {conflictAccounts.map((acc) => (
              <div key={acc} className={runMode === "live" ? "banner banner-danger" : "banner banner-warn"} role="alert">
                <div>
                  此策略会在同一代码上同时挂买单和卖单，但账户 <span className="mono">{acc}</span>{" "}
                  禁止任何反向委托。{runMode === "live" ? "它的委托会被拒绝，" : "实盘运行时它的委托会被拒绝，"}
                  连续拒单还可能触发自动暂停。
                </div>
                <div className="b10-actions">
                  <Button size="sm" onClick={() => setAllocDialog({ acc, kind: "update_config" })}>
                    修改该账户的自成交设置...
                  </Button>
                </div>
              </div>
            ))}
          </section>
          {isStrategyHosted && (hasSchema || manualJson) && (
            <ParamsForm
              key={`params:${entry}`}
              entrySchema={selectedSchema}
              value={paramsObj}
              rawJsonText={paramsJson}
              mode={paramsMode}
              groups={["params", "advanced"]}
              allowedAccounts={selectedAccounts}
              envPassthrough={envPassthroughList}
              isEditMode={mode === "edit"}
              onModeChange={setParamsMode}
              onChangeValue={updateParams}
              onChangeRawJson={setParamsJson}
              onDraftErrorsChange={setParamsDraftErrors}
              externalErrors={paramsSubmitErrors}
              submitAttempted={submitAttempted}
              heldSymbols={heldSymbols}
              followedAccount={followedAccount}
              switchNotice={entrySwitchNotice}
            />
          )}
          <div className="b10-grid-2">
            <label className="b10-field">
              <span>策略 ID (sid)</span>
              <input
                type="text"
                value={sid}
                disabled={mode === "edit"}
                onChange={(e) => setSidInput(e.target.value)}
                onBlur={() => {
                  // 清空后恢复建议；等到离开输入框再恢复，不打断重新输入
                  if (mode === "create" && sidInput?.trim() === "") setSidInput(null);
                }}
                required
              />
              {mode === "create" && sidInput === null && sid && (
                <span className="b10-hint">根据策略和代码自动建议，可修改；创建后不能更改。</span>
              )}
            </label>
            {mode === "create" && (
              <label className="b10-field">
                <span>策略名称（展示用，可留空）</span>
                <input
                  type="text"
                  maxLength={64}
                  placeholder="如 沪深300双均线"
                  value={displayName}
                  onChange={(e) => setDisplayNameInput(e.target.value)}
                />
                <span className="b10-hint">仅用于界面显示，不影响策略 ID 与运行；随时可改且不重启策略。</span>
              </label>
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
                  const strayRows =
                    symbols.length > 0
                      ? draft.holdings.map((h) => h.symbol).filter((s) => s && !symbols.includes(s))
                      : [];
                  const bringIn = holdingsToBringIn(acc, symbols, heldSymbols, draft.holdings);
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
                            <SymbolInput
                              label={`${acc} 第 ${hIdx + 1} 行持仓代码`}
                              placeholder="股票代码 如 600519.SH"
                              value={h.symbol}
                              onChange={(v) =>
                                updateDraft(acc, (prev) => ({
                                  ...prev,
                                  holdings: prev.holdings.map((hr, hi) => (hi === hIdx ? { ...hr, symbol: v } : hr)),
                                }))
                              }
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
                        {strayRows.length > 0 && (
                          <span className="b10-hint warn">
                            <span className="mono">{strayRows.join("、")}</span> 不在策略代码中，划拨后策略不会交易。
                          </span>
                        )}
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
                          {bringIn.length > 0 && (
                            <Button
                              size="sm"
                              title={bringIn.map(describeRow).join("\n")}
                              onClick={() =>
                                updateDraft(acc, (prev) => ({ ...prev, holdings: [...prev.holdings, ...bringIn] }))
                              }
                            >
                              一键带入策略标的
                              {bringIn.length === 1 ? `：${describeRow(bringIn[0]!)}` : `（${bringIn.length} 个）`}
                            </Button>
                          )}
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
                                  <li key={w}>{precheckWarningLabel(w, pc)}</li>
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
          <section className="b10-section">
            <h4 className="b10-section-title">运行方式</h4>
            <div className="b10-grid-2">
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
                <select value={runMode} onChange={(e) => handleRunModeChange(e.target.value)} disabled={kind === "unmanaged_sdk"}>
                  {STRATEGY_MODE_OPTIONS.map((opt) => (
                    <option key={opt.value} value={opt.value}>
                      {opt.label}
                    </option>
                  ))}
                </select>
                <span className={modeOption?.warn ? "b10-hint warn" : "b10-hint"}>{modeOption?.hint ?? ""}</span>
              </label>
            </div>
            <div className="b10-check-row">
              <label className="b10-check">
                <input type="checkbox" checked={canTrade}
                  disabled={mode === "create" && isStrategyHosted && runMode === "paper"}
                  onChange={(e) => setCanTrade(e.target.checked)} />
                <span>允许下单交易</span>
              </label>
              {mode === "create" && (
                <label className="b10-check">
                  <input type="checkbox" checked={publishNow} onChange={(e) => setPublishNow(e.target.checked)} />
                  <span>创建并立即发布</span>
                </label>
              )}
            </div>
            {liveMissing.length > 0 && (
              <div className="banner banner-warn">实盘还需要：{liveMissing.join("、")}。</div>
            )}
            {unsharedAccounts.map((acc) => (
              <div key={acc} className="banner banner-danger" role="alert">
                <div>
                  账户 <span className="mono">{acc}</span>{" "}
                  尚未启用共享分账，实盘策略无法在该账户启动。只运行一个策略也需要启用，之后为策略划拨资金或持仓即可。
                </div>
                <div className="b10-actions">
                  <Button size="sm" onClick={() => setAllocDialog({ acc, kind: "enable" })}>
                    启用共享分账...
                  </Button>
                  <span className="b10-hint">也可以在「共享账户分账」页面操作</span>
                </div>
              </div>
            ))}
          </section>
          <details
            className="b10-section"
            open={advancedOpen}
            onToggle={(e) => setAdvancedOpen(e.currentTarget.open)}
          >
            <summary className="b10-section-title">
              高级设置{" "}
              <span className="muted">
                断线撤单：{cod ? "开" : "关"} · 接管确认：{takeover ? "开" : "关"} · 停止时：
                {stopOrdersOption?.label ?? stopOrders} · 启动时：{onStartOrdersOption?.label ?? onStartOrders}
              </span>
            </summary>
            {advancedError && (
              <div className="banner banner-danger" data-invalid>
                {advancedError.msg}
              </div>
            )}
            <div className="b10-check-row">
              <label className="b10-check">
                <input type="checkbox" checked={cod} onChange={(e) => setCod(e.target.checked)} />
                <span>断线自动撤单</span>
              </label>
              <label className="b10-check">
                <input type="checkbox" checked={takeover} onChange={(e) => setTakeover(e.target.checked)} />
                <span>启动前需接管确认</span>
              </label>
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
                {/* 不设 min/max：折叠时浏览器无法提示原生校验错误，点击保存会没有反应 */}
                <input
                  type="number"
                  value={discGraceMs}
                  onChange={(e) => {
                    setDiscGraceMs(e.target.value);
                    setAdvancedError(null);
                  }}
                />
                {graceError && <span className="b10-hint warn">{graceError}</span>}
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
                <select value={onStartOrders} onChange={(e) => {
                  setOnStartOrders(e.target.value);
                  setAdvancedError(null);
                }}>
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
          </details>
          <details className="b10-section">
            <summary className="b10-section-title">操作人与备注</summary>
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
          </details>
          {mode === "edit" && existing && (
            <ConfirmImpact sid={existing.sid} impact={impact} value={confirmSid} onChange={setConfirmSid} />
          )}
          <div className="b10-dialog-foot">
            {error && (
              <div className="banner banner-danger" role="alert">
                {error}
              </div>
            )}
            <div className="modal-foot">
              <span className="b10-grow muted">{summary}</span>
              <Button onClick={onClose} disabled={submitting}>取消</Button>
              <Button
                type="submit"
                variant="primary"
                disabled={
                  submitting ||
                  (mode === "create" &&
                    (!sid.trim() || hasFailedPrecheck || (isStrategyHosted && !hasSchema && !manualJson)))
                }
              >
                {submitting ? "校验并保存..." : mode === "create" ? "创建策略" : "保存草稿版本"}
              </Button>
            </div>
          </div>
      </form>
    </Modal>
    {/* 放在表单之外：两个弹窗各有自己的表单 */}
    {allocDialog !== null && (
      <AllocActionDialog
        accountId={allocDialog.acc}
        kind={allocDialog.kind}
        alloc={allocByAcc[allocDialog.acc] ?? null}
        onClose={() => setAllocDialog(null)}
        onDone={() => void reloadAlloc(allocDialog.acc)}
      />
    )}
    </>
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
  // 服务端要求确认的回滚；没有影响的回滚不需要确认
  const [pending, setPending] = useState<{ rev: number; impact: ConfigConfirmRequired } | null>(null);
  const [confirmSid, setConfirmSid] = useState("");

  async function handleRollback(fromRev: number): Promise<void> {
    setBusyRev(fromRev);
    setError(null);
    try {
      await strategiesApi.rollback(data.sid, {
        from_rev: fromRev,
        expected_config_rev: data.current_rev,
        confirm_sid: pending?.rev === fromRev ? confirmSid.trim() || null : null,
        request_id: newRequestId("strat-rb"),
        actor: "web:operator",
        note: `rollback to rev ${fromRev}`,
      });
      toast(`已基于 rev ${fromRev} 创建新版本 rev ${data.current_rev + 1}`, "ok");
      onDone();
      onClose();
    } catch (err) {
      const impact = confirmRequiredFrom(err);
      if (impact) {
        if (pending?.rev !== fromRev) setConfirmSid("");
        setPending({ rev: fromRev, impact });
      } else {
        setPending(null);
        setError(formatStrategyError(err));
      }
    } finally {
      setBusyRev(null);
    }
  }

  return (
    <Modal
      title={`配置历史与差异 · ${data.sid}`}
      ariaLabel={`配置历史与差异 · ${data.sid}`}
      size="xl"
      busy={busyRev !== null}
      onClose={onClose}
    >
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
                {r.rev !== data.current_rev && pending?.rev !== r.rev && (
                  <Button size="sm" disabled={busyRev !== null} onClick={() => void handleRollback(r.rev)}>
                    {busyRev === r.rev ? "回滚中..." : `回滚到此版本(新建 rev ${data.current_rev + 1})`}
                  </Button>
                )}
              </div>
              {pending?.rev === r.rev && (
                <div className="b10-section">
                  <ConfirmImpact sid={data.sid} impact={pending.impact} value={confirmSid} onChange={setConfirmSid} />
                  <div className="b10-actions">
                    <Button
                      size="sm"
                      variant="danger"
                      disabled={busyRev !== null || confirmSid.trim() !== data.sid}
                      onClick={() => void handleRollback(r.rev)}
                    >
                      确认回滚到 rev {r.rev}
                    </Button>
                    <Button size="sm" disabled={busyRev !== null} onClick={() => setPending(null)}>
                      取消
                    </Button>
                  </div>
                </div>
              )}
              {Object.keys(r.diff).length > 0 && <pre className="b10-diff mono">{JSON.stringify(r.diff, null, 2)}</pre>}
            </div>
          ))}
      </div>
    </Modal>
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
    <Modal
      title={`限额与自动恢复 · ${detail.sid}`}
      ariaLabel={`限额与自动恢复 · ${detail.sid}`}
      size="md"
      busy={submitting}
      onClose={onClose}
    >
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
    </Modal>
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
    <Modal
      title={`修改策略显示名称 · ${strategy.sid}`}
      ariaLabel={`修改策略显示名称 · ${strategy.sid}`}
      size="md"
      busy={submitting}
      onClose={onClose}
    >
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
    </Modal>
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

  const showingSecret = Boolean(result && !result.already_issued && result.secret);

  return (
    <Modal
      title={`外部策略口令签发 · ${sid}`}
      ariaLabel={`外部策略口令签发 · ${sid}`}
      size="md"
      busy={submitting}
      dismissible={!showingSecret}
      onClose={onClose}
    >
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
                <Button onClick={onClose} disabled={submitting}>取消</Button>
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
    </Modal>
  );
}
