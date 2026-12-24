/* 策略控制与配置管理弹窗集合：停机/重启/暂停确认、StopAll、新建/编辑草稿、历史回滚、限额与自动恢复、一次性口令。 */

import { useState, type FormEvent, type ReactNode } from "react";

import {
  newRequestId,
  strategiesApi,
  type IssueCredentialResp,
  type StrategyConfigDetailResp,
  type StrategyEntrySchema,
  type StrategyRevisionsResp,
  type StrategySummaryView,
} from "../../api/strategies";
import { Button } from "../../ui/Button";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import {
  buildDefaultParamsFromSchema,
  DISCONNECT_GRACE_HINT,
  DUPLICATE_SESSION_OPTIONS,
  findSelectOption,
  formatStrategyError,
  launchRevisionOptions,
  mergeEditedStrategyConfig,
  ON_START_ORDERS_OPTIONS,
  resolveParamsProperties,
  STOP_ORDERS_OPTIONS,
  STRATEGY_KIND_OPTIONS,
  STRATEGY_MODE_OPTIONS,
} from "./helpers";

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

export function StrategyConfigDialog({
  mode,
  existing,
  entries,
  availableAccounts,
  onClose,
  onDone,
}: {
  mode: "create" | "edit";
  existing: StrategyConfigDetailResp | null;
  entries: StrategyEntrySchema[];
  availableAccounts: string[];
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
  const [paramsJson, setParamsJson] = useState<string>(() =>
    JSON.stringify(
      cur.params ?? buildDefaultParamsFromSchema(entries.find((e) => e.entry === entry)),
      null,
      2,
    ),
  );
  const [confirmSid, setConfirmSid] = useState("");
  const [publishNow, setPublishNow] = useState(mode === "create");
  const [note, setNote] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const selectedSchema = entries.find((e) => e.entry === entry);
  const schemaProps = resolveParamsProperties(selectedSchema?.params_schema);
  const kindOption = findSelectOption(STRATEGY_KIND_OPTIONS, kind);
  const modeOption = kind === "unmanaged_sdk" ? undefined : findSelectOption(STRATEGY_MODE_OPTIONS, runMode);
  const dupOption = findSelectOption(DUPLICATE_SESSION_OPTIONS, dupSession);
  const stopOrdersOption = findSelectOption(STOP_ORDERS_OPTIONS, stopOrders);
  const onStartOrdersOption = findSelectOption(ON_START_ORDERS_OPTIONS, onStartOrders);

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    setError(null);
    let parsedParams: Record<string, unknown> = {};
    try {
      const raw = JSON.parse(paramsJson || "{}");
      if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
        throw new Error("params 必须是 JSON 对象");
      }
      parsedParams = raw as Record<string, unknown>;
    } catch (err) {
      setError(`Params JSON 格式错误: ${err instanceof Error ? err.message : String(err)}`);
      return;
    }

    const allowedAccounts = accountsText
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    const envPassthrough = envPass
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);

    // B10-02: merge onto {...existingConfig} so unedited fields (allowed_ips, tls_client_cert_sha256, etc.) stay verbatim!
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
                onChange={(e) => {
                  const next = e.target.value;
                  setEntry(next);
                  const sch = entries.find((x) => x.entry === next);
                  if (sch && mode === "create") {
                    setParamsJson(JSON.stringify(buildDefaultParamsFromSchema(sch), null, 2));
                  }
                }}
              />
              <datalist id="b10-strategy-entries">
                {entries.map((e) => (
                  <option key={e.entry} value={e.entry} />
                ))}
              </datalist>
            </label>
          </div>
          <label className="b10-field">
            <span>授权账户 (allowed_accounts，逗号分隔)</span>
            <input type="text" value={accountsText} onChange={(e) => setAccountsText(e.target.value)} />
          </label>
          <div className="b10-check-row">
            <label className="b10-check">
              <input type="checkbox" checked={canTrade} onChange={(e) => setCanTrade(e.target.checked)} />
              <span>can_trade</span>
            </label>
            <label className="b10-check">
              <input type="checkbox" checked={cod} onChange={(e) => setCod(e.target.checked)} />
              <span>cancel_on_disconnect</span>
            </label>
            <label className="b10-check">
              <input type="checkbox" checked={takeover} onChange={(e) => setTakeover(e.target.checked)} />
              <span>takeover_required</span>
            </label>
            <label className="b10-check">
              <input type="checkbox" checked={exclusive} onChange={(e) => setExclusive(e.target.checked)} />
              <span>exclusive_accounts</span>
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
            <span>透传环境变量名白名单 (env_passthrough，逗号分隔；仅限 YAML env_allowlist 允许项)</span>
            <input type="text" placeholder="TICKFLOW_TOKEN" value={envPass} onChange={(e) => setEnvPass(e.target.value)} />
          </label>
          <label className="b10-field">
            <span>
              策略参数 Params JSON（秘钥字段请仅填写引用 <code className="mono">{"${ENV:VAR_NAME}"}</code>，禁止填明文）
            </span>
            <textarea
              className="mono b10-textarea"
              rows={6}
              value={paramsJson}
              onChange={(e) => setParamsJson(e.target.value)}
            />
          </label>
          {Object.keys(schemaProps).length > 0 && (
            <div className="muted b10-schema-hint">
              Schema 字段：{Object.keys(schemaProps).join(", ")}
              {(selectedSchema?.secret_ref_fields?.length ?? 0) > 0 &&
                ` · 秘钥引用字段：${selectedSchema!.secret_ref_fields!.join(", ")}`}
            </div>
          )}
          <div className="b10-grid-2">
            <label className="b10-field">
              <span>操作人</span>
              <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} />
            </label>
            <label className="b10-field">
              <span>变更备注 (note)</span>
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
            <Button type="submit" variant="primary" disabled={submitting || (mode === "create" && !sid.trim())}>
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
