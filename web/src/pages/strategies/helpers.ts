/* 策略控制页纯函数辅助：状态徽标、待重启判定、CAS 409 格式化、SSE 日志事件归约、Schema 默认值。 */

import { ApiHttpError } from "../../api/client";
import type {
  ConfigConfirmRequired,
  ExitBlockerView,
  ExitPositionView,
  LastRunItemView,
  LogItemView,
  ParamsFieldSchema,
  ParamsSchemaObject,
  PreflightIssueView,
  RunnerDisabledReason,
  StrategiesListResp,
  StrategyEntriesResp,
  StrategyEntrySchema,
  StrategySummaryView,
} from "../../api/strategies";
import { fmtE4Exact, fmtInt } from "../../lib/format";
import type { TagTone } from "../../ui/Tag";

import { checkSymbol, MAX_SYMBOL_LIST } from "./symbolInput";

export interface StrategyRowStatus {
  label: string;
  tone: TagTone;
  /** 状态下方的补充说明：进程号、连接情况或停止原因 */
  detail: string | null;
  /** 进程正在运行，整行突出显示 */
  running: boolean;
}

const EXIT_REASON_TEXT: Readonly<Record<string, string>> = {
  exited_clean: "策略自行退出",
  crash_loop: "短时间内多次崩溃，已停止自动重启",
  config_timeout: "启动超时",
  gateway_stopping: "随网关停止",
  no_local_northbound: "网关没有本机接入端口",
  job_assign_failed: "进程保护设置失败",
};

function exitDetail(s: StrategySummaryView): string | null {
  // crash_rc_1、exit_3 只是重复退出码；冒号后是策略进程写下的具体原因
  const [, kind, cause] = /^(crash_loop|(?:crash_rc|exit)_-?\d+)(?::(.*))?$/.exec(s.last_reason ?? "") ?? [];
  const reason = kind
    ? [EXIT_REASON_TEXT[kind], cause].filter(Boolean).join("：")
    : s.last_reason && (EXIT_REASON_TEXT[s.last_reason] ?? s.last_reason);
  return [reason, s.last_exit_code !== null ? `退出码 ${s.last_exit_code}` : null].filter(Boolean).join(" · ") || null;
}

export function strategyRowStatus(s: StrategySummaryView): StrategyRowStatus {
  const idle = { detail: null, running: false };
  if (s.state === "ARCHIVED") return { ...idle, label: "已归档", tone: "unknown" };
  if (s.state === "INVALID") return { ...idle, label: "配置无效", tone: "danger" };
  const pid = s.pid !== null ? `PID ${s.pid}` : null;
  switch (procState(s)) {
    case "RUNNING":
      return {
        label: "运行中 (RUNNING)",
        tone: "ok",
        // 进程已启动不代表策略已就绪
        detail: [pid, s.connected ? null : "尚未连接网关"].filter(Boolean).join(" · ") || null,
        running: true,
      };
    case "STARTING":
      return { label: "启动中 (STARTING)", tone: "accent", detail: pid, running: false };
    case "STOPPING":
      return { label: "停止中 (STOPPING)", tone: "warn", detail: pid, running: false };
    case "RESTART_WAIT":
      return { label: "等待重启 (RESTART_WAIT)", tone: "warn", detail: "等待旧进程退出和撤单完成", running: false };
    case "BACKOFF":
      return {
        label: "异常退出，等待自动重启 (BACKOFF)",
        tone: "warn",
        detail: [exitDetail(s), s.crash_count_5m > 0 ? `近 5 分钟崩溃 ${s.crash_count_5m} 次` : null]
          .filter(Boolean)
          .join(" · "),
        running: false,
      };
    case "FAILED":
      return { label: "失败 (FAILED)", tone: "danger", detail: exitDetail(s), running: false };
  }
  if (s.kind !== "managed") {
    // 网关只知道外部策略是否连接，不知道其进程状态
    return s.connected
      ? { label: "运行中（外部进程已连接）", tone: "ok", detail: null, running: true }
      : { label: "未连接（外部进程）", tone: "default", detail: null, running: false };
  }
  // 手动停止等原因不必说明，只解释非人为的停止
  const unattended = s.last_reason === "exited_clean" || s.last_reason === "gateway_stopping";
  return { label: "已停止 (STOPPED)", tone: "default", detail: unattended ? exitDetail(s) : null, running: false };
}

export function procState(s: StrategySummaryView): string {
  return (s.proc_state || "STOPPED").toUpperCase();
}

export type ControlState = "enabled" | "disabled" | "hidden";

/** 托管策略当前可用的启停操作；不含安全模式、托管不可用等全局限制。 */
export function strategyControls(s: StrategySummaryView): Record<"start" | "stop" | "restart", ControlState> {
  // 切换配置期间网关拒绝启动和重启，须先完成或取消切换
  const unlessSwitching: ControlState = s.action === "switch_wait" ? "disabled" : "enabled";
  switch (procState(s)) {
    case "RUNNING":
    case "BACKOFF":
      return { start: "hidden", stop: "enabled", restart: unlessSwitching };
    case "STARTING":
    case "RESTART_WAIT":
      return { start: "hidden", stop: "enabled", restart: "hidden" };
    case "STOPPING":
      // 重复停止会重新计算强制结束的期限，反而拖慢停止
      return { start: "hidden", stop: "disabled", restart: "hidden" };
    default: {
      const restartPending = s.action === "restart" || s.action === "restart_wait";
      return {
        start: restartPending ? "hidden" : unlessSwitching,
        stop: restartPending ? "enabled" : "hidden",
        restart: "hidden",
      };
    }
  }
}

const RUNNER_DISABLED_TEXT: Readonly<Record<RunnerDisabledReason, string>> = {
  disabled_by_config:
    "配置中已关闭策略托管（strategy_runner.enabled: false）。如需启用，请删除该项或改为 auto，然后重启网关。",
  no_local_northbound:
    "网关没有本机策略接入端口，托管策略无法连接。请在配置的 northbound.listeners 中添加 tcp://127.0.0.1:7201，然后重启网关。",
  memory_db: "网关正在使用内存数据库，无法运行托管策略。请将 database.path 设为文件路径，然后重启网关。",
};

/** 托管策略不可启动时的原因与处理方法；可以启动时返回 null。 */
export function runnerDisabledText(data: StrategiesListResp | null): string | null {
  if (!data || data.runner_enabled) return null;
  return (data.runner_disabled_reason && RUNNER_DISABLED_TEXT[data.runner_disabled_reason]) || "网关当前无法启动托管策略。";
}

export function isPendingRestart(s: StrategySummaryView): boolean {
  return s.effective_rev !== null && s.current_rev !== s.effective_rev;
}

export function preflightIssueText(issue: PreflightIssueView): string {
  const acc = issue.account_id ?? "";
  switch (issue.code) {
    case "alloc_not_enabled":
      return `账户 ${acc} 未启用共享分账，请先在分账页启用`;
    case "alloc_enable_pending":
      return `账户 ${acc} 的共享分账正在启用，请等待启用完成`;
    case "alloc_disable_pending":
      return `账户 ${acc} 的共享分账正在停用`;
    case "not_active_owner":
      return `策略不是账户 ${acc} 的有效分账成员，请先在分账页添加`;
    case "daily_actions_unlimited":
      return `账户 ${acc} 的单日报撤上限被设为不限，请修改网关配置 risk.accounts.${acc}.max_daily_actions`;
    case "env_missing":
      return `网关进程缺少环境变量 ${issue.name ?? ""}`;
    case "no_quote_source":
      return "网关没有配置行情源，请设置 quotes.source_agents";
    case "no_cash":
      return `策略在账户 ${acc} 没有可用资金份额，买单会被拒绝`;
    case "agent_offline":
      return `账户 ${acc} 的交易端 ${issue.name ?? ""} 离线`;
    case "quote_source_offline":
      return "行情源交易端均不在线";
    case "calendar_unknown":
      return "暂时无法确认今天是否为交易日";
    default:
      return issue.message;
  }
}

/** 归档或退役被阻塞的原因与处理方法。 */
export function exitBlockerText(b: ExitBlockerView): string {
  const acc = b.account_id ?? "";
  const n = b.count ?? 0;
  switch (b.code) {
    case "strategy_running":
      return "策略正在运行、停止中或等待自动重启，请先停止并等待完全退出";
    case "start_pending":
      return "策略正在排队自动启动，请等待启动后再停止";
    case "active_session":
      return "策略程序仍连接着网关，请先断开";
    case "action_pending":
      return "策略有操作尚未完成，请等待完成或取消后重试";
    case "open_orders":
      return `账户 ${acc} 有 ${n} 笔未完成委托，请先撤单并等待结果`;
    case "unproven_orders":
      return b.can_settle
        ? `账户 ${acc} 有 ${n} 笔委托的成交结果未确认，请先对账；仍未确认时可在分账页「未决核销」`
        : `账户 ${acc} 有 ${n} 笔今日委托的成交结果未确认，请先对账；下一交易日起不再影响归档`;
    case "negative_cash": {
      const owed = fmtE4Exact(Math.abs(b.cash_e4 ?? 0));
      return `账户 ${acc} 的策略资金为 −${owed} 元，请先从未归属余量划入至少 ${owed} 元`;
    }
    case "fin_debt":
      return `账户 ${acc} 还有 ${fmtE4Exact(b.fin_debt_e4)} 元融资负债，请先还款；如已还清，请对账后在分账页调整负债`;
    case "invalid_position":
      return `账户 ${acc} 的 ${b.symbol ?? ""} 持仓账目异常（总数 ${fmtInt(b.total_qty)}，可卖 ${fmtInt(b.sellable_qty)}），请先对账并调整`;
    case "account_not_active":
      return `账户 ${acc} 正在启用或停用共享分账，请等待完成或取消`;
    case "not_active_owner":
      return `该策略已不是账户 ${acc} 的有效成员，请刷新页面`;
    case "archived":
      return "策略已归档，请刷新页面";
    default:
      return `存在未处理的限制（${b.code}）`;
  }
}

const EXIT_REASONS: ReadonlySet<string> = new Set(["strategy_running", "start_pending", "active_session", "archived"]);

/** 归档、退役及其恢复重做的 409；不属于这些情况时返回 null。 */
function exitConflictText(reason: string | null, d: Record<string, unknown>): string | null {
  if (reason === null) return null;
  if (reason === "exit_blocked" && Array.isArray(d.blockers)) {
    return `暂时不能执行：${(d.blockers as ExitBlockerView[]).map(exitBlockerText).join("；")}`;
  }
  if (EXIT_REASONS.has(reason) || (reason === "not_active_owner" && typeof d.account_id === "string")) {
    return exitBlockerText({ ...d, code: reason });
  }
  if (reason === "active_shared_owner" && Array.isArray(d.accounts)) {
    return `策略仍是共享账户 ${d.accounts.join("、")} 的成员，请刷新页面后重新归档`;
  }
  if (reason === "owner_not_empty") {
    const cash = Number(d.cash_e4 ?? 0);
    const debt = Number(d.fin_debt_e4 ?? 0);
    const positions = Array.isArray(d.positions) ? (d.positions as ExitPositionView[]) : [];
    const left = [
      cash !== 0 ? `资金 ${fmtE4Exact(cash)} 元` : "",
      debt !== 0 ? `融资负债 ${fmtE4Exact(debt)} 元` : "",
      ...positions.map((p) =>
        p.total_qty !== 0
          ? `持仓 ${p.symbol} ${fmtInt(p.total_qty)} 股`
          : `${p.symbol} 残余成本 ${fmtE4Exact(p.cost_e4)} 元`,
      ),
    ].filter(Boolean);
    return `账户 ${String(d.account_id ?? "")} 仍有${left.join("、")}，请刷新页面后重新退役`;
  }
  if (reason === "reclaim_accounts_mismatch" && Array.isArray(d.actual) && Array.isArray(d.expected)) {
    return `当前共享账户（${d.actual.join("、")}）超出原操作授权的范围（${d.expected.join("、") || "无"}），不能自动重做。请跳过此项，解锁后手工归档`;
  }
  return null;
}

export function formatStrategyError(err: unknown): string {
  if (err instanceof ApiHttpError) {
    const d = (err.data && typeof err.data === "object" ? err.data : null) as Record<string, unknown> | null;
    const reason = typeof d?.reason === "string" ? d.reason : null;
    if (err.status === 409) {
      if (reason === "stale_rev" || reason === "stale_gen") {
        const res = typeof d?.resource === "string" ? ` (${d.resource})` : "";
        return `版本冲突 (409 ${reason}${res})：配置或状态已被其他操作更新，请刷新后重试。`;
      }
      if (reason === "preflight_blocked" && Array.isArray(d?.blockers)) {
        return `无法启动，请先处理：${(d.blockers as PreflightIssueView[]).map(preflightIssueText).join("；")}。`;
      }
      if (reason === "action_in_progress") return "操作冲突 (409 action_in_progress)：该策略已有动作执行中。";
      if (reason === "not_managed") return "操作拒绝 (409 not_managed)：仅托管策略支持此动作。";
      if (reason === "credit_capacity_unknown") return "两融账户的可分配容量未知，暂不能增加份额。请执行全量对账后重试。";
      if (reason === "shutting_down") return "操作拒绝 (409 shutting_down)：网关正在停机。";
      if (reason === "request_id_reused") return "幂等冲突 (409 request_id_reused)：相同 request_id 参数不一致。";
      const exitText = exitConflictText(reason, d ?? {});
      if (exitText !== null) return exitText;
      return `冲突 (${err.code}${reason ? `/${reason}` : ""}): ${err.message}`;
    }
    if (err.status === 429) {
      const retry = typeof d?.retry_after_s === "number" ? `，请 ${d.retry_after_s}s 后重试` : "";
      return `请求限流 (429 ${err.code})${retry}：${err.message}`;
    }
    if (reason === "pnl_initializing") return "网关正在加载收益账本，请稍候。";
    if (d?.field === "disconnect_grace_ms") {
      // 也会在启动时出现：旧版本可能保存了超出实盘上限的值
      return `断线宽限超出允许范围，请在「配置 → 高级设置」中修改后重新保存。（${err.message}）`;
    }
    return `${err.code} (${err.status}): ${err.message}`;
  }
  return err instanceof Error ? err.message : String(err);
}

function errorData(err: unknown): Record<string, unknown> | null {
  return err instanceof ApiHttpError && err.data && typeof err.data === "object"
    ? (err.data as Record<string, unknown>)
    : null;
}

/** 422 中的 `data.field`，如 `params.symbols[1]`、`on_start_orders`。 */
export function serverErrorField(err: unknown): string | null {
  const field = errorData(err)?.field;
  return typeof field === "string" ? field : null;
}

/** 保存或回滚被要求确认时，返回将移除的代码与遗留的持仓、委托。 */
export function confirmRequiredFrom(err: unknown): ConfigConfirmRequired | null {
  const d = errorData(err);
  if (d?.field !== "confirm_sid" || !Array.isArray(d.removed)) return null;
  return d as unknown as ConfigConfirmRequired;
}

export interface LogViewerState {
  lines: LogItemView[];
  cursor: string | null;
  gaps: string[];
  segments: number[];
  truncated: boolean;
  endedReason: string | null;
}

export const EMPTY_LOG_STATE: LogViewerState = {
  lines: [],
  cursor: null,
  gaps: [],
  segments: [],
  truncated: false,
  endedReason: null,
};

const MAX_RENDERED_LINES = 1000;

/** 纯函数归约一条 SSE 日志事件（`log` / `gap` / `seg` / `end`），保留纯文本不做 HTML 解析。 */
export function reduceSseLogEvent(state: LogViewerState, name: string, payload: unknown): LogViewerState {
  const obj = payload && typeof payload === "object" ? (payload as Record<string, unknown>) : null;
  if (name === "log") {
    const item: LogItemView = obj ? (obj as LogItemView) : { msg: String(payload ?? "") };
    const nextCursor = typeof item.cursor === "string" ? item.cursor : state.cursor;
    const nextLines = [...state.lines, item];
    const capped = nextLines.length > MAX_RENDERED_LINES ? nextLines.slice(-MAX_RENDERED_LINES) : nextLines;
    return { ...state, lines: capped, cursor: nextCursor };
  }
  if (name === "gap") {
    const reason = typeof obj?.reason === "string" ? obj.reason : "gap";
    const cur = typeof obj?.cursor === "string" ? obj.cursor : state.cursor;
    return { ...state, cursor: cur, gaps: [...state.gaps, reason] };
  }
  if (name === "seg") {
    const seg = typeof obj?.seg === "number" ? obj.seg : null;
    return seg === null ? state : { ...state, segments: [...state.segments, seg] };
  }
  if (name === "end") {
    const reason = typeof obj?.reason === "string" ? obj.reason : "ended";
    return { ...state, endedReason: reason };
  }
  return state;
}

/** 配置值的只读显示。 */
export function configValueText(v: unknown): string {
  if (v === null || v === undefined || v === "") return "-";
  if (typeof v === "boolean") return v ? "是" : "否";
  if (Array.isArray(v) && v.every((x) => typeof x !== "object" || x === null)) return v.join("、") || "-";
  return typeof v === "object" ? JSON.stringify(v) : String(v);
}

/** B10-03: 消费真实后端 describe 响应 `{"strategies": {<entry>: {...}}}`（兼容旧数组格式）。 */
export function normalizeDescribeEntries(resp: StrategyEntriesResp | null | undefined): StrategyEntrySchema[] {
  if (!resp || typeof resp !== "object") return [];
  if (resp.strategies && typeof resp.strategies === "object" && !Array.isArray(resp.strategies)) {
    return Object.entries(resp.strategies).map(([key, val]) => ({
      ...val,
      entry: val.entry || key,
    }));
  }
  if (Array.isArray(resp.entries)) {
    return resp.entries;
  }
  return [];
}

export interface ResolvedParamsSchema {
  properties: Record<string, ParamsFieldSchema>;
  required: Set<string>;
  additionalProperties: boolean | ParamsFieldSchema;
  defs: Record<string, ParamsFieldSchema>;
}

export type ParamGroup = "primary" | "params" | "advanced";

/** 按 `x-qgw-group` 分区；未声明时代码字段归入 primary，其余归入 params。primary 内代码字段在前。 */
export function partitionParamsByGroup(schema: ResolvedParamsSchema): Record<ParamGroup, string[]> {
  const out: Record<ParamGroup, string[]> = { primary: [], params: [], advanced: [] };
  const symbolKeys = new Set<string>();
  for (const [key, spec] of Object.entries(schema.properties)) {
    const { base } = unwrapFieldSchema(spec, schema.defs);
    const isSymbol = base["x-qgw-widget"] === "symbol" || base["x-qgw-widget"] === "symbol-list";
    if (isSymbol) symbolKeys.add(key);
    const group = base["x-qgw-group"];
    if (group === "primary" || group === "params" || group === "advanced") out[group].push(key);
    else out[isSymbol ? "primary" : "params"].push(key);
  }
  out.primary.sort((a, b) => Number(symbolKeys.has(b)) - Number(symbolKeys.has(a)));
  return out;
}

/** 顶层代码字段中已填写的代码，用于摘要显示。 */
export function topLevelSymbols(schema: ResolvedParamsSchema, params: Record<string, unknown>): string[] {
  const out = new Set<string>();
  for (const [key, spec] of Object.entries(schema.properties)) {
    const widget = unwrapFieldSchema(spec, schema.defs).base["x-qgw-widget"];
    if (widget !== "symbol" && widget !== "symbol-list") continue;
    const val = params[key];
    for (const s of Array.isArray(val) ? val : [val]) {
      if (typeof s === "string" && s) out.add(s);
    }
  }
  return [...out];
}

export function isAccountField(key: string, base: ParamsFieldSchema): boolean {
  return base["x-qgw-widget"] === "account" || (key === "account" && base["x-qgw-widget"] === undefined);
}

/** 策略唯一的账户字段；没有、有多个（含嵌套对象和数组内的），或它不是普通顶层文本字段时返回 null。 */
export function linkedAccountKey(schema: ResolvedParamsSchema): string | null {
  let count = 0;
  let topLevel: string | null = null;
  const visit = (key: string, spec: ParamsFieldSchema, depth: number): void => {
    if (depth > 6) return;
    const { base } = unwrapFieldSchema(spec, schema.defs);
    if (isAccountField(key, base)) {
      count += 1;
      if (depth === 0 && base.type === "string" && !base.enum) topLevel = key;
    }
    for (const [k, child] of Object.entries(base.properties ?? {})) visit(k, child, depth + 1);
    if (base.items) visit("", base.items, depth + 1);
  };
  for (const [key, spec] of Object.entries(schema.properties)) visit(key, spec, 0);
  return count === 1 ? topLevel : null;
}

/**
 * 策略只有一个账户字段且只授权了一个账户时，让该字段等于授权账户；没有变化时返回原对象。
 * 可选字段的“不设置”是有效取值，仅在 `fillUnset`（新建策略）时填入。
 */
export function syncLinkedAccount(
  params: Record<string, unknown>,
  schema: ResolvedParamsSchema,
  accounts: readonly string[],
  fillUnset = false,
): Record<string, unknown> {
  const key = accounts.length === 1 ? linkedAccountKey(schema) : null;
  if (key === null || params[key] === accounts[0]) return params;
  const val = params[key];
  const isUnset = val === null || (val === undefined && !schema.required.has(key));
  if (isUnset && !fillUnset) return params;
  return { ...params, [key]: accounts[0] };
}

export interface UnwrappedFieldSchema {
  base: ParamsFieldSchema;
  nullable: boolean;
  isComplexUnion: boolean;
}

const ENV_REF_EXACT_RE = /^\$\{ENV:([A-Za-z_][A-Za-z0-9_]*)\}$/;
const ENV_VAR_NAME_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

function resolveSchemaRef(
  spec: ParamsFieldSchema | undefined,
  defs: Record<string, ParamsFieldSchema>,
  depth = 0,
): ParamsFieldSchema {
  if (!spec || typeof spec !== "object" || depth > 8) return {};
  if (typeof spec.$ref === "string") {
    const prefix = "#/$defs/";
    const defName = spec.$ref.startsWith(prefix) ? spec.$ref.slice(prefix.length) : spec.$ref;
    const target = defs[defName];
    if (target && typeof target === "object") {
      const resolvedTarget = resolveSchemaRef(target, defs, depth + 1);
      const { $ref: _ignored, ...outerMeta } = spec;
      return { ...resolvedTarget, ...outerMeta };
    }
  }
  return spec;
}

/** 解析 JSON Schema 顶层或 `$ref` -> `$defs[Name]` 的完整对象定义。 */
export function resolveParamsSchema(schema: ParamsSchemaObject | undefined): ResolvedParamsSchema {
  const empty: ResolvedParamsSchema = {
    properties: {},
    required: new Set<string>(),
    additionalProperties: true,
    defs: {},
  };
  if (!schema || typeof schema !== "object") return empty;
  const defs = schema.$defs && typeof schema.$defs === "object" ? schema.$defs : {};
  let target: ParamsFieldSchema | ParamsSchemaObject = schema;
  if (typeof schema.$ref === "string") {
    const prefix = "#/$defs/";
    const defName = schema.$ref.startsWith(prefix) ? schema.$ref.slice(prefix.length) : schema.$ref;
    if (defs[defName] && typeof defs[defName] === "object") {
      target = defs[defName]!;
    }
  }
  const properties =
    target.properties && typeof target.properties === "object" ? target.properties : {};
  const required = new Set<string>(Array.isArray(target.required) ? target.required : []);
  const additionalProperties =
    target.additionalProperties !== undefined ? target.additionalProperties : true;
  return { properties, required, additionalProperties, defs };
}

/** B10-03: 解析 JSON Schema 顶层 `properties` 或 `$ref` -> `$defs[Name].properties`。 */
export function resolveParamsProperties(
  schema: ParamsSchemaObject | undefined,
): Record<string, ParamsFieldSchema> {
  return resolveParamsSchema(schema).properties;
}

export function isNullableFieldSchema(spec: ParamsFieldSchema | undefined): boolean {
  if (!spec || typeof spec !== "object") return false;
  if (spec.type === "null") return true;
  if (Array.isArray(spec.type) && spec.type.includes("null")) return true;
  const branches = spec.anyOf ?? spec.oneOf;
  if (Array.isArray(branches) && branches.some((b) => b && b.type === "null")) {
    return true;
  }
  return false;
}

export function isSecretFieldSchema(
  fieldName: string,
  spec: ParamsFieldSchema | undefined,
  secretFields: ReadonlySet<string>,
): boolean {
  if (secretFields.has(fieldName)) return true;
  if (!spec || typeof spec !== "object") return false;
  return Boolean(spec["x-qgw-secret-ref"] || spec.secret_ref || spec.format === "env-ref");
}

/** 解包 `$ref` 与 `anyOf`/`oneOf` 可空联合，保留外层 title/description/default/x-qgw-* 元数据。 */
export function unwrapFieldSchema(
  rawSpec: ParamsFieldSchema | undefined,
  defs: Record<string, ParamsFieldSchema> = {},
): UnwrappedFieldSchema {
  const spec = resolveSchemaRef(rawSpec, defs);
  let nullable = false;
  const branches = spec.anyOf ?? spec.oneOf;
  if (Array.isArray(branches) && branches.length > 0) {
    const nonNull: ParamsFieldSchema[] = [];
    for (const b of branches) {
      if (b && b.type === "null") {
        nullable = true;
      } else if (b) {
        nonNull.push(resolveSchemaRef(b, defs));
      }
    }
    const { anyOf: _a, oneOf: _o, ...outerMeta } = spec;
    if (nonNull.length === 1) {
      return { base: { ...nonNull[0]!, ...outerMeta }, nullable, isComplexUnion: false };
    }
    return { base: { ...outerMeta, anyOf: nonNull }, nullable, isComplexUnion: true };
  }
  if (Array.isArray(spec.type)) {
    const nonNullTypes = spec.type.filter((t) => t !== "null");
    nullable = nonNullTypes.length < spec.type.length;
    if (nonNullTypes.length === 1) {
      return { base: { ...spec, type: nonNullTypes[0]! }, nullable, isComplexUnion: false };
    }
    return { base: spec, nullable, isComplexUnion: true };
  }
  return { base: spec, nullable: spec.type === "null", isComplexUnion: false };
}

export function extractEnvVarName(val: unknown): string {
  if (typeof val !== "string") return "";
  const m = ENV_REF_EXACT_RE.exec(val.trim());
  if (m) return m[1]!;
  if (val.trim() === "${ENV:}") return "";
  return val.trim();
}

export function formatEnvRef(varName: string): string {
  const clean = varName.trim();
  return clean ? `\${ENV:${clean}}` : "";
}

function defaultForFieldSchema(
  fieldName: string,
  rawSpec: ParamsFieldSchema,
  defs: Record<string, ParamsFieldSchema>,
  secretFields: ReadonlySet<string>,
  depth = 0,
): unknown {
  if (depth > 6) return null;
  const { base, nullable, isComplexUnion } = unwrapFieldSchema(rawSpec, defs);
  if (base.const !== undefined) {
    return base.const;
  }
  if (rawSpec.default !== undefined) {
    return rawSpec.default;
  }
  if (isSecretFieldSchema(fieldName, rawSpec, secretFields)) {
    return nullable ? null : "";
  }
  if (nullable) {
    return null;
  }
  if (isComplexUnion) {
    return null;
  }
  if (Array.isArray(base.enum) && base.enum.length > 0) {
    return base.enum[0];
  }
  if (base.type === "integer" || base.type === "number") {
    return 0;
  }
  if (base.type === "boolean") {
    return false;
  }
  if (base.type === "array") {
    return [];
  }
  if (base.type === "object") {
    if (base.properties && typeof base.properties === "object") {
      const nested: Record<string, unknown> = {};
      for (const [nk, nspec] of Object.entries(base.properties)) {
        nested[nk] = defaultForFieldSchema(nk, nspec, defs, secretFields, depth + 1);
      }
      return nested;
    }
    return {};
  }
  return "";
}

export function buildDefaultParamsFromSchema(entry: StrategyEntrySchema | undefined): Record<string, unknown> {
  const resolved = resolveParamsSchema(entry?.params_schema);
  const secretFields = new Set(entry?.secret_ref_fields ?? []);
  const out: Record<string, unknown> = {};
  for (const [k, spec] of Object.entries(resolved.properties)) {
    out[k] = defaultForFieldSchema(k, spec, resolved.defs, secretFields);
  }
  return out;
}

/** 把 Schema 以 `const` 固定的字段（含嵌套对象内的）改为固定值；`fillMissing` 为 false 时不补上缺少的字段。 */
export function pinConstFields(
  params: Record<string, unknown>,
  entry: StrategyEntrySchema | undefined,
  fillMissing = true,
): Record<string, unknown> {
  const resolved = resolveParamsSchema(entry?.params_schema);
  const pin = (obj: Record<string, unknown>, props: Record<string, ParamsFieldSchema>): Record<string, unknown> => {
    let out = obj;
    for (const [k, spec] of Object.entries(props)) {
      const { base } = unwrapFieldSchema(spec, resolved.defs);
      const cur = obj[k];
      let next = cur;
      if (base.const !== undefined) {
        if (cur !== undefined || fillMissing) next = base.const;
      } else if (base.properties && typeof cur === "object" && cur !== null && !Array.isArray(cur)) {
        next = pin(cur as Record<string, unknown>, base.properties);
      }
      if (next !== cur) out = { ...out, [k]: next };
    }
    return out;
  };
  return pin(params, resolved.properties);
}

export function isValueCompatibleWithField(
  val: unknown,
  rawSpec: ParamsFieldSchema,
  defs: Record<string, ParamsFieldSchema>,
): boolean {
  const { base, nullable, isComplexUnion } = unwrapFieldSchema(rawSpec, defs);
  if (val === null) return nullable;
  if (val === undefined) return false;
  if (isComplexUnion) return true;
  if (Array.isArray(base.enum) && base.enum.length > 0) {
    return base.enum.includes(val);
  }
  if (base.type === "string") return typeof val === "string";
  if (base.type === "integer") return typeof val === "number" && Number.isSafeInteger(val);
  if (base.type === "number") return typeof val === "number" && Number.isFinite(val);
  if (base.type === "boolean") return typeof val === "boolean";
  if (base.type === "array") return Array.isArray(val);
  if (base.type === "object") return typeof val === "object" && !Array.isArray(val);
  return true;
}

export function mergeParamsOnEntrySwitch(
  prevParams: Record<string, unknown>,
  nextEntry: StrategyEntrySchema | undefined,
): { merged: Record<string, unknown>; droppedKeys: string[]; addedKeys: string[] } {
  const nextDefaults = buildDefaultParamsFromSchema(nextEntry);
  const resolved = resolveParamsSchema(nextEntry?.params_schema);
  if (Object.keys(resolved.properties).length === 0) {
    return { merged: { ...prevParams }, droppedKeys: [], addedKeys: [] };
  }
  const merged: Record<string, unknown> = {};
  const addedKeys: string[] = [];
  for (const [k, spec] of Object.entries(resolved.properties)) {
    if (Object.prototype.hasOwnProperty.call(prevParams, k) && isValueCompatibleWithField(prevParams[k], spec, resolved.defs)) {
      merged[k] = prevParams[k];
    } else {
      merged[k] = nextDefaults[k];
      if (!Object.prototype.hasOwnProperty.call(prevParams, k)) {
        addedKeys.push(k);
      }
    }
  }
  const droppedKeys = Object.keys(prevParams).filter(
    (k) => !(k in resolved.properties) || !isValueCompatibleWithField(prevParams[k], resolved.properties[k]!, resolved.defs),
  );
  return { merged, droppedKeys, addedKeys };
}

/** 规则由策略代码（Python）给出；浏览器不支持其语法时交给服务端校验。 */
function matchesPattern(pattern: string, val: string): boolean {
  try {
    return new RegExp(pattern).test(val);
  } catch {
    return true;
  }
}

/** 错误路径与服务端 `field` 去掉 `params.` 后一致，如 `symbols[1]`、`legs[0].symbol`。 */
export function validateParamsAgainstSchema(
  params: Record<string, unknown>,
  entry: StrategyEntrySchema | undefined,
  envPassthrough: readonly string[] = [],
): { errors: Record<string, string>; envWarnings: Record<string, string> } {
  const errors: Record<string, string> = {};
  const envWarnings: Record<string, string> = {};
  const resolved = resolveParamsSchema(entry?.params_schema);
  if (Object.keys(resolved.properties).length === 0) {
    return { errors, envWarnings };
  }
  const secretFields = new Set(entry?.secret_ref_fields ?? []);
  const envSet = new Set(envPassthrough);

  function checkArray(val: unknown[], base: ParamsFieldSchema, path: string): void {
    const isSymbolList = base["x-qgw-widget"] === "symbol-list";
    const minItems = base.minItems ?? 0;
    const maxItems = isSymbolList ? Math.min(base.maxItems ?? MAX_SYMBOL_LIST, MAX_SYMBOL_LIST) : base.maxItems;
    if (val.length < minItems) {
      errors[path] = val.length === 0 ? "请至少添加 1 项" : `至少需要 ${minItems} 项`;
    } else if (maxItems !== undefined && val.length > maxItems) {
      errors[path] = `最多 ${maxItems} 项，请删减 ${val.length - maxItems} 项`;
    }
    const firstIndex = new Map<unknown, number>();
    val.forEach((item, idx) => {
      const itemPath = `${path}[${idx}]`;
      if (base.items) checkValue(item, "", base.items, itemPath, true);
      if ((base.uniqueItems || isSymbolList) && errors[itemPath] === undefined) {
        const first = firstIndex.get(item);
        if (first !== undefined) errors[itemPath] = `与第 ${first + 1} 项重复`;
        else firstIndex.set(item, idx);
      }
    });
  }

  function checkValue(
    val: unknown,
    key: string,
    rawSpec: ParamsFieldSchema,
    path: string,
    required: boolean,
  ): void {
    const { base, nullable, isComplexUnion } = unwrapFieldSchema(rawSpec, resolved.defs);
    const isReq = required && !nullable;

    if (val === undefined) {
      if (required) errors[path] = "该项为必填项，请填写有效值";
      return;
    }
    if (val === null) {
      if (!nullable) errors[path] = "该项不可为空，请填写有效值";
      return;
    }

    if (isSecretFieldSchema(key, rawSpec, secretFields)) {
      if (typeof val !== "string" || !ENV_REF_EXACT_RE.test(val)) {
        errors[path] = "请填写合法的环境变量名（仅允许字母、数字与下划线，严禁明文秘钥）";
      } else {
        const vn = extractEnvVarName(val);
        if (vn && !envSet.has(vn)) {
          envWarnings[path] = `环境变量 ${vn} 尚未加入「透传环境变量白名单」（高级设置），启动前请先加入白名单。`;
        }
      }
      return;
    }

    if (isComplexUnion) return;

    if (Array.isArray(base.enum) && base.enum.length > 0) {
      if (!base.enum.includes(val)) errors[path] = "当前值不在允许的枚举选项内";
      return;
    }

    if (base.type === "string") {
      if (typeof val !== "string") {
        errors[path] = "请输入文本字符串";
      } else if (isReq && val.trim() === "") {
        errors[path] = "该项为必填项，不能为空";
      } else if (base["x-qgw-widget"] === "symbol") {
        const c = checkSymbol(val);
        if (c.kind === "empty") errors[path] = "请输入证券代码";
        else if (c.kind !== "ok") errors[path] = c.message;
        else if (c.symbol !== val) errors[path] = `请改为规范格式 ${c.symbol}`;
        else if (base.pattern !== undefined && !matchesPattern(base.pattern, val)) errors[path] = "此策略不支持该代码";
      } else if (typeof base.minLength === "number" && val.length < base.minLength) {
        errors[path] = `长度不能少于 ${base.minLength} 个字符`;
      } else if (typeof base.maxLength === "number" && val.length > base.maxLength) {
        errors[path] = `长度不能超过 ${base.maxLength} 个字符`;
      } else if (base.pattern !== undefined && !matchesPattern(base.pattern, val)) {
        errors[path] = `格式不符合要求（规则：${base.pattern}）`;
      }
    } else if (base.type === "integer" || base.type === "number") {
      if (typeof val !== "number" || !Number.isFinite(val)) {
        errors[path] = base.type === "integer" ? "请输入有效整数" : "请输入有效数值";
      } else if (base.type === "integer" && !Number.isSafeInteger(val)) {
        errors[path] = "请输入有效整数（不支持小数）";
      } else if (typeof base.minimum === "number" && val < base.minimum) {
        errors[path] = `数值不能小于 ${base.minimum}`;
      } else if (typeof base.maximum === "number" && val > base.maximum) {
        errors[path] = `数值不能大于 ${base.maximum}`;
      } else if (typeof base.exclusiveMinimum === "number" && val <= base.exclusiveMinimum) {
        errors[path] = `数值必须大于 ${base.exclusiveMinimum}`;
      } else if (typeof base.exclusiveMaximum === "number" && val >= base.exclusiveMaximum) {
        errors[path] = `数值必须小于 ${base.exclusiveMaximum}`;
      } else if (typeof base.multipleOf === "number" && base.multipleOf > 0) {
        if (base.type === "integer" && Number.isInteger(base.multipleOf) && val % base.multipleOf !== 0) {
          errors[path] = `数值须为 ${base.multipleOf} 的整数倍`;
        }
      }
    } else if (base.type === "boolean") {
      if (typeof val !== "boolean") errors[path] = "请选择开或关";
    } else if (base.type === "array") {
      if (!Array.isArray(val)) errors[path] = "请输入列表数组";
      else checkArray(val, base, path);
    } else if (base.type === "object") {
      if (typeof val !== "object" || Array.isArray(val)) {
        errors[path] = "请输入合法对象";
      } else if (base.properties && typeof base.properties === "object") {
        checkObject(
          val as Record<string, unknown>,
          base.properties,
          new Set(Array.isArray(base.required) ? base.required : []),
          path,
        );
      }
    }
  }

  function checkObject(
    obj: Record<string, unknown>,
    props: Record<string, ParamsFieldSchema>,
    reqSet: ReadonlySet<string>,
    prefix: string,
  ): void {
    for (const [k, rawSpec] of Object.entries(props)) {
      checkValue(obj[k], k, rawSpec, prefix ? `${prefix}.${k}` : k, reqSet.has(k));
    }
  }

  checkObject(params, resolved.properties, resolved.required, "");
  return { errors, envWarnings };
}

export function isValidEnvVarName(varName: string): boolean {
  return ENV_VAR_NAME_RE.test(varName.trim());
}

/** B10-02: 在 `{ ...existingConfig }` 基础上仅覆写表单编辑的字段，绝不清空未展示的安全/访问/运行字段。 */
export function mergeEditedStrategyConfig(
  existingConfig: Record<string, unknown> | null,
  edited: {
    kind: string;
    mode: string | null;
    entry: string | null;
    allowed_accounts: string[];
    can_trade: boolean;
    cancel_on_disconnect: boolean;
    takeover_required: boolean;
    duplicate_session: string;
    stop_orders: string;
    on_start_orders: string;
    disconnect_grace_ms: number;
    env_passthrough: string[];
    params: Record<string, unknown>;
  },
): Record<string, unknown> {
  const base: Record<string, unknown> = existingConfig ? { ...existingConfig } : {};
  return {
    ...base,
    kind: edited.kind,
    mode: edited.kind === "unmanaged_sdk" ? null : edited.mode,
    entry: edited.kind === "unmanaged_sdk" ? null : edited.entry,
    allowed_accounts: edited.allowed_accounts,
    can_trade: edited.can_trade,
    cancel_on_disconnect: edited.cancel_on_disconnect,
    takeover_required: edited.takeover_required,
    duplicate_session: edited.duplicate_session,
    stop_orders: edited.stop_orders,
    on_start_orders: edited.on_start_orders,
    disconnect_grace_ms: edited.disconnect_grace_ms,
    env_passthrough: edited.env_passthrough,
    params: edited.params,
  };
}

/** B10-01 + B10 R2 N7: 保留操作员取消勾选状态，仅移除已消失 sid 并只对新出现的 sid 默认勾选！ */
export function reconcileRestoreSelection(
  prevSelected: ReadonlySet<string>,
  prevKnownSids: ReadonlySet<string> | null,
  restorable: readonly LastRunItemView[],
): { selected: Set<string>; knownSids: Set<string> } {
  const currentSids = new Set(restorable.map((r) => r.sid));
  if (prevKnownSids === null) {
    return { selected: new Set(currentSids), knownSids: currentSids };
  }
  const nextSelected = new Set<string>();
  for (const sid of currentSids) {
    if (prevSelected.has(sid) || !prevKnownSids.has(sid)) {
      nextSelected.add(sid);
    }
  }
  return { selected: nextSelected, knownSids: currentSids };
}

/** N5: 启动时允许选择的合法版本候选（去重保留 current / effective / restorable）。 */
export function launchRevisionOptions(s: StrategySummaryView): Array<{ rev: number; label: string }> {
  const tags = new Map<number, string[]>();
  const add = (rev: number | null, tag: string): void => {
    if (rev === null) return;
    const arr = tags.get(rev) ?? [];
    arr.push(tag);
    tags.set(rev, arr);
  };
  add(s.current_rev, "current");
  add(s.effective_rev, "effective");
  add(s.restorable_rev, "restorable");
  return Array.from(tags.entries()).map(([rev, ts]) => ({
    rev,
    label: `rev ${rev} (${ts.join(" / ")})`,
  }));
}

export function formatLogLineText(item: LogItemView): string {
  const parts: string[] = [];
  if (item.level) parts.push(`[${String(item.level)}]`);
  if (item.ev) parts.push(`(${String(item.ev)})`);
  if (item.msg !== undefined) parts.push(String(item.msg));
  else parts.push(JSON.stringify(item));
  return parts.join(" ");
}

export interface StrategySelectOption {
  value: string;
  label: string;
  hint: string;
  warn?: boolean;
}

export const STRATEGY_KIND_OPTIONS: readonly StrategySelectOption[] = [
  { value: "managed", label: "由网关托管运行", hint: "网关负责自动拉起、监控和重启这个策略进程。" },
  { value: "external_host", label: "外部进程运行", hint: "策略进程在外部自行启动，通过北向接口接入网关。" },
  { value: "unmanaged_sdk", label: "独立 SDK 接入", hint: "任意使用北向 SDK 的程序自行连接网关，不受托管限制。" },
];

/** 列表与筛选用的短名称 */
export const STRATEGY_KIND_SHORT: Readonly<Record<string, string>> = {
  managed: "网关托管",
  external_host: "外部进程",
  unmanaged_sdk: "独立 SDK",
};

export const STRATEGY_MODE_OPTIONS: readonly StrategySelectOption[] = [
  { value: "live", label: "实盘", hint: "真实下单到券商；启动前会强制校验接管确认和断线撤单保护。", warn: true },
  { value: "paper", label: "模拟盘", hint: "用真实行情在本地模拟成交，不会往券商发任何真实委托。" },
  { value: "observe", label: "只读观察", hint: "只收真实行情跑策略日志，不下单、也不接管已有挂单。" },
];

export const DUPLICATE_SESSION_OPTIONS: readonly StrategySelectOption[] = [
  { value: "reject", label: "拒绝新连接（防双开）", hint: "同一个策略如果已有在线连接，就拒绝新连入，避免误双开重复下单。" },
  { value: "replace", label: "新连接踢掉旧连接", hint: "直接踢掉旧连接改用新连接；实盘和共享账户下禁止使用。", warn: true },
];

export const STOP_ORDERS_OPTIONS: readonly StrategySelectOption[] = [
  { value: "cancel", label: "立即撤单", hint: "点停止/重启时先封禁新单，再由网关把在途挂单全部撤掉。" },
  { value: "leave", label: "暂留挂单", hint: "停机时不马上撤单；但如果超过断线宽限还没重连，网关仍会撤。", warn: true },
];

export const ON_START_ORDERS_OPTIONS: readonly StrategySelectOption[] = [
  { value: "cancel", label: "先全部撤掉", hint: "启动接管前先把这个策略之前留下的未成交挂单撤掉，更干净。" },
  { value: "adopt", label: "接管继续跟踪", hint: "保留之前的挂单并纳入本轮跟踪，不自动撤掉。" },
];

export const DISCONNECT_GRACE_HINT =
  "策略与网关断开（含心跳超时，默认 10 秒）后，再等此时长仍未重连才触发撤单。默认 3000 毫秒；实盘不能超过 10000 毫秒，否则策略拒绝启动。";

export const DEFAULT_DISCONNECT_GRACE_MS = 3000;
/** 与网关 constants.LIVE_MAX_DISCONNECT_GRACE_MS 一致 */
export const LIVE_MAX_DISCONNECT_GRACE_MS = 10_000;

/** 断线宽限的错误说明；留空使用默认值，合法时返回 null。 */
export function disconnectGraceError(text: string, isLive: boolean): string | null {
  const t = text.trim();
  if (!t) return null;
  const max = isLive ? LIVE_MAX_DISCONNECT_GRACE_MS : 600_000;
  const n = Number(t);
  if (Number.isInteger(n) && n >= 500 && n <= max) return null;
  return `${isLive ? "实盘策略的" : ""}断线宽限须为 500 到 ${max} 之间的整数毫秒`;
}

export function formatStrategyLabel(sid: string, displayName?: string | null): string {
  const trimmed = displayName?.trim();
  return trimmed ? `${trimmed}（${sid}）` : sid;
}

export function findSelectOption(
  options: readonly StrategySelectOption[],
  value: string,
): StrategySelectOption | undefined {
  return options.find((opt) => opt.value === value);
}
