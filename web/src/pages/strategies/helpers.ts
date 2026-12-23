/* 策略控制页纯函数辅助：状态徽标、待重启判定、CAS 409 格式化、SSE 日志事件归约、Schema 默认值。 */

import { ApiHttpError } from "../../api/client";
import type {
  LastRunItemView,
  LogItemView,
  ParamsFieldSchema,
  ParamsSchemaObject,
  StrategyEntriesResp,
  StrategyEntrySchema,
  StrategySummaryView,
} from "../../api/strategies";
import type { TagTone } from "../../ui/Tag";

export interface StatusBadge {
  label: string;
  tone: TagTone;
}

export function strategyStatusBadge(s: StrategySummaryView): StatusBadge {
  if (s.state === "ARCHIVED") return { label: "ARCHIVED", tone: "unknown" };
  if (s.state === "INVALID") return { label: "INVALID", tone: "danger" };
  const ps = (s.proc_state || "STOPPED").toUpperCase();
  if (ps === "RUNNING") return { label: "RUNNING", tone: "ok" };
  if (ps === "STARTING") return { label: "STARTING", tone: "accent" };
  if (ps === "STOPPING") return { label: "STOPPING", tone: "warn" };
  if (ps === "RESTART_WAIT") return { label: "RESTART_WAIT", tone: "warn" };
  if (ps === "BACKOFF") return { label: "BACKOFF", tone: "warn" };
  if (ps === "FAILED") {
    const detail = [
      s.last_exit_code !== null ? `exit=${s.last_exit_code}` : null,
      s.last_reason || null,
    ]
      .filter(Boolean)
      .join("/");
    return { label: detail ? `FAILED(${detail})` : "FAILED", tone: "danger" };
  }
  if (s.kind !== "managed" && s.connected) {
    return { label: "RUNNING", tone: "ok" };
  }
  return { label: "STOPPED", tone: "default" };
}

export function isPendingRestart(s: StrategySummaryView): boolean {
  return s.effective_rev !== null && s.current_rev !== s.effective_rev;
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
      if (reason === "action_in_progress") return "操作冲突 (409 action_in_progress)：该策略已有动作执行中。";
      if (reason === "not_managed") return "操作拒绝 (409 not_managed)：仅托管策略支持此动作。";
      if (reason === "shutting_down") return "操作拒绝 (409 shutting_down)：网关正在停机。";
      if (reason === "request_id_reused") return "幂等冲突 (409 request_id_reused)：相同 request_id 参数不一致。";
      return `冲突 (${err.code}${reason ? `/${reason}` : ""}): ${err.message}`;
    }
    if (err.status === 429) {
      const retry = typeof d?.retry_after_s === "number" ? `，请 ${d.retry_after_s}s 后重试` : "";
      return `请求限流 (429 ${err.code})${retry}：${err.message}`;
    }
    return `${err.code} (${err.status}): ${err.message}`;
  }
  return err instanceof Error ? err.message : String(err);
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

/** B10-03: 解析 JSON Schema 顶层 `properties` 或 `$ref` -> `$defs[Name].properties`。 */
export function resolveParamsProperties(
  schema: ParamsSchemaObject | undefined,
): Record<string, ParamsFieldSchema> {
  if (!schema || typeof schema !== "object") return {};
  if (schema.properties && typeof schema.properties === "object") {
    return schema.properties;
  }
  if (typeof schema.$ref === "string" && schema.$defs && typeof schema.$defs === "object") {
    const prefix = "#/$defs/";
    const defName = schema.$ref.startsWith(prefix) ? schema.$ref.slice(prefix.length) : schema.$ref;
    const target = schema.$defs[defName];
    if (target?.properties && typeof target.properties === "object") {
      return target.properties;
    }
  }
  return {};
}

export function buildDefaultParamsFromSchema(entry: StrategyEntrySchema | undefined): Record<string, unknown> {
  const props = resolveParamsProperties(entry?.params_schema);
  const secretFields = new Set(entry?.secret_ref_fields ?? []);
  const out: Record<string, unknown> = {};
  for (const [k, spec] of Object.entries(props)) {
    if (secretFields.has(k) || spec.secret_ref || spec.format === "env-ref") {
      out[k] = spec.default !== undefined && spec.default !== null ? spec.default : "${ENV:}";
    } else if (spec.default !== undefined) {
      out[k] = spec.default;
    } else if (spec.type === "integer" || spec.type === "number") {
      out[k] = 0;
    } else if (spec.type === "boolean") {
      out[k] = false;
    } else {
      out[k] = "";
    }
  }
  return out;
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
    exclusive_accounts: boolean;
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
    exclusive_accounts: edited.exclusive_accounts,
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
  "策略与网关断开（含心跳超时，默认10秒）后，再等此时长仍未重连才触发撤单。";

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
