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
