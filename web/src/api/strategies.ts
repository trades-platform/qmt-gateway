/* 策略运行控制、配置 CRUD 与有界日志/SSE 前端 API 客户端（B9/B10）。 */

import { ApiHttpError, request } from "./client";
import { openSse } from "./sse";

export interface ShutdownBlockerView {
  code: string;
  detail: string;
  data: Record<string, unknown>;
}

export interface SafeToShutdownView {
  safe: boolean;
  blockers: ShutdownBlockerView[];
}

export interface LastRunItemView {
  sid: string;
  rev: number;
}

export interface LastRunBannerView {
  restorable: LastRunItemView[];
  count: number;
  auto_restore_gate_ok: boolean;
  auto_restore_gate_reasons: string[];
}

/** 启动前检查的一项结果；启动、重启被拒绝时在 409 的 `data.blockers` 中返回。 */
export interface PreflightIssueView {
  code: string;
  message: string;
  account_id?: string;
  /** 相关的环境变量或 Agent */
  name?: string;
}

/** 启动前检查：`blockers` 会让启动被拒绝，`warnings` 不会。 */
export interface StrategyPreflightResp {
  sid: string;
  rev: number;
  ok: boolean;
  blockers: PreflightIssueView[];
  warnings: PreflightIssueView[];
}

export interface StrategySummaryView {
  sid: string;
  display_name?: string | null;
  kind: "managed" | "external_host" | "unmanaged_sdk" | null;
  mode: "live" | "paper" | "observe" | null;
  state: "ACTIVE" | "ARCHIVED" | "INVALID";
  proc_state: string;
  connected: boolean;
  takeover_confirmed: boolean;
  run_id: string | null;
  pid: number | null;
  action: string;
  action_rev: number;
  desired: string;
  config_rev: number | null;
  current_rev: number;
  effective_rev: number | null;
  restorable_rev: number | null;
  target_rev: number | null;
  auto_restore: boolean;
  auto_restore_version: number;
  limits_version: number;
  credential_state: string | null;
  credential_version: number | null;
  risk_paused: boolean;
  last_exit_code: number | null;
  last_reason: string | null;
  crash_count_5m: number;
  allowed_accounts: string[];
  can_trade: boolean;
  entry: string | null;
}

export type RunnerDisabledReason = "disabled_by_config" | "no_local_northbound" | "memory_db";

export interface StrategiesListResp {
  gen_id: number;
  /** 网关当前能否启动托管策略 */
  runner_enabled: boolean;
  runner_disabled_reason: RunnerDisabledReason | null;
  restore_pending: boolean;
  safe_to_shutdown: SafeToShutdownView;
  last_run: LastRunBannerView;
  items: StrategySummaryView[];
}

export interface StrategyFullStatusResp extends StrategySummaryView {
  status_file: Record<string, unknown> | null;
  derived_state: string;
  logs_status: "ok" | "missing" | "permission_denied" | "corrupt";
  remote_status: string | null;
  safe_to_shutdown: SafeToShutdownView;
  last_run: LastRunBannerView;
}

export interface StrategyConfigDetailResp {
  sid: string;
  display_name?: string | null;
  kind: string | null;
  state: string;
  current_rev: number;
  effective_rev: number | null;
  restorable_rev: number | null;
  action_rev: number;
  run_id: string | null;
  action: string;
  auto_restore: boolean;
  auto_restore_version: number;
  limits: {
    max_daily_buy_notional_e4: number | null;
    max_open_orders: number | null;
    max_consecutive_rejects: number | null;
    version: number;
  };
  credential: {
    state: string | null;
    version: number | null;
  };
  current_config: Record<string, unknown> | null;
  effective_config: Record<string, unknown> | null;
}

export interface StrategyRevisionView {
  rev: number;
  kind: string;
  config: Record<string, unknown>;
  diff: Record<string, { before: unknown; after: unknown }>;
  actor: string | null;
  note: string | null;
  created_us: number;
}

export interface StrategyRevisionsResp {
  sid: string;
  current_rev: number;
  effective_rev: number | null;
  restorable_rev: number | null;
  revisions: StrategyRevisionView[];
}

export interface ParamOption {
  value: unknown;
  label: string;
  hint?: string;
}

export interface ParamsFieldSchema {
  type?: string | string[];
  title?: string;
  description?: string;
  default?: unknown;
  enum?: unknown[];
  const?: unknown;
  minimum?: number;
  maximum?: number;
  exclusiveMinimum?: number;
  exclusiveMaximum?: number;
  multipleOf?: number;
  minLength?: number;
  maxLength?: number;
  pattern?: string;
  items?: ParamsFieldSchema;
  minItems?: number;
  maxItems?: number;
  uniqueItems?: boolean;
  properties?: Record<string, ParamsFieldSchema>;
  required?: string[];
  additionalProperties?: boolean | ParamsFieldSchema;
  $ref?: string;
  anyOf?: ParamsFieldSchema[];
  oneOf?: ParamsFieldSchema[];
  secret_ref?: boolean;
  format?: string;
  "x-qgw-secret-ref"?: boolean;
  "x-qgw-widget"?: string;
  "x-qgw-group"?: string;
  "x-qgw-options"?: ParamOption[];
  "x-qgw-unit"?: string;
  "x-qgw-placeholder"?: string;
}

export interface ParamsSchemaObject {
  $ref?: string;
  $defs?: Record<string, ParamsFieldSchema>;
  properties?: Record<string, ParamsFieldSchema>;
  required?: string[];
  additionalProperties?: boolean | ParamsFieldSchema;
  title?: string;
  description?: string;
  type?: string;
}

export interface StrategyEntrySchema {
  entry: string;
  module?: string;
  class_name?: string;
  doc?: string;
  params_schema?: ParamsSchemaObject;
  secret_ref_fields?: string[];
  /** 同一标的可能同时挂买单和卖单（如网格） */
  two_sided_orders?: boolean;
}

export interface StrategyEntriesResp {
  strategies?: Record<string, StrategyEntrySchema>;
  entries?: StrategyEntrySchema[];
  /** 无法加载的策略文件：模块名 → 原因 */
  errors?: Record<string, string>;
  strategies_dir?: string;
  [k: string]: unknown;
}

/** 保存或回滚需要 `confirm_sid` 时，422 `error.data` 的内容。 */
export interface ConfigConfirmRequired {
  field: "confirm_sid";
  reason: "symbols_removed" | "restricted_change";
  changed: string[];
  removed: string[];
  added: string[];
  /** `scope=account`：非共享账户，只知道整个账户的持仓 */
  positions: { account_id: string; symbol: string; total_qty: number; scope: "strategy" | "account" }[];
  positions_unavailable: string[];
  open_orders: { account_id: string; symbol: string; count: number; without_broker_id: number }[];
}

export interface IssueCredentialResp {
  sid: string;
  credential_version: number;
  already_issued: boolean;
  secret?: string;
}

export interface LogItemView {
  ts_us?: number;
  level?: string;
  ev?: string;
  msg?: string;
  stream?: string;
  cursor?: string;
  [k: string]: unknown;
}

export interface StrategyLogsPageResp {
  sid: string;
  stream: "app" | "stderr";
  items: LogItemView[];
  next_cursor: string | null;
  prev_cursor: string | null;
  has_more: boolean;
  truncated: boolean;
}

export interface StrategyInitialHoldingInput {
  symbol: string;
  qty: number;
  sellable_qty: number;
  cost_e4?: number | null;
}

export interface StrategyInitialAllocationInput {
  account_id: string;
  cash_e4: number;
  holdings: StrategyInitialHoldingInput[];
}

/** 每次按钮点击生成全新 UUID 作为 request_id（§7.2）。 */
export function newRequestId(prefix = "web"): string {
  const c = typeof globalThis !== "undefined" ? globalThis.crypto : undefined;
  if (c && typeof c.randomUUID === "function") {
    return `${prefix}-${c.randomUUID()}`;
  }
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 12)}`;
}

/** 非瞬态 HTTP 状态码（401/403/404/429）或收到服务端 `end` 事件后必须停止重连（B10）。 */
export const NON_RETRYABLE_SSE_STATUS = new Set([401, 403, 404, 429]);

export function shouldReconnectLogSse(ended: boolean, err: unknown): boolean {
  if (ended) return false;
  if (err instanceof ApiHttpError && NON_RETRYABLE_SSE_STATUS.has(err.status)) {
    return false;
  }
  return true;
}

export const strategiesApi = {
  list: (signal?: AbortSignal) => request<StrategiesListResp>("GET", "/strategies", undefined, signal).then((r) => r.data),
  status: (sid: string, signal?: AbortSignal) =>
    request<StrategyFullStatusResp>("GET", `/strategies/${encodeURIComponent(sid)}/status`, undefined, signal).then(
      (r) => r.data,
    ),
  preflight: (sid: string, rev: number, signal?: AbortSignal) =>
    request<StrategyPreflightResp>(
      "GET",
      `/strategies/${encodeURIComponent(sid)}/preflight?rev=${rev}`,
      undefined,
      signal,
    ).then((r) => r.data),
  entries: (signal?: AbortSignal) =>
    request<StrategyEntriesResp>("GET", "/strategy-entries", undefined, signal).then((r) => r.data),

  start: (
    sid: string,
    body: {
      expected_rev: number;
      expected_run_id: string | null;
      target_rev?: number | null;
      request_id: string;
      actor: string;
    },
  ) => request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/start`, body).then((r) => r.data),

  stop: (
    sid: string,
    body: {
      confirm_sid: string;
      expected_rev: number;
      expected_run_id: string | null;
      reason: string;
      request_id: string;
      actor: string;
    },
  ) => request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/stop`, body).then((r) => r.data),

  restart: (
    sid: string,
    body: {
      confirm_sid: string;
      expected_rev: number;
      expected_run_id: string | null;
      target_rev?: number | null;
      reason: string;
      request_id: string;
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/restart`, body).then((r) => r.data),

  pause: (
    sid: string,
    body: { confirm_sid: string; reason: string; cancel_open?: boolean; request_id: string; actor: string },
  ) =>
    request<{ sid: string; paused: boolean; reason: string }>(
      "POST",
      `/strategies/${encodeURIComponent(sid)}/pause`,
      body,
    ).then((r) => r.data),

  resume: (sid: string, body: { request_id: string; actor: string }) =>
    request<{ sid: string; paused: boolean }>("POST", `/strategies/${encodeURIComponent(sid)}/resume`, body).then(
      (r) => r.data,
    ),

  restoreLastRun: (body: { sids?: string[]; request_id: string; actor: string }) =>
    request<{ started: string[] }>("POST", "/strategies/restore-last-run", body).then((r) => r.data),

  stopAll: (body: { confirm: string; reason: string; request_id: string; actor: string }) =>
    request<{ stopped: string[]; errors: string[] }>("POST", "/strategies/stop-all", body).then((r) => r.data),

  create: (body: {
    sid: string;
    display_name?: string | null;
    config: Record<string, unknown>;
    request_id: string;
    actor: string;
    publish?: boolean;
    note?: string | null;
    initial_allocations?: StrategyInitialAllocationInput[];
  }) => request<Record<string, unknown>>("POST", "/strategies", body).then((r) => r.data),

  setDisplayName: (sid: string, displayName: string | null, actor = "web:operator") =>
    request<{ sid: string; display_name: string | null }>(
      "PUT",
      `/strategies/${encodeURIComponent(sid)}/display-name`,
      { display_name: displayName, actor },
    ).then((r) => r.data),

  getConfig: (sid: string, signal?: AbortSignal) =>
    request<StrategyConfigDetailResp>("GET", `/strategies/${encodeURIComponent(sid)}/config`, undefined, signal).then(
      (r) => r.data,
    ),

  saveConfig: (
    sid: string,
    body: {
      config: Record<string, unknown>;
      expected_config_rev: number;
      confirm_sid?: string | null;
      request_id: string;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<Record<string, unknown>>("PUT", `/strategies/${encodeURIComponent(sid)}/config`, body).then((r) => r.data),

  revisions: (sid: string, signal?: AbortSignal) =>
    request<StrategyRevisionsResp>(
      "GET",
      `/strategies/${encodeURIComponent(sid)}/config/revisions`,
      undefined,
      signal,
    ).then((r) => r.data),

  rollback: (
    sid: string,
    body: {
      from_rev: number;
      expected_config_rev: number;
      confirm_sid?: string | null;
      request_id: string;
      actor: string;
      note?: string | null;
    },
  ) =>
    request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/config/rollback`, body).then(
      (r) => r.data,
    ),

  applyConfig: (
    sid: string,
    body: {
      target_rev: number;
      expected_rev: number;
      expected_run_id: string | null;
      confirm_sid?: string | null;
      reason?: string | null;
      request_id: string;
      actor: string;
    },
  ) =>
    request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/config/apply`, body).then(
      (r) => r.data,
    ),

  cancelApply: (
    sid: string,
    body: { expected_rev: number; expected_run_id: string | null; actor: string },
  ) =>
    request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/config/apply/cancel`, body).then(
      (r) => r.data,
    ),

  updateLimits: (
    sid: string,
    body: {
      expected_limits_version: number;
      max_daily_buy_notional_e4: number | null;
      max_open_orders: number | null;
      max_consecutive_rejects: number | null;
      request_id: string;
      actor: string;
    },
  ) => request<Record<string, unknown>>("PUT", `/strategies/${encodeURIComponent(sid)}/limits`, body).then((r) => r.data),

  updateAutoRestore: (
    sid: string,
    body: { auto_restore: boolean; expected_auto_restore_version: number; request_id: string; actor: string },
  ) =>
    request<Record<string, unknown>>("PUT", `/strategies/${encodeURIComponent(sid)}/auto-restore`, body).then(
      (r) => r.data,
    ),

  issueCredential: (
    sid: string,
    body: { request_id: string; expected_credential_version: number | null; actor: string },
  ) =>
    request<IssueCredentialResp>("POST", `/strategies/${encodeURIComponent(sid)}/credentials`, body).then((r) => r.data),

  revokeCredential: (
    sid: string,
    body: { expected_credential_version: number; confirm_sid: string; actor: string },
  ) =>
    request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/credentials/revoke`, body).then(
      (r) => r.data,
    ),

  archive: (
    sid: string,
    body: { confirm_sid: string; expected_rev: number; expected_run_id: string | null; actor: string },
  ) =>
    request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/archive`, body).then((r) => r.data),

  unarchive: (sid: string, body: { actor: string }) =>
    request<Record<string, unknown>>("POST", `/strategies/${encodeURIComponent(sid)}/unarchive`, body).then((r) => r.data),

  logs: (
    sid: string,
    opts?: {
      stream?: "app" | "stderr";
      cursor?: string | null;
      direction?: "backward" | "forward";
      limit?: number;
      level?: string | null;
      signal?: AbortSignal;
    },
  ) => {
    const qs = new URLSearchParams();
    if (opts?.stream) qs.set("stream", opts.stream);
    if (opts?.cursor) qs.set("cursor", opts.cursor);
    if (opts?.direction) qs.set("direction", opts.direction);
    if (opts?.limit !== undefined) qs.set("limit", String(opts.limit));
    if (opts?.level) qs.set("level", opts.level);
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return request<StrategyLogsPageResp>(
      "GET",
      `/strategies/${encodeURIComponent(sid)}/logs${suffix}`,
      undefined,
      opts?.signal,
    ).then((r) => r.data);
  },

  streamUrl: (sid: string, opts: { stream: "app" | "stderr"; cursor?: string | null; level?: string | null }) => {
    const qs = new URLSearchParams();
    qs.set("stream", opts.stream);
    if (opts.cursor) qs.set("cursor", opts.cursor);
    if (opts.level) qs.set("level", opts.level);
    return `/api/v1/strategies/${encodeURIComponent(sid)}/logs/stream?${qs.toString()}`;
  },
};

export interface FollowLogsOptions {
  sid: string;
  stream: "app" | "stderr";
  level?: string | null;
  initialCursor?: string | null;
  signal: AbortSignal;
  onEvent: (name: string, payload: unknown) => void;
  onError?: (err: unknown, fatal: boolean) => void;
  retryDelayMs?: number;
  sseOpener?: typeof openSse;
}

/** 带游标重连的策略日志 SSE 跟随循环；收到 `end` 或 401/403/404/429 时立即终止不再重连。 */
export async function followStrategyLogs(opts: FollowLogsOptions): Promise<void> {
  const opener = opts.sseOpener ?? openSse;
  const delayMs = opts.retryDelayMs ?? 1500;
  let cursor: string | null = opts.initialCursor ?? null;

  while (!opts.signal.aborted) {
    const url = strategiesApi.streamUrl(opts.sid, {
      stream: opts.stream,
      cursor,
      level: opts.level ?? null,
    });
    try {
      const res = await opener(url, {
        signal: opts.signal,
        onEvent: (name, payload) => {
          if (payload && typeof payload === "object" && "cursor" in payload) {
            const c = (payload as { cursor?: unknown }).cursor;
            if (typeof c === "string" && c) cursor = c;
          }
          opts.onEvent(name, payload);
        },
      });
      if (!shouldReconnectLogSse(res.ended, null)) {
        return;
      }
    } catch (err) {
      if (opts.signal.aborted) return;
      const retryable = shouldReconnectLogSse(false, err);
      opts.onError?.(err, !retryable);
      if (!retryable) return;
    }
    if (opts.signal.aborted) return;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, delayMs);
      const onAbort = (): void => {
        clearTimeout(timer);
        resolve();
      };
      opts.signal.addEventListener("abort", onAbort, { once: true });
    });
  }
}
