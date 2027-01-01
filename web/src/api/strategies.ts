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

/** 归档或退役的一项阻塞原因；金额为 e4 整数。 */
export interface ExitBlockerView {
  code: string;
  account_id?: string;
  action?: string;
  count?: number;
  /** 未确认成交的委托是否可在分账页「未决核销」 */
  can_settle?: boolean;
  cash_e4?: number;
  fin_debt_e4?: number;
  symbol?: string;
  total_qty?: number;
  sellable_qty?: number;
  account_state?: string;
}

export interface ExitPositionView {
  symbol: string;
  total_qty: number;
  sellable_qty: number;
  cost_e4: number;
}

export interface ExitAccountView {
  account_id: string;
  account_type: "STOCK" | "CREDIT";
  account_state: string;
  members_version: number;
  owner_version: number;
  cash_e4: number;
  fin_debt_e4: number;
  positions: ExitPositionView[];
}

/** 归档（或单账户退役）预览：将退回的余额与全部阻塞原因。 */
export interface ExitPlanResp {
  sid: string;
  display_name: string | null;
  state: string;
  action_rev: number;
  run_id: string | null;
  ok: boolean;
  blockers: ExitBlockerView[];
  accounts: ExitAccountView[];
  /** 早先退役后仍留有余额的账户；只提示，不处理。 */
  residuals: ExitAccountView[];
}

/** 一个账户实际退回「未归属余量」的金额与持仓。 */
export interface ReclaimedView {
  account_id: string;
  members_version: number;
  cash_e4: number;
  positions: ExitPositionView[];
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

export type PnlMetric = "today" | "month" | "year" | "total";

/** 收益金额，单位 e4 元；null 表示算不出来，原因在 `reasons`。 */
export type PnlAmounts = Record<`${PnlMetric}_e4`, number | null>;

export interface PnlFigures extends PnlAmounts {
  status: "ok" | "estimated" | "partial" | "unavailable" | "not_tracked";
  /** 缺数或不统计的原因，如 no_price、backfilling、not_shared、paper、observe */
  reasons: string[];
  missing_symbols: string[];
  /** 疑似除权但还没有录入公司行为的标的 */
  ex_rights_symbols: string[];
  /** 含估算价格的指标 */
  estimated: PnlMetric[];
  /** 因缺少历史价格，只能从 `since_day` 起算的指标 */
  since_limited: PnlMetric[];
  /** 「今日」对应的交易日，YYYYMMDD */
  as_of_day: string | null;
  since_day: string | null;
  equity_e4: number | null;
  /** 两融（credit_limit）的权益按买入额度计，收益未扣融资利息 */
  basis: "cash" | "credit_limit" | "mixed" | null;
}

export interface StrategyPnlView extends PnlFigures {
  sid: string;
  /** 只有一个账户时仅含 `account_id` */
  accounts: ({ account_id: string } & Partial<PnlFigures>)[];
}

export interface StrategiesPnlResp {
  ts_us: number;
  items: StrategyPnlView[];
  /** 只合计算得出来的策略；未计入的列在 `*_excluded_sids`，不含本来就不统计的策略 */
  totals: PnlAmounts & Record<`${PnlMetric}_excluded_sids`, string[]>;
}

export interface PnlDailyRowView {
  trading_day: string;
  pnl_e4: number | null;
  cum_pnl_e4: number | null;
  equity_e4: number | null;
  cash_e4: number | null;
  mv_e4: number | null;
  inflow_e4: number | null;
  outflow_e4: number | null;
  quality: "OK" | "EST" | null;
  finalized: boolean;
}

/** 一笔本金进出：资金划拨、持仓划拨或人工调整。 */
export interface PnlFlowView {
  jid: number;
  account_id: string;
  trading_day: string;
  ts_us: number;
  kind: "TRANSFER" | "ADJUST";
  symbol: string | null;
  qty: number;
  cash_e4: number | null;
  price_e4: number | null;
  amount_e4: number | null;
  estimated: boolean;
  request_id: string | null;
  note: string | null;
}

export interface StrategyPnlDailyResp {
  ts_us: number;
  sid: string;
  from: string;
  to: string;
  summary: StrategyPnlView;
  /** 按交易日升序 */
  rows: PnlDailyRowView[];
  rows_truncated: boolean;
  /** 最新的在前 */
  flows: PnlFlowView[];
  flows_truncated: boolean;
  notes: { code: string; text: string }[];
}

/** 委托快照；值为空的可选字段不会出现在响应里。 */
export interface StrategyOrderView {
  order_uid: number;
  account_id: string;
  symbol: string;
  biz: string;
  side: "BUY" | "SELL" | "NONE";
  price_type: string;
  price_e4: number;
  protect_price_e4?: number;
  qty: number;
  /** 仅直接还款：委托金额 */
  amount_e4?: number;
  state: string;
  cancel_state: string;
  filled_qty: number;
  filled_amount_e4: number;
  avg_price_e4?: number;
  broker_order_id?: string;
  reject_code?: string;
  reject_msg?: string;
  created_us: number;
  updated_us: number;
}

export interface StrategyTradeView {
  trade_uid: number;
  order_uid?: number;
  account_id: string;
  symbol: string;
  trading_day: string;
  side?: "BUY" | "SELL" | "NONE";
  biz?: string;
  price_e4: number;
  qty: number;
  amount_e4: number;
  /** 券商没有回报时缺省 */
  commission_e4?: number;
  broker_trade_id: string;
  trade_time?: string;
  recv_us: number;
}

export interface StrategyPageResp<T> {
  sid: string;
  /** 只查活跃挂单且未指定日期时为 null（不限日期） */
  trading_day: string | null;
  /** 最新的在前 */
  items: T[];
  limit: number;
  offset: number;
  has_more: boolean;
}

export interface StrategyRowsQuery {
  /** YYYYMMDD，省略为今日 */
  trading_day?: string;
  account_id?: string;
  /** 最大 500 */
  limit?: number;
  offset?: number;
}

function strategyRows<T>(
  sid: string,
  kind: "orders" | "trades",
  query: StrategyRowsQuery & { active_only?: boolean },
  signal?: AbortSignal,
): Promise<StrategyPageResp<T>> {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(query)) if (v !== undefined && v !== "") q.set(k, String(v));
  return request<StrategyPageResp<T>>(
    "GET",
    `/strategies/${encodeURIComponent(sid)}/${kind}?${q.toString()}`,
    undefined,
    signal,
  ).then((r) => r.data);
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
  /** `account-list` 只列出这种类型的账户 */
  "x-qgw-account-type"?: "STOCK" | "CREDIT";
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
  /** 当前日志流有记录的日期（YYYYMMDD，北京时间），最新的在前 */
  available_days: string[];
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
  /** `active_only` 且不指定日期时，包含以前交易日未了结的委托 */
  orders: (sid: string, query: StrategyRowsQuery & { active_only?: boolean } = {}, signal?: AbortSignal) =>
    strategyRows<StrategyOrderView>(sid, "orders", query, signal),
  trades: (sid: string, query: StrategyRowsQuery = {}, signal?: AbortSignal) =>
    strategyRows<StrategyTradeView>(sid, "trades", query, signal),
  pnl: (signal?: AbortSignal) =>
    request<StrategiesPnlResp>("GET", "/strategies/pnl", undefined, signal).then((r) => r.data),
  /** 日期为 YYYYMMDD，省略时取近一年 */
  pnlDaily: (sid: string, range: { from?: string; to?: string; account_id?: string } = {}, signal?: AbortSignal) => {
    const q = new URLSearchParams(Object.entries(range).filter(([, v]) => v)).toString();
    return request<StrategyPnlDailyResp>(
      "GET",
      `/strategies/${encodeURIComponent(sid)}/pnl/daily${q ? `?${q}` : ""}`,
      undefined,
      signal,
    ).then((r) => r.data);
  },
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

  /** 归档预览；给出 `accountId` 时为该账户的退役预览。 */
  exitPlan: (sid: string, accountId?: string, signal?: AbortSignal) =>
    request<ExitPlanResp>(
      "GET",
      `/strategies/${encodeURIComponent(sid)}/exit-plan${
        accountId === undefined ? "" : `?account_id=${encodeURIComponent(accountId)}`
      }`,
      undefined,
      signal,
    ).then((r) => r.data),

  archive: (
    sid: string,
    body: {
      confirm_sid: string;
      expected_rev: number;
      expected_run_id: string | null;
      request_id: string;
      /** 账户 → 预览时的 `owner_version`，须覆盖全部有效共享账户；没有时为 `{}` */
      reclaim_owner_versions: Record<string, number>;
      actor: string;
    },
  ) =>
    request<{ sid: string; state: string; action_rev: number; reclaimed?: ReclaimedView[] }>(
      "POST",
      `/strategies/${encodeURIComponent(sid)}/archive`,
      body,
    ).then((r) => r.data),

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
      /** YYYYMMDD；只读这一天，翻页也不跨天 */
      day?: string | null;
      signal?: AbortSignal;
    },
  ) => {
    const qs = new URLSearchParams();
    if (opts?.stream) qs.set("stream", opts.stream);
    if (opts?.cursor) qs.set("cursor", opts.cursor);
    if (opts?.direction) qs.set("direction", opts.direction);
    if (opts?.limit !== undefined) qs.set("limit", String(opts.limit));
    if (opts?.level) qs.set("level", opts.level);
    if (opts?.day) qs.set("day", opts.day);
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
  urlOf: (cursor: string | null) => string;
  initialCursor?: string | null;
  signal: AbortSignal;
  onEvent: (name: string, payload: unknown) => void;
  onError?: (err: unknown, fatal: boolean) => void;
  retryDelayMs?: number;
  sseOpener?: typeof openSse;
}

export function followStrategyLogs({
  sid,
  stream,
  level = null,
  ...opts
}: Omit<FollowLogsOptions, "urlOf"> & {
  sid: string;
  stream: "app" | "stderr";
  level?: string | null;
}): Promise<void> {
  return followLogs({ ...opts, urlOf: (cursor) => strategiesApi.streamUrl(sid, { stream, cursor, level }) });
}

/** 带游标重连的日志 SSE 跟随循环；收到 `end` 或 401/403/404/429 时立即终止不再重连。 */
export async function followLogs(opts: FollowLogsOptions): Promise<void> {
  const opener = opts.sseOpener ?? openSse;
  const delayMs = opts.retryDelayMs ?? 1500;
  let cursor: string | null = opts.initialCursor ?? null;

  while (!opts.signal.aborted) {
    try {
      const res = await opener(opts.urlOf(cursor), {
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
