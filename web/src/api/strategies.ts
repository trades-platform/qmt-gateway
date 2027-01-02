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

export type PerfBasis = "cash" | "credit_limit";
export type PerfWindowKey = "all" | "ytd" | "1y" | "90d" | "30d";
export type PerfMetric = PnlMetric | "window";
export type PerfStatus = PnlFigures["status"] | "no_capital";
export type PerfLiveState = "live" | "closed" | "unavailable";

/*
 * 业绩接口的数字：`*_ppm` 是百万分之一（1% = 10000），`*_e6` 是净值 × 10⁶，`*_e4` 是万分之一元，日期是 YYYYMMDD。
 * 字段恒出现，算不出或不适用时为 null。`reasons`、`flags` 的取值见 doc/shared-account-allocation.md §11.1。
 * 不要用日收益率或 `nav_e6` 连乘区间收益率，直接取服务端给出的区间值。
 */

/** 一条收盘序列覆盖的账本，以及翻页校验用的两个指纹。 */
export interface PerfCoverage {
  sids: string[];
  ledger_count: number;
  ledger_hash: string;
  /** 序列没有算出来时为 null */
  series_rev: string | null;
}

/** 只含已收盘日的区间统计；收益率、金额、日样本、回撤各有自己的覆盖范围。 */
export interface PerfWindow {
  key: PerfWindowKey | "custom";
  /** null 表示无下界 */
  requested_from: string | null;
  requested_to: string;
  /** 实际参与计算的上界，不晚于 `closed_date` */
  cap_day: string;
  expected_to_day: string | null;
  to_day: string | null;
  /** `return_ppm` 为 null 的主因 */
  null_reason: string | null;
  reasons: string[];
  flags: string[];
  estimated: boolean;

  return_ppm: number | null;
  effective_from: string | null;
  /** close：从 `effective_from` 收盘起算，不含当日；其余两种含当日 */
  from_kind: "inception" | "funding" | "close" | null;
  start_anchored: boolean;
  end_anchored: boolean;
  complete: boolean;

  pnl_e4: number | null;
  pnl_from: string | null;
  pnl_complete: boolean;
  inflow_e4: number | null;
  outflow_e4: number | null;

  days: number;
  up_days: number;
  flat_days: number;
  down_days: number;
  best_day_ppm: number | null;
  worst_day_ppm: number | null;
  missing_days: number;
  bridged_steps: number;
  flow_days: number;
  days_complete: boolean;

  /** 回撤是正数；峰、谷、修复日只对应百分比回撤，不对应 `max_drawdown_e4` */
  max_drawdown_ppm: number | null;
  current_drawdown_ppm: number | null;
  drawdown_from: string | null;
  drawdown_complete: boolean;
  dd_peak_day: string | null;
  dd_trough_day: string | null;
  dd_recovered_day: string | null;
  max_drawdown_e4: number | null;

  /**
   * 年化收益率：本区间的收益率按 `annualized_span_days` 个自然日折算到 365 天。只含已收盘日，盘中不变。
   * 显示时必须同时给出跨度天数。不得在前端用收益率、净值或天数自行折算。
   */
  annualized_return_ppm: number | null;
  /** 收益率实际覆盖的自然日数，含中途没有资金的日子；`return_ppm` 为 null 时是 null */
  annualized_span_days: number | null;
  /** 为 null 当且仅当年化有值：short_span（不足 120 天）、overflow，或与 `null_reason` 相同 */
  annualized_null_reason: string | null;
}

/** 从上一收盘到现在的一步，不计入任何收盘区间。 */
export interface PerfLive {
  day: string;
  kind: "sample" | "idle" | "break";
  reason: string | null;
  pnl_e4: number | null;
  return_ppm: number | null;
  nav_e6: number | null;
  drawdown_ppm: number | null;
  position_ratio_ppm: number | null;
  estimated: boolean;
  nav_estimated: boolean;
  drawdown_estimated: boolean;
}

export interface PerfRates extends Record<`return_${PnlMetric}_ppm`, number | null> {
  flags: string[];
  /** 每个为 null 的指标的主因；没有时为 {} */
  nulls: Partial<Record<PerfMetric, string>>;
  estimated: PerfMetric[];
  /** 有值但没有从应有的起点算起的指标，实际起算日在 `since` */
  since_limited: PnlMetric[];
  since: Partial<Record<PnlMetric, string>>;
  as_of_day: string | null;
  last_close_day: string | null;
  live_state: PerfLiveState;
  live_reason: string | null;
  anchor_kind: "inception" | "refunded" | "rebased" | "break" | null;
  effective_from: string | null;
  last_funded_day: string | null;
  nav_e6: number | null;
  nav_estimated: boolean;
  net_capital_e4: number | null;
  /** 仅现金口径 */
  position_ratio_ppm: number | null;
  live: PerfLive | null;
  window: PerfWindow;
}

export interface BasisPerf {
  status: PerfStatus;
  reasons: string[];
  coverage: PerfCoverage;
  rates: PerfRates | null;
}

export interface Perf {
  status: PerfStatus;
  reasons: string[];
  basis: PerfBasis | "mixed" | null;
  /** `basis` 为 mixed 或 null 时为 null */
  coverage: PerfCoverage | null;
  /** mixed 时恒为 null，比率在 `by_basis` 里；没有序列时也为 null */
  rates: PerfRates | null;
  by_basis: Record<PerfBasis, BasisPerf> | null;
}

/** 组合的金额：只合计算得出来的成员，未计入的列在 `*_excluded_sids`。 */
export interface GroupPnl extends PnlAmounts, Record<`${PnlMetric}_excluded_sids`, string[]> {
  estimated: PnlMetric[];
  /** 成员的「今日」不一致时为 null，此时 `mixed_as_of_day` 为 true */
  as_of_day: string | null;
  mixed_as_of_day: boolean;
  /** 现金权益和两融买入额度不能相加 */
  by_basis: Record<
    PerfBasis,
    { equity_e4: number | null; mv_e4: number | null; equity_excluded_sids: string[]; mv_excluded_sids: string[] }
  >;
}

export interface PerfExcludedView {
  sid: string;
  basis: PerfBasis;
  reason: string;
}

export interface PerfGroup {
  sids: string[];
  untracked_sids: string[];
  excluded: PerfExcludedView[];
  member_hash: string;
  pnl: GroupPnl;
  perf: Perf;
}

export interface StrategyPerfView {
  sid: string;
  /** null 表示已归档 */
  status_group: "running" | "idle" | "problem" | null;
  /** 与 `/strategies/pnl` 的条目相同 */
  pnl: StrategyPnlView;
  mv_e4: number | null;
  perf: Perf;
}

/** 三个名单互不重叠。启动后流水还没读完时，未运行的策略全部在 `unknown_sids`，金额为 null。 */
export interface IdleCapitalView {
  sids: string[];
  /** 有账本但权益算不出；不能当作没有资金 */
  unknown_sids: string[];
  /** 没有账本，不知道有没有资金 */
  untracked_sids: string[];
  by_basis: Record<PerfBasis, { equity_e4: number | null; mv_e4: number | null }>;
}

export type PerfGroupKey = "running" | "active" | "all";

export interface StrategiesPerformanceResp {
  ts_us: number;
  gen_id: number;
  method: string;
  membership_policy: "current_snapshot";
  window: PerfWindowKey;
  today: string;
  closed_date: string;
  closed_through: string | null;
  /** 有序列还没来得及构建（原因 `warming`），按原间隔再取即可 */
  warming: boolean;
  items: StrategyPerfView[];
  /** 请求没有带 `sids` 时 `selected` 为 null */
  groups: Record<PerfGroupKey, PerfGroup> & { selected: PerfGroup | null };
  not_running_with_capital: IdleCapitalView;
}

export type HistoryPeriod = "day" | "month" | "year";

/** 三选一。`sids` 为空数组表示空组合，不会变成全部。 */
export type HistoryTarget =
  | { sid: string; group?: never; sids?: never }
  | { group: PerfGroupKey; sid?: never; sids?: never }
  | { sids: readonly string[]; sid?: never; group?: never };

export interface HistoryQuery {
  target: HistoryTarget;
  period: HistoryPeriod;
  /** YYYYMMDD，或 "all" 表示无下界。必填：日周期省略时服务端只取最近 366 天，不是全部 */
  from: string;
  /** 省略时由服务端取「今天」。翻页必须带上第一页回显的 `request.to`，因为「今天」跨日会变 */
  to?: string;
  /** 只裁页，取上一页的 `next_page_to`；其他参数原样不变 */
  page_to?: string;
  basis?: PerfBasis;
  /** 只能与 `sid` 同用 */
  account_id?: string;
}

/** 一个自然日、月或年。混合口径时只有金额，比率和 `days` 为 null。 */
export interface HistoryBucket {
  /** YYYYMMDD、YYYYMM 或 YYYY */
  key: string;
  /** 日周期为 point 或 gap（缺收盘价），月、年为 bucket */
  kind: "point" | "gap" | "bucket";
  from_day: string | null;
  to_day: string | null;
  partial: boolean;
  ended: boolean;
  /** 按请求时刻现算，不受翻页校验保护 */
  finalized: boolean;
  estimated: boolean;
  nav_estimated: boolean;
  drawdown_estimated: boolean;
  reasons: string[];
  flags: string[];
  pnl_e4: number | null;
  return_ppm: number | null;
  effective_from: string | null;
  from_kind: PerfWindow["from_kind"];
  /** 期内最大回撤，峰从期初起算；日周期恒为 null */
  max_drawdown_ppm: number | null;
  /** 期末距历史高点的回撤，与 `max_drawdown_ppm` 的峰不同 */
  drawdown_ppm: number | null;
  nav_e6: number | null;
  /** 混合口径时是现金权益与两融买入额度之和，不宜展示 */
  equity_e4: number | null;
  inflow_e4: number | null;
  outflow_e4: number | null;
  days: number | null;
}

export type HistoryBreak =
  /** 净值从 1 重新开始。`before` 为 true 时新段含 `day` 当日的收益，否则 `day` 只作基准 */
  | { kind: "segment"; day: string; reason: string; before: boolean }
  /** 跨缺价日的一步：净值接续，回撤重置。`span_*` 不属于任何一个日桶 */
  | {
      kind: "bridge";
      day: string;
      reason: string;
      from_day: string;
      missing_days: number;
      span_pnl_e4: number | null;
      span_return_ppm: number | null;
    };

/**
 * 历史回看的一页。`range`、`breaks`、`coverage` 描述整个请求区间，不是当前页。
 *
 * 翻页校验：同一次回看的各页，四元组 `(coverage.ledger_hash, coverage.series_rev, normalized.from, normalized.to)`
 * 必须逐项相同，null 也参与比较。任一项不同就丢弃已取的全部页，不带 `page_to` 从头重取，不得拼接。
 * 服务端不保存会话，也不会替客户端发现混页。只比较两个指纹不够：翻页途中跨过 15:01 时，可能只有
 * `normalized.to` 变化，而旧页的数字已经不对。
 */
export interface HistoryResp {
  ts_us: number;
  gen_id: number;
  method: string;
  status: PerfStatus;
  reasons: string[];
  target: {
    kind: "strategy" | "group";
    /** sid，或 running / active / all / selected */
    key: string;
    account_id: string | null;
    membership_policy: "current_snapshot";
    sids: string[];
    untracked_sids: string[];
    excluded: PerfExcludedView[];
    member_hash: string;
  };
  basis: PerfBasis | "mixed" | null;
  basis_available: PerfBasis[];
  /** 没有序列时（空组合、不统计、全部被排除）为 null，`page`、`series_start`、`range` 同样 */
  coverage: PerfCoverage | null;
  period: HistoryPeriod;
  /** 原始请求，含默认值；无下界时 `from` 是 "all" */
  request: { from: string; to: string; page_to: string | null };
  /** 扩到整月、整年并封顶到 `closed_date` 之后的区间；无下界时 `from` 为 null */
  normalized: { from: string | null; to: string };
  page: {
    from: string;
    to: string;
    nav_base: { day: string; kind: NonNullable<PerfRates["anchor_kind"]> } | null;
  } | null;
  closed_date: string;
  closed_through: string | null;
  series_start: { day: string; kind: "inception" | "rebased" } | null;
  live_state: PerfLiveState;
  live_reason: string | null;
  /** 按时间升序 */
  buckets: HistoryBucket[];
  breaks: HistoryBreak[];
  truncated: boolean;
  /** 下一页（更早）的 `page_to`；没有更早的桶时为 null */
  next_page_to: string | null;
  live: PerfLive | null;
  range: PerfWindow | null;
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
  /** `window` 默认 all。`sids` 省略时不返回 `selected`，空数组得到空组合；至多 200 个，不能重复 */
  performance: (query: { window?: PerfWindowKey; sids?: readonly string[] } = {}, signal?: AbortSignal) => {
    const q = new URLSearchParams();
    if (query.window) q.set("window", query.window);
    if (query.sids) q.set("sids", query.sids.join(","));
    const qs = q.toString();
    return request<StrategiesPerformanceResp>(
      "GET",
      `/strategies/performance${qs ? `?${qs}` : ""}`,
      undefined,
      signal,
    ).then((r) => r.data);
  },
  /** 取一页。跨页取数必须校验四元组，规则见 `HistoryResp` */
  performanceHistory: ({ target, ...rest }: HistoryQuery, signal?: AbortSignal) => {
    const q = new URLSearchParams();
    if (target.sids) q.set("sids", target.sids.join(","));
    else if (target.group) q.set("group", target.group);
    else q.set("sid", target.sid);
    for (const [k, v] of Object.entries(rest)) if (v) q.set(k, v);
    return request<HistoryResp>("GET", `/strategies/performance/history?${q.toString()}`, undefined, signal).then(
      (r) => r.data,
    );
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
