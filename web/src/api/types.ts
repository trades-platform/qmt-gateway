/* 规格书 §6 逐字对齐（≡ web/views.py）。字段名/枚举值不得改动。 */

export type Us = number;
export type E4 = number;
export type Bp = number;
export type Readiness = "OFFLINE" | "RECONCILING" | "READY" | "DEGRADED";

export interface ApiError {
  code: string;
  msg: string;
  data: unknown | null;
}

export interface AlertView {
  ts_us: Us;
  code: string;
  level: string;
  msg: string;
  data: Record<string, unknown> | null;
}

export interface HealthView {
  ok: boolean;
  safe_mode: boolean;
  safe_mode_reason: string | null;
  node_id: string;
  db_uuid: string;
  bound_addresses: string[];
  agents_connected: number;
  agents_total: number;
  unknown_orders: number;
  recent_alerts: AlertView[] /* 最近 20，新→旧 */;
  server_us: Us;
}

export interface HbView {
  aseq_head: number;
  retx_len: number;
  retx_overflow: boolean;
  disp_q: number;
  disp_busy_ms: number;
  gil_lag_p99_ms: number;
  last_cb_us: Us;
  mode: string;
  degraded: boolean;
  received_us: Us | null;
}

export interface PingView {
  last_rtt_us: number | null;
  p50_rtt_us: number | null;
  samples: number;
  ok: boolean;
  error_code: string | null;
  ts_us: Us;
}

export interface AgentView {
  agent_id: string;
  provider: string;
  connected: boolean;
  status: "ONLINE" | "DEGRADED" | "OFFLINE";
  transport: "tcp" | "npipe" | null;
  dispatch_mode: string | null;
  instance_id: string | null;
  link_epoch: number;
  instance_gen: number;
  codec: string | null;
  remote_ip: string | null;
  accounts: Record<string, Readiness>;
  hb: HbView | null;
  hb_age_ms: number | null;
  ping: PingView | null;
  busy: "BENCH" | "ORDER_LOOP" | null /* 该 Agent 正在压测/闭环 */;
}

export interface AccountView {
  account_id: string;
  agent_id: string;
  provider: string;
  account_type: "STOCK" | "CREDIT";
  broker_account_mask: string;
  readiness: Readiness;
}

export interface DebtView {
  compact_id: string | null;
  kind: "FIN" | "SLO" | string;
  symbol: string | null;
  name: string | null;
  open_date: string | null;
  due_date: string | null;
  orig_qty: number | null;
  remaining_qty: number | null;
  orig_amount_e4: E4 | null;
  remaining_amount_e4: E4 | null;
  interest_e4: E4 | null;
  repaid_amount_e4: E4 | null;
  total_interest_e4: E4 | null;
  repaid_interest_e4: E4 | null;
  rate_bp: Bp | null;
  renewal_status: number | null;
  defer_times: number | null;
}

export type DebtsStatus = "OK" | "STALE" | "NOT_CREDIT";

export interface DebtsResp {
  account_id: string;
  account_type: "STOCK" | "CREDIT";
  broker_account_mask: string;
  status: DebtsStatus;
  obs_us: Us | null;
  age_ms: number | null;
  server_us: Us;
  stale_reason: ApiError | null;
  debts: DebtView[];
}

export interface CleanupResp {
  strategy_id: "wb_probe";
  cancelled: { order_uid: number; account_id: string; cancel_state: string }[];
  skipped: number;
}

/* §6.2 点测（Phase 2B：23 项，其中 17 项 selftest） */
export type ProbeId =
  | "sys.ping" | "sys.info" | "sys.dispatch_status"
  | "query_account" | "query_positions" | "query_debts" | "query_orders" | "query_trades"
  | "get_instrument_detail" | "get_market_data" | "quote_snapshot" | "reconcile"
  | "sys.logs" | "get_full_tick" | "etf_valuation" | "etf_info" | "sector_list" | "sector_stocks"
  | "divid_factors" | "trading_dates" | "bond_info" | "can_cancel_order" | "download_history";

export interface ProbeDef {
  id: ProbeId;
  label: string;
  scope: "agent" | "account" | "symbol";
  credit_only: boolean;
  needs_symbol: boolean;
  selftest: boolean;
  params_hint?: Record<string, unknown> | null;
}

export interface ProbeReq {
  probe: ProbeId;
  agent_id: string;
  account_id: string | null;
  symbol: string | null;
  params: Record<string, unknown> | null;
}

export interface ProbeResp {
  probe: ProbeId;
  status: "OK" | "FAIL" | "SKIP";
  agent_id: string;
  account_id: string | null;
  symbol: string | null;
  started_us: Us;
  latency_us: number;
  steps: { name: string; latency_us: number }[];
  summary: string;
  result: unknown | null;
  error: ApiError | null;
}

export interface KBar {
  t_ms: number;
  o_e4: E4;
  h_e4: E4;
  l_e4: E4;
  c_e4: E4;
  v: number;
  a_e4: E4 | null;
}

/* §6.3 受控挂撤单闭环 */
export type LoopBiz = "BUY" | "COLLATERAL_BUY" | "MARGIN_BUY";
export type GuardId =
  | "G_ACCOUNT_READY"
  | "G_NOT_SUSPENDED"
  | "G_LIMITS_KNOWN"
  | "G_QUOTE_FRESH"
  | "G_TICK_ALIGNED"
  | "G_PRICE_BAND"
  | "G_BELOW_BID";

export interface Guard {
  id: GuardId;
  ok: boolean;
  msg: string;
}

export interface PrefillResp {
  account_id: string;
  account_type: "STOCK" | "CREDIT";
  symbol: string;
  name: string | null;
  instrument_class: "MAIN" | "STAR" | "GEM" | "ETF" | "CB";
  lot_qty: number;
  biz: LoopBiz;
  biz_options: LoopBiz[];
  price_type: "LIMIT";
  price_e4: E4 | null /* 跌停+1tick */;
  alt_price_e4: E4 | null /* 买一−3% 备选 */;
  tick_e4: E4 | null;
  down_limit_e4: E4 | null;
  up_limit_e4: E4 | null;
  last_e4: E4 | null;
  bid1_e4: E4 | null;
  ask1_e4: E4 | null;
  quote_age_ms: number | null;
  guards: Guard[] /* 以 price_e4 评估 */;
  ok: boolean;
}

export interface LoopStartReq {
  account_id: string;
  symbol: string;
  biz: LoopBiz;
  qty: number /* 必须 == lot_qty */;
  price_e4: E4;
  auto_cancel: boolean;
  cancel_delay_ms: number /* 0..10000 */;
  confirm: string /* == account_id */;
}

export type StageId =
  | "PERSISTED"
  | "SUBMITTED"
  | "ACCEPTED"
  | "TAG_VERIFIED"
  | "CANCEL_SENT"
  | "CANCELLED";

export interface StageView {
  stage: StageId;
  status: "PENDING" | "DONE" | "FAILED" | "SKIPPED";
  at_us: Us | null;
  t_us: number | null /* at_us - t0_us */;
  dt_us: number | null /* 距上一 DONE */;
  implied: boolean;
  detail: string | null;
}

export interface TagCheck {
  broker_tag: string;
  echoed_remark: string | null;
  length_ok: boolean;
  checksum_ok: boolean;
  equal: boolean;
  broker_order_id: string | null;
  segments: { prefix: string; node_id: string; day: string; counter: string; check: string } /* 1+1+3+5+1 */;
}

/** 领域模型透传（omit_defaults）：前端按 Record 处理，缺省 ≡ null。 */
export type OrderSnapshot = Record<string, unknown> & {
  order_uid?: number;
  state?: string;
  filled_qty?: number;
  broker_order_id?: string | null;
  reject_code?: string | null;
  reject_msg?: string | null;
};

export interface LoopView {
  run_id: string;
  state: "RUNNING" | "PASSED" | "FAILED" | "ABORTED";
  account_id: string;
  agent_id: string;
  symbol: string;
  biz: LoopBiz;
  qty: number;
  price_e4: E4;
  auto_cancel: boolean;
  cancel_delay_ms: number;
  t0_us: Us;
  ended_us: Us | null;
  order_uid: number;
  client_order_id: string;
  broker_tag: string;
  stages: StageView[] /* 恒 6 个，按 StageId 顺序 */;
  tag_check: TagCheck | null;
  order: OrderSnapshot;
  error: ApiError | null;
}

/* §6.4 延时基准压测 */
export type BenchTarget =
  | "sys.ping"
  | "get_instrument_detail"
  | "get_market_data"
  | "query_account"
  | "query_positions"
  | "query_orders"
  | "query_trades"
  | "lvc_snapshot"
  | "l1_subscribe_300";

export interface BenchStartReq {
  target: BenchTarget;
  agent_id: string;
  account_id: string | null;
  symbol: string | null;
  warmup: number /* 0..50，默认 5 */;
  rounds: 20 | 50 | 100 | 200 | 500;
  interval_ms: number /* 0..1000，默认 0 */;
  sector?: string | null /* 仅 l1_subscribe_300：板块名，默认 沪深300 */;
  symbol_count?: number | null /* 仅 l1_subscribe_300：1..500，默认 300 */;
}

export interface BenchStats {
  n: number;
  min_us: number;
  avg_us: number;
  p50_us: number;
  p90_us: number;
  p95_us: number;
  p99_us: number;
  max_us: number;
  stddev_us: number;
  ops_per_s: number;
}

export interface HbPeak {
  gil_lag_p99_ms: number;
  disp_busy_ms: number;
  disp_q: number;
}

/** l1_subscribe_300 建链 / 负载 / 退订指标；null = 该阶段未到达。 */
export interface L1SubMetrics {
  quote_source_agent_id: string | null;
  sub_mode: string;
  sector_total: number /* QMT get_sector_stocks 原始成分数 */;
  valid_count: number /* 去重后合法沪深 A 股数（截取前） */;
  requested_count: number /* 本次解析出的标的数（订阅 / 预填 / 逐轮 get_full_tick 批量） */;
  subscribed_count: number /* 实际持有的上游订阅数（扣除 QMT 拒绝） */;
  newly_subscribed_count: number /* 本次新增上游订阅数（其余为已有订阅/linger 复用） */;
  subscribe_failed_count: number;
  sector_resolve_us: number | null;
  subscribe_us: number | null;
  prefill_us: number | null;
  lvc_covered_count: number;
  lvc_fresh_count: number;
  push_rows: number /* 正式阶段推送行数（含未变化首帧） */;
  push_updates: number /* 推进交易所时间戳的有效更新 */;
  push_symbols: number;
  push_per_s: number;
  push_window_us: number | null;
  unsubscribe_us: number | null;
  released_count: number /* 退订时立即上游释放的独占标的数 */;
  deferred_count: number /* 无可用行情源而延迟回收的独占标的数 */;
  prefill_error?: ApiError | null;
  teardown_error?: ApiError | null;
}

export interface BenchView {
  bench_id: string;
  state: "RUNNING" | "DONE" | "FAILED" | "ABORTED";
  target: BenchTarget;
  agent_id: string;
  account_id: string | null;
  symbol: string | null;
  warmup: number;
  rounds: number;
  interval_ms: number;
  started_us: Us;
  ended_us: Us | null;
  wall_us: number | null;
  samples_us: number[] /* 仅正式轮、按序 */;
  errors: { i: number; code: string; msg: string }[] /* ≤20 */;
  error_count: number;
  stats: BenchStats | null;
  hb_before: HbView | null;
  hb_after: HbView | null;
  hb_after_fresh: boolean;
  hb_peak: HbPeak | null;
  sector?: string | null;
  symbol_count?: number | null;
  l1?: L1SubMetrics | null;
}

/* ---- Issue #40 账户声明发现与映射审批（≡ web/views.py，Revision T-121S） ---- */

export type AccountType = "STOCK" | "CREDIT";
export type DiscoveryStatus = "PENDING" | "IGNORED" | "APPROVED";
export type EffectiveDiscoveryStatus =
  | "PENDING"
  | "IGNORED"
  | "CONFIGURED"
  | "APPROVED_PENDING_RESTART"
  | "APPROVED_ACTIVE";
export type LastRegisterState = "ACCEPTED" | "REJECTED_ACCOUNT_MISMATCH" | "NONE";
export type MappingSource = "CONFIG" | "APPROVED";
export type MappingState = "ACTIVE" | "REVOKED";

export interface MappingRefView {
  account_id: string;
  account_type: AccountType;
  source: MappingSource;
}

export interface DiscoveredAccountView {
  discovery_id: number;
  agent_id: string;
  provider: string;
  broker_account_mask: string;
  trust: "UNVERIFIED";
  reported_account_types: string[];
  present: boolean;
  stale: boolean;
  first_seen_us: Us;
  last_reported_us: Us;
  status: DiscoveryStatus;
  effective_status: EffectiveDiscoveryStatus;
  mapping: MappingRefView | null;
  type_report_mismatch: boolean;
  version: number;
  decided_by: string | null;
  decided_us: Us | null;
  decision_note: string | null;
}

export interface DiscoveryAgentView {
  agent_id: string;
  provider: string;
  connected: boolean;
  last_register: LastRegisterState;
  last_register_us: Us | null;
  missing: number;
  unexpected: number;
}

export interface DiscoveryListResp {
  agents: DiscoveryAgentView[];
  items: DiscoveredAccountView[];
  server_us: Us;
}

export interface AccountHistoryView {
  account_id: string;
  agent_id: string;
  account_type: AccountType;
  enabled: boolean;
}

export interface AuditView {
  id: number;
  ts_us: Us;
  actor: string;
  action: string;
  target: string | null;
  detail: Record<string, unknown> | null;
}

export interface DiscoveredAccountDetailResp {
  item: DiscoveredAccountView;
  broker_account_id: string;
  audit: AuditView[];
  history: AccountHistoryView[];
}

export interface ApproveDiscoveredReq {
  operator: string;
  expected_version: number;
  account_id: string;
  account_type: AccountType;
  confirm_account_type: AccountType;
  ack_type_mismatch?: boolean;
  direct_repay_symbol?: string;
  note?: string;
}

export interface DecisionReq {
  operator: string;
  expected_version: number;
  note?: string;
}

export interface ModifyMappingReq {
  operator: string;
  expected_version: number;
  account_type?: AccountType | null;
  confirm_account_type?: AccountType | null;
  ack_type_change?: boolean;
  direct_repay_symbol?: string | null;
  note?: string;
}

export interface RevokeMappingReq {
  operator: string;
  expected_version: number;
  reason: string;
}

export interface AccountMappingView {
  account_id: string;
  agent_id: string;
  provider: string;
  broker_account_mask: string;
  account_type: AccountType;
  direct_repay_symbol: string;
  source: MappingSource;
  overlay_redundant: boolean;
  state: MappingState | null;
  effective: boolean;
  pending_restart: boolean;
  readiness: Readiness | null;
  risk_configured: boolean;
  referenced_by_strategies: string[];
  version: number | null;
  discovery_id: number | null;
  created_by: string | null;
  created_us: Us | null;
  updated_by: string | null;
  updated_us: Us | null;
}

export interface AccountMappingsResp {
  items: AccountMappingView[];
}

export interface ApproveResp {
  mapping: AccountMappingView;
  item: DiscoveredAccountView;
  restart_required: true;
  agent_json_entry: Record<string, string>;
  next_steps: string[];
}

export interface AuditListResp {
  items: AuditView[];
}

export type BenchPhase = "SETUP" | "WARMUP" | "MEASURE" | "TEARDOWN";

export interface BenchProgress {
  bench_id: string;
  phase: BenchPhase;
  done: number;
  total: number;
  reset: boolean /* true: 客户端以 new_samples_us 整体替换缓冲 */;
  new_samples_us: number[];
  error_count: number;
}
