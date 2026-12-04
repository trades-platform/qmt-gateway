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
  transport: "tcp" | "zmq+tcp" | "npipe" | null;
  dispatch_mode: "resident" | "bridge" | "direct" | null;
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
  | "lvc_snapshot";

export interface BenchStartReq {
  target: BenchTarget;
  agent_id: string;
  account_id: string | null;
  symbol: string | null;
  warmup: number /* 0..50，默认 5 */;
  rounds: 20 | 50 | 100 | 200 | 500;
  interval_ms: number /* 0..1000，默认 0 */;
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
}

export interface BenchProgress {
  bench_id: string;
  phase: "WARMUP" | "MEASURE";
  done: number;
  total: number;
  reset: boolean /* true: 客户端以 new_samples_us 整体替换缓冲 */;
  new_samples_us: number[];
  error_count: number;
}
