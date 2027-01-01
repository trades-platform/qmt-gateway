/* 调用监控：实时指标与 30 天历史（只读）。 */

import { request } from "./client";

export type Origin = "strategy" | "web" | "internal" | "diag";
export type MetricsWindow = "1m" | "5m" | "15m" | "day";
/** 后端只区分真实与探测；更细的来源由页面按 `origin` 标签筛选 */
export type OriginParam = "real" | "diag" | "all";
export type HistoryStep = "5m" | "30m" | "1d";

export interface CounterView {
  name: string;
  labels: Record<string, string>;
  total: number;
  delta: number;
}

export interface GaugeView {
  name: string;
  labels: Record<string, string>;
  value: number;
  max: number | null;
}

export interface HistogramView {
  name: string;
  labels: Record<string, string>;
  n: number;
  sum_us: number;
  /** 所在区间的上限；样本不足为 null */
  p50: number | null;
  p95: number | null;
  p99: number | null;
  max_le: number | null;
  over: boolean;
  buckets: number[];
}

export interface UnknownGroup {
  account: string;
  strategy: string;
  origin: string;
  count: number;
  oldest_age_ms: number;
  escalated_from_timeout: number;
}

export interface UnconfirmedGroup {
  account: string;
  strategy: string;
  origin: string;
  no_evidence: number;
  over_threshold: number;
  pending_sysid: number;
  oldest_age_ms: number;
  inherited: number;
}

/** 当前有没有异常订单。`available` 为 false 时各计数为 null，不代表没有异常。 */
export interface AttentionView {
  as_of_us: number | null;
  available: boolean;
  unknown: {
    count: number | null;
    oldest_age_ms: number | null;
    groups: UnknownGroup[];
    groups_truncated: boolean;
  };
  unconfirmed: {
    /** 0 = 告警关闭 */
    threshold_ms: number;
    no_evidence: number | null;
    over_threshold: number | null;
    oldest_no_evidence_ms: number | null;
    pending_sysid: number | null;
    oldest_pending_sysid_ms: number | null;
    inherited: number | null;
    groups: UnconfirmedGroup[];
    groups_truncated: boolean;
  };
}

export interface MetricsStoreView {
  state: string;
  reason: string | null;
  last_ok_us: number | null;
  pending: number;
  dropped_batches: number;
  failed_batches: number;
  skipped_batches: number;
  oldest_us: number | null;
  live_bytes: number | null;
  max_bytes: number;
  retention_days: number;
}

/** `only=attention` 的响应 */
export interface AttentionResp {
  server_us: number;
  started_us: number;
  attention: AttentionView;
  store: MetricsStoreView;
}

export interface MetricsResp extends AttentionResp {
  window: MetricsWindow;
  window_ms: number;
  covered_ms: number;
  uncovered_ms: number;
  partial: boolean;
  partial_reasons: string[];
  origin: OriginParam;
  /** 账户键 → 账户别名 */
  accounts: Record<string, string>;
  counters: CounterView[];
  gauges: GaugeView[];
  histograms: HistogramView[];
  dropped_series: number;
}

export type Quality = "ok" | "partial" | "gap" | "other_epoch";

export interface HistorySeries {
  labels: Record<string, string>;
  delta?: (number | null)[];
  max?: (number | null)[];
  n?: (number | null)[];
  p50?: (number | null)[];
  p95?: (number | null)[];
  p99?: (number | null)[];
}

export interface GapView {
  from_us: number;
  to_us: number;
  reason: "downtime" | "lost_batch" | "other_epoch" | "before_retention" | "not_yet_committed";
}

export interface RestartView {
  ts_us: number;
  /** 库里的第一次启动为 null */
  prev_boot: number | null;
  epoch_changed: boolean;
}

export interface HistoryResp {
  available: boolean;
  step_ms: number;
  epoch: string | null;
  epochs: { epoch: string }[];
  t: number[];
  covered_ms: number[];
  quality: Quality[];
  restarts: RestartView[];
  gaps: GapView[];
  gaps_truncated: boolean;
  series: HistorySeries[];
  oldest_us: number | null;
}

export interface HistoryQuery {
  name: string;
  /** UTC 秒，半开区间 */
  from: number;
  to: number;
  step: HistoryStep;
  origin?: OriginParam;
  epoch?: string;
  /** 空数组 = 合并成一条；省略 = 不合并 */
  groupBy?: readonly string[];
  labels?: Readonly<Record<string, string>>;
}

/** 查询会排队，后端最长 15 秒返回 */
const HISTORY_TIMEOUT_MS = 20_000;
const LIVE_TIMEOUT_MS = 8_000;

export const metricsApi = {
  live: (window: MetricsWindow, origin: OriginParam): Promise<MetricsResp> =>
    request<MetricsResp>(
      "GET",
      `/metrics?window=${window}&origin=${origin}`,
      undefined,
      AbortSignal.timeout(LIVE_TIMEOUT_MS),
    ).then((r) => r.data),

  attention: (): Promise<AttentionResp> =>
    request<AttentionResp>("GET", "/metrics?only=attention", undefined, AbortSignal.timeout(LIVE_TIMEOUT_MS)).then(
      (r) => r.data,
    ),

  history: (q: HistoryQuery, signal?: AbortSignal): Promise<HistoryResp> => {
    const params = new URLSearchParams({ name: q.name, from: String(q.from), to: String(q.to), step: q.step });
    if (q.origin) params.set("origin", q.origin);
    if (q.epoch) params.set("epoch", q.epoch);
    if (q.groupBy) params.set("group_by", q.groupBy.join(","));
    for (const [k, v] of Object.entries(q.labels ?? {})) params.set(`l.${k}`, v);
    const timeout = AbortSignal.timeout(HISTORY_TIMEOUT_MS);
    return request<HistoryResp>(
      "GET",
      `/metrics/history?${params}`,
      undefined,
      signal ? AbortSignal.any([signal, timeout]) : timeout,
    ).then((r) => r.data);
  },
};
