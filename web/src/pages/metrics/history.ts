/* 历史视图的取数：时间段 → 查询 → 只含交易时段的数据点。

   未采集、采集了但没有调用、样本太少是三回事：没有数据的点值为 null，绝不补 0。 */

import { ApiHttpError } from "../../api/client";
import {
  metricsApi,
  type GapView,
  type HistoryQuery,
  type HistoryResp,
  type HistoryStep,
  type Origin,
} from "../../api/metrics";

import { hasOrderOrigin, originParam, RPC_ERROR_OUTCOMES } from "./live";

const DAY_S = 86_400;
const CN_OFFSET_S = 28_800;
/** 与网关 `recon.trading_hours` 的默认值一致：含开盘集合竞价和盘后定价 */
const SESSIONS: readonly (readonly [number, number])[] = [
  [9.25 * 3600, 11.5 * 3600],
  [13 * 3600, 15.5 * 3600],
];
/** 数据按分钟落盘：最近两分钟还没写入，不算缺口 */
const COMMIT_LAG_S = 120;
export const STEP_S: Readonly<Record<HistoryStep, number>> = { "5m": 300, "30m": 1800, "1d": DAY_S };
/** 按当前指标数量估计，30 分钟一点最多查 9 天，不会超出接口的输出上限 */
const MAX_30M_SPAN_S = 9 * DAY_S;

export type RangeId = "today" | "yesterday" | "7d" | "30d" | "custom";

/** 某时刻所在的北京时间零点 */
export function cnDayStart(tS: number): number {
  return Math.floor((tS + CN_OFFSET_S) / DAY_S) * DAY_S - CN_OFFSET_S;
}

/** "YYYY-MM-DD" 或 "YYYY-MM-DDTHH:MM"（北京时间）→ UTC 秒 */
export function parseCn(text: string): number | null {
  const m = /^(\d{4})-(\d{2})-(\d{2})(?:T(\d{2}):(\d{2}))?/.exec(text);
  if (!m) return null;
  const [y, mo, d, h, mi] = m.slice(1).map((x) => Number(x ?? 0)) as [number, number, number, number, number];
  return Date.UTC(y, mo - 1, d, h, mi) / 1000 - CN_OFFSET_S;
}

export interface Plan {
  from: number;
  to: number;
  step: HistoryStep;
}

function dayPlan(day: number, now: number): Plan | null {
  const from = day + SESSIONS[0]![0];
  const to = Math.min(day + SESSIONS[SESSIONS.length - 1]![1], now);
  return to > from ? { from, to, step: "5m" } : null;
}

/** 一段时间用什么粒度查；没有可查的内容时返回 null。 */
export function planRange(
  range: RangeId,
  now: number,
  opts: { day?: string | null; from?: string | null; to?: string | null } = {},
): Plan | null {
  const today = cnDayStart(now);
  if (opts.day) {
    const day = parseCn(opts.day);
    return day === null ? null : dayPlan(day, now);
  }
  switch (range) {
    case "today":
      return dayPlan(today, now);
    case "yesterday":
      return dayPlan(today - DAY_S, now);
    case "7d":
      return { from: today - 6 * DAY_S, to: now, step: "30m" };
    case "30d":
      return { from: today - 29 * DAY_S, to: now, step: "1d" };
    case "custom": {
      const from = parseCn(opts.from ?? "");
      const to = Math.min(parseCn(opts.to ?? "") ?? 0, now);
      if (from === null || to <= from) return null;
      const span = to - from;
      return { from, to, step: span <= DAY_S ? "5m" : span <= MAX_30M_SPAN_S ? "30m" : "1d" };
    }
  }
}

/* ---------- 查询 ---------- */

export type MetricId = "orders" | "ack" | "bad" | "busy" | "rows" | "loop" | "unknown" | "repaired";

interface MetricSpec {
  name: string;
  groupBy?: readonly string[];
  labels?: Readonly<Record<string, string>>;
  /** 只统计这些结果 */
  outcomes?: readonly string[];
}

const SPECS: Readonly<Record<MetricId, MetricSpec>> = {
  orders: { name: "order_submit_total", groupBy: ["origin"] },
  // 只有策略和探测两种来源，`origin` 参数已能精确区分，可以让后端合并后再取分位数
  ack: { name: "order_broker_ack_latency_us", groupBy: [] },
  bad: { name: "agent_rpc_total", groupBy: ["origin", "outcome"], outcomes: ["timeout", ...RPC_ERROR_OUTCOMES] },
  busy: { name: "nb_busy_total", groupBy: ["origin"] },
  rows: { name: "quote_rows_total", groupBy: [] },
  loop: { name: "loop_lag_us", groupBy: [] },
  unknown: { name: "orders_unresolved", labels: { kind: "unknown" } },
  repaired: { name: "recon_repair_total", groupBy: ["origin"] },
};

interface Cell {
  /** 次数；耗时类为样本数 */
  n: number | null;
  p50: number | null;
  p95: number | null;
  p99: number | null;
}

interface Fetched {
  available: boolean;
  epoch: string | null;
  epochs: string[];
  points: { t: number; epoch: string | null; has: boolean; inexact: boolean; cell: Cell }[];
  gaps: GapView[];
  gapsTruncated: boolean;
  restarts: HistoryResp["restarts"];
  oldestUs: number | null;
}

const NO_CELL: Cell = { n: null, p50: null, p95: null, p99: null };

function reduce(resp: HistoryResp, spec: MetricSpec, sel: readonly Origin[]): Fetched {
  const series = resp.series.filter(({ labels }) => {
    const { origin, outcome } = labels;
    if (origin !== undefined && !(sel as readonly string[]).includes(origin)) return false;
    return spec.outcomes === undefined || spec.outcomes.includes(outcome ?? "");
  });
  const gauge = spec.labels !== undefined;
  const cellAt = (i: number): Cell => {
    if (gauge) {
      const peaks = series.map((s) => s.max?.[i] ?? null).filter((v): v is number => v !== null);
      return { ...NO_CELL, n: peaks.length > 0 ? peaks.reduce((a, b) => a + b, 0) : null };
    }
    const first = series[0];
    return {
      n: series.reduce((a, s) => a + ((s.delta ?? s.n)?.[i] ?? 0), 0),
      p50: first?.p50?.[i] ?? null,
      p95: first?.p95?.[i] ?? null,
      p99: first?.p99?.[i] ?? null,
    };
  };
  return {
    available: resp.available,
    epoch: resp.epoch,
    epochs: resp.epochs.map((e) => e.epoch),
    points: resp.t.map((t, i) => {
      const has = resp.quality[i] === "ok" || resp.quality[i] === "partial";
      return {
        t,
        epoch: has ? resp.epoch : null,
        has,
        // 时长是满的却仍标为不全：个别分钟的切分不准，数没有少，只可能记到了相邻的点
        inexact: resp.quality[i] === "partial" && (resp.covered_ms[i] ?? 0) >= resp.step_ms,
        cell: cellAt(i),
      };
    }),
    gaps: resp.gaps,
    gapsTruncated: resp.gaps_truncated,
    restarts: resp.restarts,
    oldestUs: resp.oldest_us,
  };
}

function concat(a: Fetched, b: Fetched): Fetched {
  return {
    available: a.available && b.available,
    epoch: b.epoch ?? a.epoch,
    epochs: [...new Set([...a.epochs, ...b.epochs])],
    points: [...a.points, ...b.points],
    gaps: [...a.gaps, ...b.gaps],
    gapsTruncated: a.gapsTruncated || b.gapsTruncated,
    restarts: [...a.restarts, ...b.restarts],
    oldestUs: a.oldestUs ?? b.oldestUs,
  };
}

/** 序列多、时间长时会超出后端一次能扫描的量：按整天对半拆开，逐段查完再拼接。 */
async function fetchRange(
  q: HistoryQuery,
  spec: MetricSpec,
  sel: readonly Origin[],
  signal: AbortSignal,
): Promise<Fetched> {
  try {
    return reduce(await metricsApi.history(q, signal), spec, sel);
  } catch (e) {
    const tooBig = e instanceof ApiHttpError && (e.data as { reason?: string } | null)?.reason === "scan";
    const mid = cnDayStart(Math.floor((q.from + q.to) / 2));
    if (!tooBig || mid <= q.from) throw e;
    const first = await fetchRange({ ...q, to: mid }, spec, sel, signal);
    return concat(first, await fetchRange({ ...q, from: mid }, spec, sel, signal));
  }
}

async function fetchMetric(
  id: MetricId,
  plan: Plan,
  sel: readonly Origin[],
  signal: AbortSignal,
): Promise<Fetched> {
  const spec = SPECS[id];
  const q: HistoryQuery = { ...plan, name: spec.name, origin: originParam(sel), groupBy: spec.groupBy, labels: spec.labels };
  const main = await fetchRange(q, spec, sel, signal);
  // 主库恢复备份后会换代次，接口一次只给一个代次：其余的各查一次，填进空着的点
  for (const epoch of main.epochs) {
    if (epoch === main.epoch) continue;
    const other = await fetchRange({ ...q, epoch }, spec, sel, signal);
    main.points = main.points.map((p, i) => (p.has ? p : (other.points[i] ?? p)));
  }
  return main;
}

/* ---------- 数据点 ---------- */

export type PointState = "ok" | "partial" | "gap" | "before";

export interface HistoryPoint {
  /** 起始时刻，UTC 秒 */
  t: number;
  state: PointState;
  /** 与前一点不同表示中间恢复过数据库，不连线 */
  epoch: string | null;
  values: Partial<Record<MetricId, Cell>>;
  /** 耗时按更粗的粒度合并时，所在时段的起点 */
  ackT?: number;
  /** 应采集与实际采集的秒数 */
  expectedS: number;
  coveredS: number;
}

export interface RestartMark {
  ts: number;
  /** 横轴位置，以点为单位 */
  pos: number;
  epochChanged: boolean;
}

export interface GapItem {
  from: number;
  to: number;
  missingS: number;
  reason: GapView["reason"];
}

export interface HistoryModel {
  available: boolean;
  step: HistoryStep;
  /** 耗时图的粒度 */
  ackStep: HistoryStep;
  points: HistoryPoint[];
  restarts: RestartMark[];
  gaps: GapItem[];
  gapsTruncated: boolean;
  /** 交易时段里的采集比例；监控启用之前不计 */
  coverage: number | null;
  failed: Partial<Record<MetricId, unknown>>;
  /** 合计只含这一代次 */
  epoch: string | null;
}

type Span = readonly [number, number];

function overlap(a: Span, b: Span): number {
  return Math.max(0, Math.min(a[1], b[1]) - Math.max(a[0], b[0]));
}

/** [from, to) 内的交易时段；周末除外，节假日无从判断 */
export function sessionSpans(from: number, to: number): Span[] {
  const out: Span[] = [];
  for (let day = cnDayStart(from); day < to; day += DAY_S) {
    const weekday = (Math.round((day + CN_OFFSET_S) / DAY_S) + 4) % 7; // 1970-01-01 是周四
    if (weekday === 0 || weekday === 6) continue;
    for (const [a, b] of SESSIONS) {
      const lo = Math.max(from, day + a);
      const hi = Math.min(to, day + b);
      if (hi > lo) out.push([lo, hi]);
    }
  }
  return out;
}

export function buildModel(
  plan: Plan,
  now: number,
  base: Fetched,
  cols: Partial<Record<MetricId, Fetched>>,
  failed: HistoryModel["failed"],
  ackStep: HistoryStep = plan.step,
): HistoryModel {
  const stepS = STEP_S[plan.step];
  const spans = sessionSpans(plan.from, Math.min(plan.to, now - COMMIT_LAG_S));
  const gapSpans = base.gaps.map((g) => ({ span: [g.from_us / 1e6, g.to_us / 1e6] as const, reason: g.reason }));
  const at = new Map<MetricId, Map<number, Cell>>();
  for (const [id, f] of Object.entries(cols) as [MetricId, Fetched][]) {
    at.set(id, new Map(f.points.map((p) => [p.t, p.cell])));
  }

  const points: HistoryPoint[] = [];
  for (const p of base.points) {
    const mine = spans.map(([a, b]) => [Math.max(a, p.t), Math.min(b, p.t + stepS)] as const).filter(([a, b]) => b > a);
    const sessionS = mine.reduce((s, [a, b]) => s + b - a, 0);
    if (sessionS === 0) continue;
    let before = 0;
    let missing = 0;
    for (const { span, reason } of gapSpans) {
      const s = mine.reduce((acc, m) => acc + overlap(m, span), 0);
      if (reason === "before_retention") before += s;
      // 别的代次有数据的时段：整点由那个代次补上；同一点里混着两个代次时，只有其中一个的数
      else if (reason !== "other_epoch" || p.epoch === base.epoch) missing += s;
    }
    const expectedS = Math.max(0, sessionS - before);
    const state: PointState = !p.has
      ? before > sessionS / 2
        ? "before"
        : "gap"
      : missing > 0 || before > 0 || (p.inexact && plan.step !== "1d")
        ? "partial"
        : "ok";
    const ackT = ackStep === plan.step ? p.t : cnDayStart(p.t) + Math.floor((p.t - cnDayStart(p.t)) / STEP_S[ackStep]) * STEP_S[ackStep];
    const values: HistoryPoint["values"] = {};
    if (p.has) {
      // 没采集的点不给值；半小时粒度的耗时也不能借旁边的数据跨过缺口
      for (const [id, cells] of at) {
        const cell = cells.get(id === "ack" ? ackT : p.t);
        if (cell) values[id] = cell;
      }
    }
    points.push({
      t: p.t,
      state,
      epoch: p.epoch,
      values,
      ackT,
      expectedS,
      coveredS: p.has ? Math.max(0, expectedS - missing) : 0,
    });
  }

  const restarts: RestartMark[] = [];
  for (const r of base.restarts) {
    if (r.prev_boot === null) continue; // 第一次启用，不是重启
    const ts = r.ts_us / 1e6;
    const i = points.findIndex((p) => p.t + stepS > ts);
    // 收盘后的重启画在下一个交易时段的开头
    if (i >= 0) restarts.push({ ts, pos: i + Math.max(0, (ts - points[i]!.t) / stepS), epochChanged: r.epoch_changed });
  }

  const gaps: GapItem[] = [];
  for (const { span, reason } of gapSpans) {
    if (reason === "other_epoch") continue;
    const hit = spans.filter((s) => overlap(s, span) >= 1);
    if (hit.length === 0) continue;
    gaps.push({
      from: Math.max(span[0], hit[0]![0]),
      // 启用监控的时刻如实显示，其余只列交易时段内的部分
      to: reason === "before_retention" ? span[1] : Math.min(span[1], hit[hit.length - 1]![1]),
      missingS: hit.reduce((a, s) => a + overlap(s, span), 0),
      reason,
    });
  }

  const expected = points.reduce((a, p) => a + p.expectedS, 0);
  return {
    available: base.available,
    step: plan.step,
    ackStep,
    points,
    restarts,
    gaps,
    gapsTruncated: base.gapsTruncated,
    coverage: expected > 0 ? points.reduce((a, p) => a + p.coveredS, 0) / expected : null,
    failed,
    epoch: base.epoch,
  };
}

/** 后端同一时刻只执行一个查询，最多再排 8 个：限制并发，给别的页面留位置 */
const CONCURRENCY = 3;

const CHART_METRICS: readonly MetricId[] = ["loop", "orders", "ack", "bad", "busy", "rows", "unknown"];
const DAY_METRICS: readonly MetricId[] = ["loop", "orders", "ack", "bad", "busy", "unknown", "repaired"];

async function loadModel(
  plan: Plan,
  now: number,
  sel: readonly Origin[],
  metrics: readonly MetricId[],
  signal: AbortSignal,
): Promise<HistoryModel> {
  // 5 分钟只有几笔委托，算不出 p95：柜台确认耗时按半小时合并
  const ackStep: HistoryStep = plan.step === "5m" ? "30m" : plan.step;
  const cols: Partial<Record<MetricId, Fetched>> = {};
  const failed: HistoryModel["failed"] = {};
  const queue = metrics.filter((id) => id !== "ack" || hasOrderOrigin(sel));
  await Promise.all(
    Array.from({ length: CONCURRENCY }, async () => {
      for (let id = queue.shift(); id !== undefined; id = queue.shift()) {
        try {
          cols[id] = await fetchMetric(id, id === "ack" ? { ...plan, step: ackStep } : plan, sel, signal);
        } catch (e) {
          failed[id] = e;
        }
      }
    }),
  );
  // 缺口和重启对所有指标都一样，取任何一个同粒度的结果
  const base = metrics.map((id) => (id === "ack" && ackStep !== plan.step ? undefined : cols[id])).find(Boolean);
  if (!base) throw Object.values(failed)[0];
  return buildModel(plan, now, base, cols, failed, ackStep);
}

export interface HistoryData {
  chart: HistoryModel;
  /** 近 7 天、近 30 天的按天明细，新的在前 */
  days: HistoryPoint[] | null;
}

export async function loadHistory(
  plan: Plan,
  now: number,
  sel: readonly Origin[],
  withDays: boolean,
  signal: AbortSignal,
): Promise<HistoryData> {
  const byDay = plan.step === "1d";
  const chart = await loadModel(plan, now, sel, byDay ? [...CHART_METRICS, "repaired"] : CHART_METRICS, signal);
  if (!withDays) return { chart, days: null };
  const daily = byDay ? chart : await loadModel({ ...plan, step: "1d" }, now, sel, DAY_METRICS, signal);
  return { chart, days: daily.points.filter((p) => p.state !== "before").reverse() };
}
