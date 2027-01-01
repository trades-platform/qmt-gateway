/* 实时视图的取数：按来源筛选、求和、合并耗时分布。 */

import type { HistogramView, MetricsResp, Origin, OriginParam } from "../../api/metrics";

export const ORIGINS: readonly { id: Origin; label: string; title: string }[] = [
  { id: "strategy", label: "策略", title: "策略发起的调用和下单" },
  { id: "web", label: "页面", title: "控制台页面发起的查询" },
  { id: "internal", label: "后台", title: "网关自己发起的对账、缓存刷新等" },
  { id: "diag", label: "探测", title: "Ping、点测、压测和测试单，不算真实调用" },
];

export const REAL_ORIGINS: readonly Origin[] = ["strategy", "web", "internal"];

export function isRealOnly(sel: readonly Origin[]): boolean {
  return sel.length === REAL_ORIGINS.length && !sel.includes("diag");
}

/** 点击来源按钮；至少保留一项。 */
export function toggleOrigin(sel: readonly Origin[], o: Origin): Origin[] {
  const next = ORIGINS.map((x) => x.id).filter((id) => (id === o ? !sel.includes(id) : sel.includes(id)));
  return next.length > 0 ? next : [...sel];
}

export function originParam(sel: readonly Origin[]): OriginParam {
  if (!sel.includes("diag")) return "real";
  return sel.length === 1 ? "diag" : "all";
}

/** 订单和策略调用只有这两种来源 */
export function hasOrderOrigin(sel: readonly Origin[]): boolean {
  return sel.includes("strategy") || sel.includes("diag");
}

/** 与后端 telemetry.py 一致：17 个区间上限，第 18 桶为超出；分位数所需的最少样本数。 */
const BUCKETS_US = [
  100, 250, 500, 1_000, 2_000, 5_000, 10_000, 25_000, 50_000, 100_000, 250_000, 500_000, 1_000_000, 2_000_000,
  5_000_000, 10_000_000, 30_000_000,
];
export const MIN_SAMPLES = { p50: 5, p95: 20, p99: 100 } as const;
const MAX_BOUND_US = 30_000_000;

export interface Latency {
  n: number;
  p50: number | null;
  p95: number | null;
  p99: number | null;
}

function quantile(buckets: readonly number[], n: number, pct: 50 | 95 | 99): number | null {
  if (n < MIN_SAMPLES[`p${pct}`]) return null;
  const rank = Math.ceil((n * pct) / 100);
  let seen = 0;
  for (let i = 0; i < buckets.length; i++) {
    seen += buckets[i]!;
    if (seen >= rank) return BUCKETS_US[i] ?? MAX_BOUND_US;
  }
  return null;
}

/** 分位数不能求平均：多条序列先把各桶相加，再取分位数。 */
export function mergeLatency(rows: readonly HistogramView[]): Latency {
  if (rows.length === 0) return { n: 0, p50: null, p95: null, p99: null };
  if (rows.length === 1) {
    const { n, p50, p95, p99 } = rows[0]!;
    return { n, p50, p95, p99 };
  }
  const buckets = new Array<number>(BUCKETS_US.length + 1).fill(0);
  for (const r of rows) r.buckets.forEach((c, i) => (buckets[i] = (buckets[i] ?? 0) + c));
  const n = buckets.reduce((a, b) => a + b, 0);
  return { n, p50: quantile(buckets, n, 50), p95: quantile(buckets, n, 95), p99: quantile(buckets, n, 99) };
}

type Where = Readonly<Record<string, string | readonly string[]>>;

/** 一份快照加上来源选择。没有 `origin` 标签的指标不筛选。 */
export class LiveData {
  constructor(
    readonly view: MetricsResp,
    private readonly sel: readonly Origin[],
  ) {}

  private match(labels: Record<string, string>, where: Where): boolean {
    const origin = labels["origin"];
    if (origin !== undefined && !(this.sel as readonly string[]).includes(origin)) return false;
    return Object.entries(where).every(([k, v]) =>
      typeof v === "string" ? labels[k] === v : v.includes(labels[k] ?? ""),
    );
  }

  private counters(name: string, where: Where) {
    return this.view.counters.filter((c) => c.name === name && this.match(c.labels, where));
  }

  /** 窗口内次数；接口省略的序列就是 0 */
  sum(name: string, where: Where = {}): number {
    return this.counters(name, where).reduce((a, c) => a + c.delta, 0);
  }

  /** 按一个标签分别求和，次数多的在前 */
  by(name: string, label: string, where: Where = {}): [string, number][] {
    const out = new Map<string, number>();
    for (const c of this.counters(name, where)) {
      const key = c.labels[label] ?? "";
      out.set(key, (out.get(key) ?? 0) + c.delta);
    }
    return [...out].filter(([, v]) => v > 0).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
  }

  latency(name: string, where: Where = {}): Latency {
    return mergeLatency(this.view.histograms.filter((h) => h.name === name && this.match(h.labels, where)));
  }

  /** 某个标签在窗口内出现过的取值 */
  labels(names: readonly string[], label: string): string[] {
    const rows = [...this.view.counters, ...this.view.histograms, ...this.view.gauges];
    const values = rows.filter((r) => names.includes(r.name) && this.match(r.labels, {})).map((r) => r.labels[label]);
    return [...new Set(values.filter((v): v is string => v !== undefined))].sort();
  }

  /** 瞬时值；没采到为 null，与 0 不同 */
  gauge(name: string, where: Where = {}): number | null {
    const rows = this.view.gauges.filter((g) => g.name === name && this.match(g.labels, where));
    return rows.length === 0 ? null : rows.reduce((a, g) => a + g.value, 0);
  }
}

/** 调用已发出但没有拿到正常结果。与后端摘要日志的 `err` 一致；被拒绝不算报错。 */
export const RPC_ERROR_OUTCOMES = ["error", "bad_payload", "abandoned", "offline", "busy", "not_sent"] as const;
export const RPC_REFUSED_OUTCOMES = ["negative", "partial"] as const;

export interface RpcRow {
  method: string;
  calls: number;
  timeout: number;
  error: number;
  refused: number;
  latency: Latency;
}

/** 下单、撤单始终在前，其余按次数 */
export function rpcRows(d: LiveData, agent: string): RpcRow[] {
  const first = ["place_order", "cancel_order"];
  const order = (m: string): number => (first.includes(m) ? first.indexOf(m) : first.length);
  return d
    .by("agent_rpc_total", "method", { agent })
    .map(([method, calls]) => ({
      method,
      calls,
      timeout: d.sum("agent_rpc_total", { agent, method, outcome: "timeout" }),
      error: d.sum("agent_rpc_total", { agent, method, outcome: RPC_ERROR_OUTCOMES }),
      refused: d.sum("agent_rpc_total", { agent, method, outcome: RPC_REFUSED_OUTCOMES }),
      latency: d.latency("agent_rpc_latency_us", { agent, method }),
    }))
    .sort((a, b) => order(a.method) - order(b.method));
}
