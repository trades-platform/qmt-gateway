/* 历史回看的纯函数：网址参数、请求区间、断线、累计金额和说明文字。金额与比率全程为整数。 */

import type {
  HistoryBreak,
  HistoryBucket,
  HistoryPeriod,
  HistoryResp,
  PerfBasis,
  PerfLive,
  PerfWindow,
  PerfWindowKey,
} from "../../../api/strategies";
import { fmtDate8, fmtPpm, fmtSignedE4 } from "../../../lib/format";
import { rangeStart } from "../detail/pnlSeries";
import { ratioText, sinceText } from "../perf";
import { fmtPnlDay, reasonCodeText } from "../pnl";

/* ---------- 网址参数 ---------- */

export interface ReturnsParams {
  period: HistoryPeriod;
  /** 只用于日周期；月、年总是全部历史 */
  range: PerfWindowKey;
  /** 下钻产生，成对出现，优先于 `range` */
  drill: { from: string; to: string } | null;
  basis: PerfBasis | "mixed" | null;
  account: string | null;
  chart: "rate" | "amount";
}

const DEFAULTS = { period: "day", range: "90d", chart: "rate" } as const;

function oneOf<T extends string>(raw: string | null, allowed: readonly T[]): T | null {
  return allowed.find((v) => v === raw) ?? null;
}

function isDay(raw: string | null): raw is string {
  if (raw === null || !/^\d{8}$/.test(raw)) return false;
  const iso = fmtDate8(raw);
  const ms = Date.parse(`${iso}T00:00:00Z`);
  return !Number.isNaN(ms) && new Date(ms).toISOString().startsWith(iso);
}

/** 非法值按默认处理。 */
export function parseParams(q: URLSearchParams): ReturnsParams {
  const [from, to] = [q.get("from"), q.get("to")];
  return {
    period: oneOf(q.get("period"), ["day", "month", "year"]) ?? DEFAULTS.period,
    range: oneOf(q.get("range"), ["30d", "90d", "ytd", "1y", "all"]) ?? DEFAULTS.range,
    drill: isDay(from) && isDay(to) && from <= to ? { from, to } : null,
    basis: oneOf(q.get("basis"), ["cash", "credit_limit", "mixed"]),
    account: q.get("account") || null,
    chart: oneOf(q.get("chart"), ["rate", "amount"]) ?? DEFAULTS.chart,
  };
}

export type ParamsPatch = Partial<Record<"period" | "range" | "from" | "to" | "basis" | "account" | "chart", string | null>>;

/** 在当前参数上修改，页面自己的参数（如 `tab`、`group`）原样保留；等于默认值的不写进网址。 */
export function patchParams(prev: URLSearchParams, patch: ParamsPatch): URLSearchParams {
  const next = new URLSearchParams(prev);
  for (const [k, v] of Object.entries(patch)) {
    if (!v || (DEFAULTS as Record<string, string>)[k] === v) next.delete(k);
    else next.set(k, v);
  }
  return next;
}

/** 点月份看当月每日，点年份看当年每月。末日用自然月、年的最后一天，晚于今天时由服务端封顶。 */
export function drillPatch(key: string): ParamsPatch {
  if (key.length === 4) return { period: "month", from: `${key}0101`, to: `${key}1231` };
  const last = new Date(Date.UTC(Number(key.slice(0, 4)), Number(key.slice(4, 6)), 0)).getUTCDate();
  return { period: "day", from: `${key}01`, to: `${key}${last}` };
}

/** 清除下钻，回到上一级周期。 */
export function undrillPatch(p: ReturnsParams): ParamsPatch {
  return { period: p.period === "day" ? "month" : "year", from: null, to: null };
}

export function drillLabel({ from, to }: { from: string; to: string }): string {
  for (const key of [from.slice(0, 4), from.slice(0, 6)]) {
    const d = drillPatch(key);
    if (d.from === from && d.to === to) return key.length === 4 ? `${key} 年` : bucketLabel(key);
  }
  return `${fmtDate8(from)} 至 ${fmtDate8(to)}`;
}

export function bucketLabel(key: string): string {
  return key.length === 8 ? fmtDate8(key) : key.length === 6 ? `${key.slice(0, 4)}-${key.slice(4)}` : key;
}

/**
 * 历史接口的 `from`，总是显式给出：日周期省略时服务端只取最近 366 天，不是全部。
 * `today` 取自业绩响应，没有时用本机的北京日期。
 */
export function requestFrom(p: ReturnsParams, today: string | null): string {
  if (p.drill) return p.drill.from;
  return p.period !== "day" || p.range === "all" ? "all" : auditFrom(p, today);
}

/** 本金进出接口的 `from`，与回看同一起点，但不接受 all。 */
export function auditFrom(p: ReturnsParams, today: string | null): string {
  if (p.drill) return p.drill.from;
  const now = today ? Date.parse(`${fmtDate8(today)}T00:00:00+08:00`) : Date.now();
  return rangeStart(p.period === "day" ? p.range : "all", now);
}

/* ---------- 断线 ---------- */

export interface LineShape {
  /** 从这些点到下一个有值点不连线 */
  cut: ReadonlySet<number>;
  /** 两侧都没有连线，只能画成圆点 */
  dots: number[];
}

/**
 * 断点日之前的最后一个有值点设为透明，正好断开它后面那一段；中间插空白点断不开。
 * `joinsLive`：最后一个点后面还接着盘中虚线，不算孤立。
 */
export function lineShape(
  values: readonly (number | null)[],
  breakAt: readonly number[],
  joinsLive = false,
): LineShape {
  const cut = new Set<number>();
  for (const at of breakAt) {
    for (let i = at - 1; i >= 0; i -= 1) {
      if (values[i] === null) continue;
      cut.add(i);
      break;
    }
  }
  const filled = values.flatMap((v, i) => (v === null ? [] : [i]));
  const dots = filled.filter((i, n) => {
    const left = n > 0 && !cut.has(filled[n - 1]!);
    const right = n < filled.length - 1 ? !cut.has(i) : joinsLive;
    return !left && !right;
  });
  return { cut, dots };
}

export interface RateLine extends LineShape {
  values: (number | null)[];
  /** 今日的值；为空时不画 */
  live: number | null;
  /** 今日用虚线接到最后一个收盘点，否则只画圆点 */
  dashed: boolean;
}

/** 日图的净值线和回撤线。净值只在重新起算处断开，回撤在跨缺价日处也断开。 */
export function rateLines(
  buckets: readonly HistoryBucket[],
  breaks: readonly HistoryBreak[],
  live: PerfLive | null,
): { nav: RateLine; drawdown: RateLine } {
  const at = new Map(buckets.map((b, i) => [b.key, i]));
  const days = (kinds: readonly HistoryBreak["kind"][]): number[] =>
    breaks.flatMap((b) => (kinds.includes(b.kind) ? (at.get(b.day) ?? []) : []));
  const last = buckets.at(-1);
  // 亏尽后当日再注资时净值是 0，连线会画出从 0 到 1 的假涨幅
  const joins = live?.kind === "sample" && (last?.nav_e6 ?? 0) > 0;
  const line = (field: "nav_e6" | "drawdown_ppm", breakAt: number[]): RateLine => {
    const values = buckets.map((b) => b[field]);
    const now = live?.[field] ?? null;
    const dashed = joins && now !== null && (last?.[field] ?? null) !== null;
    return { values, live: now, dashed, ...lineShape(values, breakAt, dashed) };
  };
  return { nav: line("nav_e6", days(["segment"])), drawdown: line("drawdown_ppm", days(["segment", "bridge"])) };
}

/** 中间算不出的一段不连线，否则等于插值。 */
export function gapIndexes(values: readonly (number | null)[]): number[] {
  return values.flatMap((v, i) => (v === null ? [i] : []));
}

/* ---------- 累计金额 ---------- */

/** 正向起点：第一个非缺价桶的桶末累计；不能确定时为 null，交给反向推算。 */
function forwardStart(
  buckets: readonly HistoryBucket[],
  range: PerfWindow | null,
  start: HistoryResp["series_start"],
): { i: number; cum: number } | null {
  // 混合口径没有区间统计，从第一个有金额的桶开始加
  const i = buckets.findIndex((b) => (range === null ? b.pnl_e4 !== null : b.to_day !== null));
  const b = buckets[i];
  if (!b) return null;
  if (b.pnl_e4 !== null) return { i, cum: b.pnl_e4 };
  if (range === null || start === null || b.to_day !== range.pnl_from) return null;
  // pnl_from 也可能是虚拟零点所在的起点日，那天的收益本身要计入，不能记 0
  const anchorIsPoint =
    start.kind === "rebased" || range.pnl_from !== start.day || (range.end_anchored && !range.pnl_complete);
  return anchorIsPoint ? { i, cum: 0 } : null;
}

/**
 * 每个桶末的累计收益；接口不返回，用整数推出。推不出的为 null，不插值。
 * `complete`：已取到最早一页，只有这时才能从前往后推（混合口径除外）。
 */
export function cumulative(
  buckets: readonly HistoryBucket[],
  range: PerfWindow | null,
  start: HistoryResp["series_start"],
  complete: boolean,
): (number | null)[] {
  const out: (number | null)[] = buckets.map(() => null);
  const from = complete || range === null ? forwardStart(buckets, range, start) : null;
  if (from) {
    let { i, cum } = from;
    out[i] = cum;
    for (i += 1; i < buckets.length; i += 1) {
      const pnl = buckets[i]!.pnl_e4;
      if (pnl === null) break;
      cum += pnl;
      out[i] = cum;
    }
  }
  if (range !== null && range.pnl_e4 !== null && range.to_day !== null) {
    let cum = range.pnl_e4;
    for (let i = buckets.findIndex((b) => b.to_day === range.to_day); i >= 0; i -= 1) {
      const b = buckets[i]!;
      if (b.to_day === null) break;
      out[i] = cum;
      if (b.pnl_e4 === null) break;
      cum -= b.pnl_e4;
    }
  }
  return out;
}

/* ---------- 文字 ---------- */

const signedPpm = (v: number): string => ratioText(v).text;

export function breakText(b: HistoryBreak, ref: string | null): string {
  const day = fmtPnlDay(b.day, ref);
  if (b.kind === "bridge") {
    const span = [
      b.span_pnl_e4 !== null && `${fmtSignedE4(b.span_pnl_e4)} 元`,
      b.span_return_ppm !== null && signedPpm(b.span_return_ppm),
    ].filter(Boolean);
    const total = span.length > 0 ? `，这段共 ${span.join("，")}` : "";
    return `${day} 前缺 ${b.missing_days} 个收盘价${total}；回撤重新计算`;
  }
  const why: Record<string, string> = {
    gap: " 缺价且有资金进出",
    calendar_unknown: " 前有交易日历未确认",
    wiped_out: " 亏尽后再次注资",
  };
  return `${day}${why[b.reason] ?? ` ${reasonCodeText(b.reason)}`}，净值从 1 重新计算`;
}

/** 金额与收益率方向相反；两者都要大到显示得出来。 */
function oppositeSigns(pnl: number | null, ppm: number | null): boolean {
  return pnl !== null && ppm !== null && Math.abs(pnl) >= 50 && Math.abs(ppm) >= 50 && pnl > 0 !== ppm > 0;
}

/** 明细「说明」列，按重要性排序；表格只显示前两条，其余放悬停。 */
export function bucketNotes(
  b: HistoryBucket,
  period: HistoryPeriod,
  bridge: Extract<HistoryBreak, { kind: "bridge" }> | undefined,
  ref: string | null,
): string[] {
  const notes: (string | false)[] = [];
  const mixed = b.reasons.includes("mixed_basis");
  const reason = b.reasons.find((r) => r !== "mixed_basis") ?? null;
  if (bridge) {
    const span = [
      bridge.span_pnl_e4 !== null && `${fmtSignedE4(bridge.span_pnl_e4)} 元`,
      bridge.span_return_ppm !== null && signedPpm(bridge.span_return_ppm),
    ].filter(Boolean);
    notes.push(
      `${fmtPnlDay(bridge.from_day, ref)} 收盘至今日跨 ${bridge.missing_days} 个缺价日，共 ${span.join("，") || "—"}`,
    );
  } else if (mixed ? b.pnl_e4 === null : b.return_ppm === null) {
    const text = reasonCodeText(reason);
    notes.push(b.pnl_e4 !== null ? `收益率：${text}` : text);
  }
  if (period !== "day" && b.max_drawdown_ppm === null && b.return_ppm !== null) {
    notes.push("含跨缺价日，期内回撤无法计算");
  }
  if (!b.ended) {
    notes.push(b.to_day !== null && `至 ${fmtPnlDay(b.to_day, ref)} 收盘`);
  } else {
    const from = b.effective_from ?? b.from_day;
    if (b.partial && from) notes.push(sinceText(from, b.from_kind === "close", ref));
    if (!b.finalized) notes.push("待日终确认");
  }
  if (b.flags.includes("flow_pairing_mismatch")) notes.push("划转记录不匹配");
  if (oppositeSigns(b.pnl_e4, b.return_ppm)) notes.push("期间资金规模变化");
  return notes.filter((n): n is string => Boolean(n));
}

/** 上涨日占比，保留 1 位小数；不叫胜率，以免当成按笔胜率。 */
export function upShare(w: PerfWindow): string | null {
  const days = w.up_days + w.flat_days + w.down_days;
  return days === 0 ? null : `${(Math.round((w.up_days * 1000) / days) / 10).toFixed(1)}%`;
}

/** 图表的读屏说明。 */
export function chartSummary(w: PerfWindow | null, buckets: readonly HistoryBucket[]): string {
  const span = `${bucketLabel(buckets[0]?.key ?? "")} 至 ${bucketLabel(buckets.at(-1)?.key ?? "")}`;
  const parts = [
    w?.return_ppm != null && `收益率 ${signedPpm(w.return_ppm)}`,
    w?.max_drawdown_ppm != null && `最大回撤 ${fmtPpm(w.max_drawdown_ppm)}`,
  ].filter(Boolean);
  return [span, ...parts].join("，");
}
