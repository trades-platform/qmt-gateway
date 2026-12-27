/* 收益页签的数据整理：日期范围、每日序列、分月汇总。金额全程为 e4 整数。 */

import type { StrategyPnlDailyResp } from "../../../api/strategies";

export type PnlRange = "30d" | "90d" | "ytd" | "all";

const DAY_MS = 86_400_000;

function cnDay(ms: number): string {
  return new Date(ms + 8 * 3_600_000).toISOString().slice(0, 10).replaceAll("-", "");
}

/** 范围的起始日（北京时间，YYYYMMDD）；天数按自然日计，含今天。 */
export function rangeStart(range: PnlRange, nowMs: number): string {
  if (range === "30d") return cnDay(nowMs - 29 * DAY_MS);
  if (range === "90d") return cnDay(nowMs - 89 * DAY_MS);
  // 省略 from 时接口只返回近一年，所以「全部」要给一个足够早的日期
  return range === "ytd" ? `${cnDay(nowMs).slice(0, 4)}0101` : "19900101";
}

export interface PnlPoint {
  day: string;
  pnl_e4: number | null;
  cum_e4: number | null;
  estimated: boolean;
  /** 当日还没有日终数据，取自实时汇总 */
  live: boolean;
}

/** 已收盘的各日，加上还没有日终数据的今日。 */
export function dailyPoints(resp: StrategyPnlDailyResp): PnlPoint[] {
  const points = resp.rows.map(
    (r): PnlPoint => ({
      day: r.trading_day,
      pnl_e4: r.pnl_e4,
      cum_e4: r.cum_pnl_e4,
      estimated: r.quality === "EST",
      live: false,
    }),
  );
  const { as_of_day: day, today_e4, total_e4, estimated } = resp.summary;
  const last = points[points.length - 1]?.day ?? "";
  if (day !== null && day > last && day >= resp.from && day <= resp.to && today_e4 !== null && total_e4 !== null) {
    points.push({
      day,
      pnl_e4: today_e4,
      cum_e4: total_e4,
      estimated: estimated.includes("today") || estimated.includes("total"),
      live: true,
    });
  }
  return points;
}

export interface PnlSum {
  /** 首日或末日缺数时为 null，不给残缺的合计 */
  pnl_e4: number | null;
  days: number;
  /** 没有当日收益的天数 */
  missing: number;
  estimated: boolean;
}

/** 合计 = 末日累计 − 首日累计 + 首日收益；中间缺几天不影响结果。 */
export function sumPnl(points: readonly PnlPoint[]): PnlSum {
  const first = points[0];
  const last = points[points.length - 1];
  const known = first && last && first.pnl_e4 !== null && first.cum_e4 !== null && last.cum_e4 !== null;
  return {
    pnl_e4: known ? last.cum_e4! - first.cum_e4! + first.pnl_e4! : null,
    days: points.length,
    missing: points.filter((p) => p.pnl_e4 === null).length,
    estimated: points.some((p) => p.estimated),
  };
}

/** 缺数天数的说明；没有缺数时为 null。 */
export function missingText(sum: PnlSum): string | null {
  if (sum.missing === 0) return null;
  return sum.pnl_e4 === null ? `缺 ${sum.missing} 天数据` : `${sum.missing} 天缺当日数据，不影响合计`;
}

export interface PnlMonth extends PnlSum {
  /** YYYYMM */
  month: string;
}

/** 按月汇总，最近的月份在前。 */
export function monthlyPnl(points: readonly PnlPoint[]): PnlMonth[] {
  const byMonth = new Map<string, PnlPoint[]>();
  for (const p of points) {
    const month = p.day.slice(0, 6);
    byMonth.set(month, [...(byMonth.get(month) ?? []), p]);
  }
  return [...byMonth]
    .map(([month, ps]) => ({ month, ...sumPnl(ps) }))
    .sort((a, b) => b.month.localeCompare(a.month));
}

/** 首月从月中截断时返回所选范围实际的起始日，否则为 null。 */
export function partialMonthStart(resp: StrategyPnlDailyResp): string | null {
  const start = resp.rows_truncated ? (resp.rows[0]?.trading_day ?? resp.from) : resp.from;
  const since = resp.summary.since_day;
  return start.slice(6) !== "01" && since !== null && since < start ? start : null;
}
