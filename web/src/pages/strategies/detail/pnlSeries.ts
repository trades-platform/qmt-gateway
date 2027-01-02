/* 收益页签的日期范围。 */

import type { PerfWindowKey } from "../../../api/strategies";

const DAY_MS = 86_400_000;
const DAYS = { "30d": 30, "90d": 90, "1y": 365 } as const;

function cnDay(ms: number): string {
  return new Date(ms + 8 * 3_600_000).toISOString().slice(0, 10).replaceAll("-", "");
}

/** 范围的起始日（北京时间，YYYYMMDD）；天数按自然日计，含今天。 */
export function rangeStart(range: PerfWindowKey, nowMs: number): string {
  // 本金进出接口不接受 all，省略 from 又只返回近一年，所以给一个足够早的日期
  if (range === "all") return "19900101";
  if (range === "ytd") return `${cnDay(nowMs).slice(0, 4)}0101`;
  return cnDay(nowMs - (DAYS[range] - 1) * DAY_MS);
}
