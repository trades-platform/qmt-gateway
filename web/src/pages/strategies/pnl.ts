/* 策略收益：列表和详情共用的金额格式与缺数说明。口径见 doc/shared-account-allocation.md §11。 */

import type { StrategiesPnlResp, StrategyPnlView } from "../../api/strategies";
import { fmtSignedE4 } from "../../lib/format";

export interface PnlState {
  data: StrategiesPnlResp | null;
  /** 最近一次加载失败；`data` 若有值则是旧数据 */
  failed: boolean;
}

/** e4 金额 → 带正负号的元。按显示精度判断颜色，不会出现红色的 +0.00。 */
export function pnlAmount(v: number | null): { text: string; cls: "tone-up" | "tone-down" | "muted" | "" } {
  if (v === null || !Number.isSafeInteger(v)) return { text: "—", cls: "muted" };
  if (Math.abs(v) < 50) return { text: "0.00", cls: "" };
  return { text: fmtSignedE4(v), cls: v > 0 ? "tone-up" : "tone-down" };
}

/** YYYYMMDD → MM-DD；与 `ref` 不同年时带上年份。 */
export function fmtPnlDay(day: string, ref: string | null): string {
  const md = `${day.slice(4, 6)}-${day.slice(6, 8)}`;
  return ref !== null && ref.slice(0, 4) !== day.slice(0, 4) ? `${day.slice(0, 4)}-${md}` : md;
}

function symbolList(symbols: string[]): string {
  return symbols.length > 2 ? `${symbols.slice(0, 2).join("、")} 等 ${symbols.length} 个` : symbols.join("、");
}

const REASON_TEXT: Record<string, string> = {
  no_price: "缺行情",
  backfilling: "历史收盘价补算中",
  history_gap: "券商缺少历史收盘价",
  calendar_unknown: "交易日历未就绪",
  initializing: "正在加载账本",
  internal_error: "统计出错，请查看网关日志",
  gap: "缺收盘价",
  warming: "计算中",
  no_capital: "无资金",
  no_closed_day: "还没有收盘日",
  no_common_point: "各策略没有共同的起算日",
  mixed_as_of_day: "各账户交易日不同",
  members_excluded: "有策略缺数，未计入",
  negative_equity: "权益为负，无法计算收益率",
  zero_base: "没有本金却有盈亏，无法计算收益率",
  wiped_out: "曾亏尽，从再次注资起算",
  rebased: "更早的收盘价缺失，从可算日起算",
  mixed_basis: "现金和两融口径不能合并",
  overflow: "数值过大，无法显示",
  not_shared: "未启用分账",
  paper: "模拟盘暂不统计",
  observe: "观察模式不下单",
};

export function reasonCodeText(code: string | null): string {
  if (code === null) return "暂时无法计算";
  return REASON_TEXT[code] ?? `暂时无法计算（${code}）`;
}

export function reasonText(it: StrategyPnlView): string {
  const texts = it.reasons.map((r) =>
    r === "no_price" && it.missing_symbols.length > 0
      ? `缺行情：${symbolList(it.missing_symbols)}`
      : reasonCodeText(r),
  );
  return texts.join("；") || "暂时无法计算";
}

/** 不统计收益的策略返回原因，其余返回 null。 */
export function untrackedText(it: { status: string; reasons: readonly string[] }): { short: string; long: string } | null {
  if (it.status !== "not_tracked") return null;
  if (it.reasons.includes("paper")) return { short: "模拟盘暂不统计", long: "模拟盘暂不统计收益。" };
  if (it.reasons.includes("observe")) return { short: "—", long: "观察模式不下单，没有收益。" };
  return { short: "— 未启用分账", long: "账户未启用共享分账，无法区分这个策略的收益。可在分账页启用。" };
}
