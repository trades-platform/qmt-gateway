/* 策略收益：10s 轮询，以及列表和详情共用的金额格式与缺数说明。口径见 doc/shared-account-allocation.md §11。 */

import { useCallback, useEffect, useRef, useState } from "react";

import { strategiesApi, type PnlMetric, type StrategiesPnlResp, type StrategyPnlView } from "../../api/strategies";
import { fmtSignedE4 } from "../../lib/format";

const POLL_MS = 10_000;

export interface PnlState {
  data: StrategiesPnlResp | null;
  /** 最近一次加载失败；`data` 若有值则是旧数据 */
  failed: boolean;
}

/** 与策略列表分开轮询：收益变慢或出错不影响启停和状态显示。 */
export function useStrategiesPnl(enabled: boolean): { pnl: PnlState; reload: () => void } {
  const [pnl, setPnl] = useState<PnlState>({ data: null, failed: false });
  const seqRef = useRef({ issued: 0, applied: 0 });

  const reload = useCallback(() => {
    const seq = ++seqRef.current.issued;
    // 较早发出的请求可能较晚返回，不能覆盖更新的结果
    const apply = (next: (prev: PnlState) => PnlState): void => {
      if (seq < seqRef.current.applied) return;
      seqRef.current.applied = seq;
      setPnl(next);
    };
    strategiesApi
      .pnl()
      .then((data) => apply(() => ({ data, failed: false })))
      .catch(() => apply((prev) => ({ ...prev, failed: true })));
  }, []);

  useEffect(() => {
    if (!enabled) return;
    const seqs = seqRef.current;
    reload();
    const t = window.setInterval(() => {
      if (!document.hidden) reload();
    }, POLL_MS);
    return () => {
      window.clearInterval(t);
      // 退出登录或离开页面后，仍在途的响应一律丢弃
      seqs.applied = ++seqs.issued;
    };
  }, [enabled, reload]);

  return { pnl, reload };
}

export interface PnlText {
  text: string;
  /** 红涨绿跌；0 和缺数不着色 */
  cls: "tone-up" | "tone-down" | "muted" | "";
  /** 金额下方的简短说明 */
  note: string | null;
  title?: string;
}

/** e4 金额 → 带正负号的元。按显示精度判断颜色，不会出现红色的 +0.00。 */
export function pnlAmount(v: number | null): Pick<PnlText, "text" | "cls"> {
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
};

export function reasonText(it: StrategyPnlView): string {
  const texts = it.reasons.map((r) =>
    r === "no_price" && it.missing_symbols.length > 0
      ? `缺行情：${symbolList(it.missing_symbols)}`
      : (REASON_TEXT[r] ?? `暂时无法计算（${r}）`),
  );
  return texts.join("；") || "暂时无法计算";
}

/** 不统计收益的策略返回原因，其余返回 null。 */
export function untrackedText(it: StrategyPnlView): { short: string; long: string } | null {
  if (it.status !== "not_tracked") return null;
  if (it.reasons.includes("paper")) return { short: "模拟盘暂不统计", long: "模拟盘暂不统计收益。" };
  if (it.reasons.includes("observe")) return { short: "—", long: "观察模式不下单，没有收益。" };
  return { short: "— 未启用分账", long: "账户未启用共享分账，无法区分这个策略的收益。可在分账页启用。" };
}

export function pnlText(it: StrategyPnlView, metric: PnlMetric): PnlText {
  const amount = pnlAmount(it[`${metric}_e4`]);
  if (it[`${metric}_e4`] === null) {
    const missing = it.missing_symbols.length > 0 ? `缺行情的标的：${it.missing_symbols.join("、")}` : undefined;
    return { ...amount, note: reasonText(it), title: missing };
  }
  const notes: string[] = [];
  const titles: string[] = [];
  if (metric === "today" && it.ex_rights_symbols.length > 0) {
    notes.push("疑似除权未录入");
    titles.push(`录入公司行为前，今日收益可能不准：${it.ex_rights_symbols.join("、")}`);
  } else if (it.estimated.includes(metric)) {
    notes.push("估算");
    titles.push("部分价格不是最新行情或当日收盘价，结果为估算");
  }
  if (it.since_limited.includes(metric) && it.since_day) {
    notes.push(`自 ${fmtPnlDay(it.since_day, it.as_of_day)} 起`);
    titles.push("更早的持仓缺少收盘价，从该日起算");
  }
  if (it.basis === "credit_limit" || it.basis === "mixed") titles.push("两融账户未扣融资利息");
  return { ...amount, note: notes.join(" · ") || null, title: titles.join("；") || undefined };
}
