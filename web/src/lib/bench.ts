import type { BenchPhase, L1SubMetrics } from "../api/types";
import { fmtInt, fmtUs } from "./format";

/* 模式 2 · L1 批量订阅压测（l1_subscribe_300）纯函数：参数校验与指标卡片格式化。 */

export const L1_TARGET = "l1_subscribe_300" as const;
export const L1_DEFAULT_SECTOR = "沪深300";
export const L1_DEFAULT_SYMBOL_COUNT = 300;
export const L1_MAX_SYMBOL_COUNT = 500; // 单次 subscribe_quote / get_full_tick ≤500 只
export const L1_MAX_SECTOR_LEN = 128;

/** 与后端 validate_l1_params 同口径：板块去首尾空白后 1..128 字、无 C0/DEL/C1 控制字符；数量 1..500 整数。 */
export function validateL1Params(sector: string, symbolCount: number): string | null {
  const s = sector.trim();
  if (s === "") return "板块名不能为空";
  if (s.length > L1_MAX_SECTOR_LEN) return `板块名不能超过 ${L1_MAX_SECTOR_LEN} 字`;
  for (const ch of s) {
    const c = ch.codePointAt(0) ?? 0;
    if (c < 32 || (c >= 127 && c <= 159)) return "板块名不能包含控制字符";
  }
  if (!Number.isInteger(symbolCount) || symbolCount < 1 || symbolCount > L1_MAX_SYMBOL_COUNT)
    return `数量须为 1..${L1_MAX_SYMBOL_COUNT} 整数`;
  return null;
}

const PHASE_LABEL: Record<BenchPhase, string> = {
  SETUP: "建链",
  WARMUP: "预热",
  MEASURE: "正式",
  TEARDOWN: "退订",
};

export function benchPhaseLabel(phase: BenchPhase): string {
  return PHASE_LABEL[phase] ?? phase;
}

export interface MetricCell {
  k: string;
  v: string;
  title?: string;
}

function ms(us: number | null | undefined): string {
  return us === null || us === undefined ? "--" : `${fmtUs(us)} ms`;
}

/** 覆盖率：整数运算保留 1 位小数，分母为 0 → "--"。 */
export function fmtRatio(num: number, den: number): string {
  if (!den) return "--";
  const permille = Math.round((num * 1000) / den);
  return `${Math.trunc(permille / 10)}.${permille % 10}%`;
}

/** L1 批量订阅专属指标卡片（与 9 格分位统计并列展示）。l1 为空时全部 "--"。 */
export function l1MetricCells(l1: L1SubMetrics | null | undefined): MetricCell[] {
  if (!l1) {
    return ["标的数", "板块解析", "批量订阅", "LVC 预填", "LVC 覆盖", "推送更新", "推送吞吐", "退订"].map((k) => ({
      k,
      v: "--",
    }));
  }
  const n = l1.requested_count;
  return [
    {
      k: "标的数",
      v: `${fmtInt(l1.subscribed_count)} / ${fmtInt(n)}`,
      title: `已订阅 / 本次请求；板块合法沪深 A 股 ${l1.valid_count}（原始 ${l1.sector_total}）；新增上游订阅 ${l1.newly_subscribed_count}，QMT 拒绝 ${l1.subscribe_failed_count}`,
    },
    { k: "板块解析", v: ms(l1.sector_resolve_us), title: "QMT get_sector_stocks 耗时" },
    {
      k: "批量订阅",
      v: ms(l1.subscribe_us),
      title: `QuoteHub subscribe（新增 ${l1.newly_subscribed_count} 只 subscribe_quote，单次 RPC）`,
    },
    {
      k: "LVC 预填",
      v: ms(l1.prefill_us),
      title: l1.prefill_error ? `get_full_tick 预填失败：${l1.prefill_error.code} ${l1.prefill_error.msg}` : "get_full_tick 批量预填 LVC",
    },
    {
      k: "LVC 覆盖",
      v: fmtRatio(l1.lvc_covered_count, n),
      title: `有快照 ${l1.lvc_covered_count} / ${n}，其中未过期 ${l1.lvc_fresh_count}`,
    },
    {
      k: "推送更新",
      v: `${fmtInt(l1.push_updates)} · ${fmtInt(l1.push_symbols)} 只`,
      title: `正式阶段推进交易所时间戳的推送；原始推送行 ${l1.push_rows}（含未变化首帧）；休市/盘后通常为 0`,
    },
    {
      k: "推送吞吐",
      v: `${l1.push_per_s.toFixed(2)} /s`,
      title: `统计窗口 ${ms(l1.push_window_us)}`,
    },
    {
      k: "退订",
      v: ms(l1.unsubscribe_us),
      title: l1.teardown_error
        ? `退订失败：${l1.teardown_error.code} ${l1.teardown_error.msg}`
        : `立即释放独占订阅 ${l1.released_count} 只${l1.deferred_count ? `，延迟回收 ${l1.deferred_count} 只` : ""}；共享订阅交由原持有者/linger`,
    },
  ];
}
