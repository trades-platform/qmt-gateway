/* 模式 4 · TickFlow 连通性与延时测试纯函数：参数校验与结果文案。 */

import type { TickflowBenchReq, TickflowBenchView } from "../api/tickflowBench";
import { sourceErrorText } from "./quoteFallback";

export const TF_MAX_ROUNDS = 20;
export const TF_MAX_SYMBOLS = 20;

export interface TickflowBenchForm {
  symbols: string;
  rounds: number;
  intervalMs: number;
}

/** 返回请求体，或参数错误说明（与后端同口径）。 */
export function buildBenchReq(form: TickflowBenchForm): TickflowBenchReq | string {
  const symbols = [...new Set(form.symbols.toUpperCase().split(/[\s,，、;；]+/).filter(Boolean))];
  if (symbols.length === 0) return "请填写至少一个标的";
  if (symbols.length > TF_MAX_SYMBOLS) return `标的不能超过 ${TF_MAX_SYMBOLS} 个`;
  const bad = symbols.find((s) => !/^\d{6}\.(SH|SZ)$/.test(s));
  if (bad !== undefined) return `标的格式不正确：${bad}，应如 600519.SH`;
  if (!Number.isInteger(form.rounds) || form.rounds < 1 || form.rounds > TF_MAX_ROUNDS) {
    return `次数须为 1–${TF_MAX_ROUNDS} 的整数`;
  }
  if (!Number.isInteger(form.intervalMs) || form.intervalMs < 200 || form.intervalMs > 5000) {
    return "间隔须为 200–5000 ms 的整数";
  }
  return { symbols, rounds: form.rounds, interval_ms: form.intervalMs };
}

const STOP_REASON: Record<string, string> = {
  auth: "API Key 无效，继续请求没有意义",
  permission: "套餐没有行情权限，继续请求没有意义",
  rate_limited: "TickFlow 限制了请求频率",
  consecutive_failures: "连续 3 次失败",
  deadline: "总时长达到 60 秒上限",
  cancelled: "已中止",
};

export interface BenchSummary {
  tone: "ok" | "warn" | "danger";
  text: string;
  notes: string[];
}

export function summarizeBench(v: TickflowBenchView): BenchSummary {
  const notes: string[] = [];
  const sent = v.quotes.ok_count + v.quotes.error_count;
  if (v.stop_reason !== null) {
    notes.push(`完成 ${sent}/${v.rounds} 次后提前停止：${STOP_REASON[v.stop_reason] ?? v.stop_reason}。`);
  }
  if (v.quotes.ok_count === 0) {
    const kind = v.errors.find((e) => e.api === "quotes")?.kind ?? null;
    return { tone: "danger", text: kind === null ? "没有发出请求" : `连接失败：${sourceErrorText(kind)}`, notes };
  }
  const returned = new Set(v.samples.map((s) => s.symbol));
  const missing = v.symbols.filter((s) => !returned.has(s));
  if (missing.length > 0) notes.push(`未返回行情的标的：${missing.join("、")}。`);

  const depthKind = v.errors.find((e) => e.api === "depth")?.kind ?? null;
  if (v.quotes.error_count > 0) return { tone: "warn", text: "可以连接，但部分行情请求失败", notes };
  if (v.depth.ok_count === 0) {
    return { tone: "warn", text: `行情可用，五档不可用（${sourceErrorText(depthKind)}）`, notes };
  }
  if (depthKind !== null) return { tone: "warn", text: "行情可用，部分五档请求失败", notes };
  return { tone: missing.length > 0 ? "warn" : "ok", text: "连接正常，行情与五档均可用", notes };
}

/** 错误归类：接口 + 原因 → 次数与首次出现的轮次。 */
export function groupBenchErrors(errors: TickflowBenchView["errors"]): { label: string; count: number; first: number }[] {
  const groups = new Map<string, { label: string; count: number; first: number }>();
  for (const e of errors) {
    const label = `${e.api === "quotes" ? "行情" : "五档"} · ${sourceErrorText(e.kind)}`;
    const g = groups.get(label);
    if (g) g.count += 1;
    else groups.set(label, { label, count: 1, first: e.i });
  }
  return [...groups.values()];
}
