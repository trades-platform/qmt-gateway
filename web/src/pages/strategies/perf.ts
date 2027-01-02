/* 业绩：10s 轮询，以及列表、组合面板和概览卡片共用的取值与说明。口径见 doc/shared-account-allocation.md §11.1。 */

import { useCallback, useEffect, useRef, useState } from "react";

import { ApiHttpError } from "../../api/client";
import {
  strategiesApi,
  type BasisPerf,
  type Perf,
  type PerfBasis,
  type PerfGroup,
  type PerfGroupKey,
  type PerfMetric,
  type PerfRates,
  type PerfWindow,
  type PerfWindowKey,
  type PnlMetric,
  type StrategiesPerformanceResp,
  type StrategyPerfView,
} from "../../api/strategies";
import { fmtDate8, fmtE4, fmtE8, fmtPpm } from "../../lib/format";

import { fmtPnlDay, pnlAmount, reasonCodeText, reasonText, type PnlState } from "./pnl";
import type { StrategyFilterFacts } from "./strategyFilter";

const POLL_MS = 10_000;
const SELECT_DEBOUNCE_MS = 300;
const MAX_SIDS = 200;
const MAX_SIDS_CHARS = 8000;

export type PerfSelection = PerfGroupKey | "selected";

export const GROUP_LABEL: Record<PerfSelection, string> = {
  running: "运行中",
  active: "使用中",
  selected: "当前筛选",
  all: "全部",
};

export const PERF_WINDOWS: readonly { value: PerfWindowKey; label: string }[] = [
  { value: "30d", label: "近 30 天" },
  { value: "90d", label: "近 90 天" },
  { value: "ytd", label: "今年以来" },
  { value: "1y", label: "近 1 年" },
  { value: "all", label: "全部" },
];

export function windowLabel(key: PerfWindow["key"]): string {
  return PERF_WINDOWS.find((w) => w.value === key)?.label ?? key;
}

/** 「至 12-31 收盘」；日历未知时没有日期。 */
export const closedText = (day: string | null | undefined): string =>
  `至${day ? ` ${fmtPnlDay(day, null)} ` : "最近"}收盘`;

/* ---------- 取数 ---------- */

export interface PerfState {
  data: StrategiesPerformanceResp | null;
  /** 最近一次加载失败；`data` 若有值则是旧数据 */
  failed: boolean;
  /** 被网关拒绝的「当前筛选」名单：其中有策略刚被删除 */
  rejectedSids: string | null;
}

/** 「当前筛选」的请求参数；没有策略时为 null，此时不能发请求，也不能当作全部。 */
export function selectionKey(sids: readonly string[]): { key: string | null; tooMany: boolean } {
  const key = [...sids].sort().join(",");
  const tooMany = sids.length > MAX_SIDS || key.length > MAX_SIDS_CHARS;
  return { key: sids.length === 0 || tooMany ? null : key, tooMany };
}

function refusesSids(err: unknown): boolean {
  return err instanceof ApiHttpError && (err.data as { field?: unknown } | null)?.field === "sids";
}

/** 与策略列表分开轮询：业绩变慢或出错不影响启停和状态显示。 */
export function usePerformance(
  enabled: boolean,
  perfWindow: PerfWindowKey,
): { perf: PerfState; reload: () => void; select: (key: string | null) => void } {
  const [perf, setPerf] = useState<PerfState>({ data: null, failed: false, rejectedSids: null });
  const seqRef = useRef({ issued: 0, applied: 0 });
  const queryRef = useRef<{ window: PerfWindowKey; sids: string | null }>({ window: perfWindow, sids: null });
  const selectTimer = useRef<number>();

  const reload = useCallback(() => {
    const seq = ++seqRef.current.issued;
    const { window, sids } = queryRef.current;
    // 较早发出的请求可能较晚返回，不能覆盖更新的结果
    const apply = (next: (prev: PerfState) => PerfState): void => {
      if (seq < seqRef.current.applied) return;
      seqRef.current.applied = seq;
      setPerf(next);
    };
    const load = async (): Promise<PerfState> => {
      if (sids !== null) {
        try {
          const data = await strategiesApi.performance({ window, sids: sids.split(",") });
          return { data, failed: false, rejectedSids: null };
        } catch (err) {
          if (!refusesSids(err)) throw err;
        }
      }
      // 名单被拒时整个响应都没有，去掉名单重取，列表和其他组合才能照常更新
      return { data: await strategiesApi.performance({ window }), failed: false, rejectedSids: sids };
    };
    load()
      .then((next) => apply(() => next))
      .catch(() => apply((prev) => ({ ...prev, failed: true })));
  }, []);

  const select = useCallback(
    (key: string | null) => {
      const prev = queryRef.current.sids;
      queryRef.current.sids = key;
      window.clearTimeout(selectTimer.current);
      if (key !== null) selectTimer.current = window.setTimeout(reload, prev === null ? 0 : SELECT_DEBOUNCE_MS);
    },
    [reload],
  );

  useEffect(() => {
    if (!enabled) return;
    const seqs = seqRef.current;
    const t = window.setInterval(() => {
      if (!document.hidden) reload();
    }, POLL_MS);
    return () => {
      window.clearInterval(t);
      window.clearTimeout(selectTimer.current);
      // 退出登录或离开页面后，仍在途的响应一律丢弃
      seqs.applied = ++seqs.issued;
    };
  }, [enabled, reload]);

  useEffect(() => {
    queryRef.current.window = perfWindow;
    if (enabled) reload();
  }, [enabled, perfWindow, reload]);

  return { perf, reload, select };
}

/** 收益标签仍按旧结构读取金额。 */
export function pnlStateOf({ data, failed }: PerfState): PnlState {
  if (!data) return { data: null, failed };
  return { data: { ts_us: data.ts_us, items: data.items.map((i) => i.pnl), totals: data.groups.all.pnl }, failed };
}

export function perfBySid(data: StrategiesPerformanceResp | null): ReadonlyMap<string, StrategyPerfView> {
  return new Map((data?.items ?? []).map((i) => [i.sid, i]));
}

/** 各口径实际参与计算的策略数；两种账户都有的策略两边都算。 */
export function basisCounts(data: StrategiesPerformanceResp, sids: readonly string[]): Record<PerfBasis, number> {
  const members = new Set(sids);
  const out = { cash: 0, credit_limit: 0 };
  for (const { sid, perf } of data.items) {
    if (!members.has(sid)) continue;
    for (const b of BASES) {
      const part = perf.by_basis?.[b] ?? (perf.basis === b ? perf : null);
      if ((part?.coverage?.sids.length ?? 0) > 0) out[b] += 1;
    }
  }
  return out;
}

/** 列表筛选要用到、但 4s 列表里没有的事实。 */
export function filterFactsOf(data: StrategiesPerformanceResp | null): StrategyFilterFacts {
  const idle = data?.not_running_with_capital;
  return {
    problems: new Set((data?.items ?? []).filter((i) => i.status_group === "problem").map((i) => i.sid)),
    idleCapital: new Set([...(idle?.sids ?? []), ...(idle?.unknown_sids ?? [])]),
  };
}

/* ---------- 格式 ---------- */

/** 收益率带正负号并着色；与 `pnlAmount` 同构，按显示精度判断颜色。 */
export function ratioText(v: number | null): { text: string; cls: string } {
  if (v === null || !Number.isSafeInteger(v)) return { text: "—", cls: "muted" };
  if (Math.abs(v) < 50) return { text: "0.00%", cls: "" };
  return v > 0 ? { text: `+${fmtPpm(v)}`, cls: "tone-up" } : { text: fmtPpm(v), cls: "tone-down" };
}

/** 净值，4 位小数。 */
export function navText(v: number | null): string {
  return v === null || !Number.isSafeInteger(v * 100) ? "—" : fmtE8(v * 100, 4);
}

/** 回撤是幅度，不带符号也不着色；极小的回撤要和「处于高点」区分开。 */
export function drawdownText(v: number): string {
  return v > 0 && v < 50 ? "<0.01%" : fmtPpm(v);
}

export function sinceText(day: string, atClose: boolean, ref: string | null): string {
  return `自 ${fmtPnlDay(day, ref)} ${atClose ? "收盘起" : "起"}`;
}

/** 累计收益率的起算日。重新起算时从该日收盘算，不含当天。 */
function totalSinceText(r: PerfRates): string | null {
  const day = r.since.total ?? r.effective_from;
  return day && sinceText(day, r.anchor_kind === "rebased" || r.anchor_kind === "break", r.as_of_day);
}

/* ---------- 一格的内容 ---------- */

export const BASES: readonly PerfBasis[] = ["cash", "credit_limit"];
const SIDE_LABEL: Record<PerfBasis, string> = { cash: "现金", credit_limit: "额度" };

type Scope = Pick<BasisPerf | Perf, "rates" | "reasons">;

/** 只用到收盘区间的部分；历史回看只有区间，没有今日和累计。 */
export interface WindowScope {
  rates: { window: PerfWindow } | null;
  reasons: readonly string[];
}

export interface PerfLine {
  /** 混合口径时标明是哪一种 */
  label: string | null;
  text: string;
  cls: string;
  /** 跟在数字后面的灰字 */
  remark?: string;
  /** 说明文字，不是数字 */
  plain: boolean;
}

export interface PerfNote {
  /** 越小越先显示 */
  rank: number;
  text: string;
  title?: string;
  warn?: boolean;
}

export interface PerfCell {
  /** null：不适用，这一行不出现；算不出时是「—」 */
  amount: { text: string; cls: string } | null;
  lines: PerfLine[];
  /** 至多两条，其余只在 `title` 里 */
  notes: PerfNote[];
  title?: string;
}

const MAX_NOTES = 2;

function nullCode(p: Scope, metric: PerfMetric): string | null {
  if (metric === "window") return windowNullCode(p);
  return (p.rates ? p.rates.nulls[metric] : p.reasons[0]) ?? null;
}

function windowNullCode(p: WindowScope): string | null {
  return (p.rates ? p.rates.window.null_reason : p.reasons[0]) ?? null;
}

/** 已收盘、但当日收盘价还没到。 */
function awaitsClose(r: PerfRates, closedDate: string): boolean {
  return r.live_reason === "gap" && r.as_of_day === closedDate;
}

function nullText(p: Scope, metric: PerfMetric, closedDate: string): string {
  const code = nullCode(p, metric);
  if (code === "gap" && metric !== "window") {
    if (p.rates && awaitsClose(p.rates, closedDate)) return "等待当日收盘价";
    if (metric === "today") return "缺昨日收盘价";
  }
  return reasonCodeText(code);
}

const plainLine = (text: string, label: string | null = null): PerfLine => ({ label, text, cls: "muted", plain: true });

/** 收益率；算不出时是原因。 */
export function returnLine(p: Scope, metric: PerfMetric, closedDate: string, label: string | null = null): PerfLine {
  const v = (metric === "window" ? p.rates?.window.return_ppm : p.rates?.[`return_${metric}_ppm`]) ?? null;
  return v === null ? plainLine(nullText(p, metric, closedDate), label) : { label, ...ratioText(v), plain: false };
}

/** 「缺收盘价」要说明缺的是哪个数；「无资金」「计算中」这类不用。 */
const ofFigure = (name: string, reason: string): string => (reason.startsWith("缺") ? `${name}${reason}` : reason);

function windowNotes(w: PerfWindow): PerfNote[] {
  const notes: PerfNote[] = [];
  if (!w.end_anchored && w.to_day) notes.push(endNote(w.to_day));
  if (w.return_ppm !== null && !w.start_anchored && w.effective_from) {
    notes.push(
      w.reasons.includes("wiped_out")
        ? // 排在最前：不能被两条的上限挤掉
          { rank: 1, text: `自 ${fmtPnlDay(w.effective_from, w.to_day)} 再注资起，不含此前亏尽` }
        : { rank: 3, text: sinceText(w.effective_from, w.from_kind === "close", w.to_day) },
    );
  }
  return notes;
}

function rateNotes(r: PerfRates, metric: PerfMetric): PerfNote[] {
  if (metric === "window") return windowNotes(r.window);
  if (metric === "today" || !r.since_limited.includes(metric)) return [];
  const day = r.since[metric];
  const text = metric === "total" ? totalSinceText(r) : day && sinceText(day, false, r.as_of_day);
  return text ? [{ rank: 3, text, title: `收益率${text}：更早的数据不完整` }] : [];
}

const endNote = (day: string): PerfNote => ({
  rank: 2,
  text: `只到 ${fmtPnlDay(day, null)}`,
  title: `之后缺收盘价，只算到 ${fmtPnlDay(day, null)}`,
});

interface AmountSource {
  e4: number | null;
  /** `e4` 为空时的原因 */
  reason: string;
  codes: readonly string[];
  /** 列内只写得下两个标的，全部缺价标的放在悬停里 */
  missing?: readonly string[];
  estimated: boolean;
  /** 金额自己的起算日，与收益率的可以不同 */
  since: { day: string; text: string; title: string } | null;
  notes: PerfNote[];
}

interface RateSource {
  ppm: number | null;
  code: string | null;
  line: PerfLine;
  estimated: boolean;
  since?: string;
  notes: PerfNote[];
}

function toDateRate(p: Scope, metric: PnlMetric, closedDate: string): RateSource {
  const r = p.rates;
  return {
    ppm: r?.[`return_${metric}_ppm`] ?? null,
    code: nullCode(p, metric),
    line: returnLine(p, metric, closedDate),
    estimated: r?.estimated.includes(metric) ?? false,
    since: r?.since[metric],
    notes: r ? rateNotes(r, metric) : [],
  };
}

/** 金额和收益率各自显示：一个算不出时不影响另一个，原因相同时只写一次。 */
function buildCell(rate: RateSource, src: AmountSource): PerfCell {
  const { ppm, code } = rate;
  const line = { ...rate.line };
  const notes = [...src.notes, ...rate.notes];

  if (src.e4 === null) {
    if (ppm === null && code !== null && src.codes.includes(code)) line.text = src.reason;
    else notes.push({ rank: -1, text: ofFigure("金额", src.reason) });
  }
  if (ppm === null && line.text !== src.reason) line.text = ofFigure("收益率", line.text);

  if (src.since && src.e4 !== null && rate.since !== src.since.day) {
    notes.push({ rank: 3, text: src.since.text, title: src.since.title });
  }
  const est = [src.estimated && src.e4 !== null && "金额", rate.estimated && ppm !== null && "收益率"].filter(Boolean);
  if (est.length > 0) {
    notes.push({ rank: 4, text: "估算", title: `部分价格不是最新行情或当日收盘价，${est.join("和")}为估算` });
  }
  if (src.e4 !== null && ppm !== null && Math.abs(src.e4) >= 50 && Math.abs(ppm) >= 50 && src.e4 > 0 !== ppm > 0) {
    notes.push({
      rank: 5,
      text: "期间资金规模变化",
      title: "资金多少在期间有变化，所以收益金额和收益率一正一负，这是正确结果",
    });
  }
  return { amount: pnlAmount(src.e4), lines: [line], ...settleNotes(notes, [missingTitle(src)]) };
}

function missingTitle({ e4, missing = [] }: AmountSource): string | null {
  return e4 === null && missing.length > 0 ? `缺行情的标的：${missing.join("、")}` : null;
}

function settleNotes(notes: PerfNote[], extraTitle: (string | false | null)[] = []): Pick<PerfCell, "notes" | "title"> {
  const sorted = [...notes].sort((a, b) => a.rank - b.rank);
  const title = [...sorted.map((n) => n.title ?? n.text), ...extraTitle.filter(Boolean)].join("；");
  return { notes: sorted.slice(0, MAX_NOTES), title: title || undefined };
}

/** 一个口径在收盘区间内的金额和收益率。 */
export function windowCell(p: WindowScope): PerfCell {
  const w = p.rates?.window;
  const code = windowNullCode(p);
  const ppm = w?.return_ppm ?? null;
  const from = w?.pnl_from;
  // 金额不受断链影响，起点可以比收益率早；没有收益率时，只在起点不完整时才写
  const ownText = w && from && `金额${sinceText(from, false, w.to_day)}`;
  const ownStart = w && from && from !== w.effective_from && (w.effective_from !== null || !w.pnl_complete);
  return buildCell(
    {
      ppm,
      code,
      line: ppm === null ? plainLine(reasonCodeText(code)) : { label: null, ...ratioText(ppm), plain: false },
      estimated: w?.estimated ?? false,
      notes: w ? windowNotes(w) : [],
    },
    {
      e4: w?.pnl_e4 ?? null,
      reason: reasonCodeText(code),
      codes: [code ?? ""],
      // 区间的估算标记不区分金额和收益率
      estimated: w?.estimated ?? false,
      since: ownStart && ownText ? { day: from, text: ownText, title: ownText } : null,
      notes: [],
    },
  );
}

function strategyAmount(it: StrategyPerfView, metric: PnlMetric): AmountSource {
  const { pnl } = it;
  const limited =
    pnl.since_limited.includes(metric) && pnl.since_day && sinceText(pnl.since_day, false, pnl.as_of_day);
  const exRights = metric === "today" && pnl.ex_rights_symbols.length > 0;
  return {
    e4: pnl[`${metric}_e4`],
    reason: reasonText(pnl),
    codes: pnl.reasons,
    missing: pnl.missing_symbols,
    estimated: pnl.estimated.includes(metric),
    since: limited ? { day: pnl.since_day!, text: limited, title: `金额${limited}` } : null,
    notes: exRights
      ? [
          {
            rank: 1,
            text: "疑似除权未录入",
            title: `录入公司行为前，今日收益可能不准：${pnl.ex_rights_symbols.join("、")}`,
            warn: true,
          },
        ]
      : [],
  };
}

/** 两种口径各写一行；都算不出且原因相同时只写一次。 */
function sideLines(
  sides: Record<PerfBasis, BasisPerf>,
  lineOf: (p: BasisPerf, label: string) => PerfLine,
): PerfLine[] {
  const lines = BASES.map((b) => lineOf(sides[b], SIDE_LABEL[b]));
  const [a, b] = lines as [PerfLine, PerfLine];
  return a.plain && b.plain && a.text === b.text ? [{ ...a, label: null }] : lines;
}

/** 混合口径的说明全部进悬停；窗口金额也在这里，两种口径不能相加。 */
function sideTitles(sides: Record<PerfBasis, BasisPerf>, metric: PerfMetric): (string | false)[] {
  return BASES.map((b) => {
    const cell =
      metric === "window"
        ? windowCell(sides[b])
        : { amount: null, ...settleNotes(sides[b].rates ? rateNotes(sides[b].rates!, metric) : []) };
    const parts = [cell.amount && cell.amount.text !== "—" && `收益 ${cell.amount.text} 元`, cell.title].filter(Boolean);
    return parts.length > 0 && `${SIDE_LABEL[b]}：${parts.join("，")}`;
  });
}

/** 策略的一项收益：列表和概览卡片共用。 */
export function strategyCell(it: StrategyPerfView, metric: PerfMetric, closedDate: string): PerfCell {
  const sides = it.perf.by_basis;
  const interest = (it.pnl.basis === "credit_limit" || it.pnl.basis === "mixed") && "两融账户未扣融资利息";
  if (!sides) {
    const cell =
      metric === "window"
        ? windowCell(it.perf)
        : buildCell(toDateRate(it.perf, metric, closedDate), strategyAmount(it, metric));
    return { ...cell, title: [cell.title, interest].filter(Boolean).join("；") || undefined };
  }
  const lines = sideLines(sides, (p, label) => returnLine(p, metric, closedDate, label));
  const titles = [...sideTitles(sides, metric), interest];
  if (metric === "window") return { amount: null, lines, ...settleNotes([], titles) };

  const src = strategyAmount(it, metric);
  const hidden = [
    ...src.notes,
    ...(src.since ? [{ rank: 3, text: src.since.title }] : []),
    ...(src.estimated ? [{ rank: 4, text: "金额为估算" }] : []),
  ];
  const { title } = settleNotes(hidden, [missingTitle(src), ...titles]);
  const notes: PerfNote[] = [];
  const merged = lines.length === 1 ? lines[0]! : null;
  if (src.e4 !== null) {
    if (merged) merged.text = ofFigure("收益率", merged.text);
  } else if (merged && src.codes.includes(nullCode(sides.cash, metric) ?? "")) {
    merged.text = src.reason;
  } else {
    // 「—」旁边必须有原因，这是混合口径唯一可见的附注
    notes.push({ rank: 0, text: ofFigure("金额", src.reason) });
  }
  return { amount: pnlAmount(src.e4), lines, notes, title };
}

/* ---------- 年化：有没有、是多少都看接口，前端不折算；起止和质量标记与同一窗口的收益率相同 ---------- */

/** 只用在文案里 */
const ANNUAL_MIN_DAYS = 120;
/** 「近 1 年」的实际跨度在 353–367 天之间，350 以下才算未满一年 */
const ANNUAL_PARTIAL_DAYS = 350;

const shortSpanText = (w: PerfWindow): string => `不足 ${ANNUAL_MIN_DAYS} 天，现 ${w.annualized_span_days} 天`;

const partialYear = (w: PerfWindow): string => (w.annualized_span_days! < ANNUAL_PARTIAL_DAYS ? "，未满一年" : "");
const daysText = (w: PerfWindow): string => `${w.annualized_span_days} 天${partialYear(w)}`;
const spanText = (w: PerfWindow): string => `按 ${w.annualized_span_days} 天折算${partialYear(w)}`;

/** 年化为空的原因；调用前已排除收益率为空的情况。 */
const annualizedNullText = (w: PerfWindow): string =>
  w.annualized_null_reason === "short_span" ? shortSpanText(w) : reasonCodeText(w.annualized_null_reason);

function annualizedTitle(w: PerfWindow, label = ""): string | null {
  if (w.annualized_null_reason === "short_span") return `${label}年化：区间${shortSpanText(w)}，不折算`;
  if (w.annualized_return_ppm === null) return `${label}年化：${annualizedNullText(w)}`;
  if (!w.effective_from) return null;
  const from = `${fmtDate8(w.effective_from)}${w.from_kind === "close" ? " 收盘" : ""}`;
  return `${label}年化：${from} 至 ${fmtDate8(w.to_day)} 收盘，${spanText(w)}`;
}

/** 与同一区间的收益率是同一套标记。 */
function annualizedNotes(w: PerfWindow): PerfNote[] {
  const notes = windowNotes(w);
  if (w.estimated) notes.push({ rank: 4, text: "估算", title: "部分价格不是当日收盘价，年化为估算" });
  return notes;
}

/** 单独一格的年化，用在没有区间收益可依附的地方。 */
export function annualizedCell(p: WindowScope): PerfCell {
  const w = p.rates?.window;
  if (!w || w.return_ppm === null) return missingCell(p);
  if (w.annualized_return_ppm === null) return figureCell("—", annualizedNullText(w));
  return {
    amount: ratioText(w.annualized_return_ppm),
    lines: [plainLine(spanText(w))],
    ...settleNotes(annualizedNotes(w), [annualizedTitle(w)]),
  };
}

/** 年化和天数写在一行。天数一直可见，353 天也不会被当成整年。 */
function annualizedLine(w: PerfWindow, label: string | null): PerfLine {
  if (w.annualized_return_ppm === null) return plainLine(annualizedNullText(w), label);
  return { label, ...ratioText(w.annualized_return_ppm), remark: daysText(w), plain: false };
}

/** 区间收益，下面接同一区间的年化；没有收益率时原因已经写过，不再重复。 */
export function windowCellWithAnnualized(p: WindowScope): PerfCell {
  const cell = windowCell(p);
  const w = p.rates?.window;
  if (!w || w.return_ppm === null) return cell;
  return {
    ...cell,
    lines: [...cell.lines, annualizedLine(w, "年化")],
    title: [cell.title, annualizedTitle(w)].filter(Boolean).join("；") || undefined,
  };
}

/** 概览面板头：单一口径一项，混合口径两项；都没有收益率时为空。 */
export function annualizedLines(perf: Perf): { lines: PerfLine[]; title?: string } {
  const sides = perf.by_basis
    ? BASES.map((b) => ({ label: SIDE_LABEL[b] as string | null, r: perf.by_basis![b].rates }))
    : [{ label: null, r: perf.rates }];
  const known = sides.flatMap(({ label, r }) => (r && r.window.return_ppm !== null ? [{ label, w: r.window }] : []));
  const lines = known.map(({ label, w }) => {
    const line = annualizedLine(w, label);
    // 面板头没有附注行，起算日和估算接在天数后面
    return line.plain ? line : { ...line, remark: [line.remark, ...annualizedNotes(w).map((n) => n.text)].join("，") };
  });
  const titles = known.flatMap(({ label, w }) => annualizedTitle(w, label ?? "") ?? []);
  return { lines, title: titles.join("；") || undefined };
}

export const hasAnnualized = (perf: Perf): boolean => (perf.rates?.window.annualized_return_ppm ?? null) !== null;

/** 列表第 6 列：回撤和年化都只算到收盘。有年化才多一行；混合口径只放在悬停里。 */
export function closingCell(perf: Perf): PerfCell {
  const cell = drawdownCell(perf);
  const w = perf.rates?.window;
  if (!w || w.annualized_return_ppm === null) {
    return { ...cell, title: [cell.title, annualizedLines(perf).title].filter(Boolean).join("；") || undefined };
  }
  // 终点两者相同，只写一次；回撤的起点可能更晚（不跨缺价日），这时要写明是回撤的
  const own = drawdownNotes(w).filter((n) => n.rank === 3 && w.drawdown_from !== w.effective_from);
  return {
    ...cell,
    lines: [...cell.lines, annualizedLine(w, "年化")],
    ...settleNotes(
      [...annualizedNotes(w), ...own.map((n) => ({ ...n, text: `回撤${n.text}` }))],
      [drawdownPeriod(w), annualizedTitle(w)],
    ),
  };
}

/** 收益率有值而回撤为空，只会是区间跨了缺价日。 */
function noDrawdownText(p: WindowScope): string {
  return p.rates && p.rates.window.return_ppm !== null ? "跨缺价日，无法计算" : reasonCodeText(windowNullCode(p));
}

const figureCell = (text: string, sub: string | null): PerfCell => ({
  amount: { text, cls: text === "—" ? "muted" : "" },
  lines: sub ? [plainLine(sub)] : [],
  notes: [],
});

/** 整条序列都没有时，收盘区间的每一项都只写原因。 */
export function missingCell(p: WindowScope): PerfCell {
  return figureCell("—", reasonCodeText(windowNullCode(p)));
}

/** 最大回撤，下面写起止和不完整的范围。 */
export function maxDrawdownCell(p: WindowScope): PerfCell {
  const w = p.rates?.window;
  if (!w || w.max_drawdown_ppm === null) return figureCell("—", noDrawdownText(p));
  const sub = [drawdownPeriod(w), ...drawdownNotes(w).map((n) => n.text)].filter(Boolean).join(" · ");
  return figureCell(drawdownText(w.max_drawdown_ppm), sub);
}

/** 当前回撤与最大回撤同一个峰；接口没有给出峰日，不能借用最大回撤的。 */
export function currentDrawdownCell(p: WindowScope): PerfCell {
  const v = p.rates?.window.current_drawdown_ppm ?? null;
  if (v === null) return figureCell("—", noDrawdownText(p));
  return figureCell(drawdownText(v), v === 0 ? "处于高点" : null);
}

/** 策略行的回撤：第二行是当前回撤；混合口径时两种口径各一行。 */
export function drawdownCell(perf: Perf): PerfCell {
  if (perf.by_basis) {
    const lines = sideLines(perf.by_basis, (p, label) => {
      const max = p.rates?.window.max_drawdown_ppm ?? null;
      if (max !== null) return { label, text: drawdownText(max), cls: "", plain: false };
      return plainLine(noDrawdownText(p).replace("，无法计算", ""), label);
    });
    const titles = BASES.map((b) => {
      const sub = maxDrawdownCell(perf.by_basis![b]).lines[0];
      return sub ? `${SIDE_LABEL[b]}：${sub.text}` : null;
    });
    return { amount: null, lines, ...settleNotes([], titles) };
  }
  const w = perf.rates?.window;
  if (!w || w.max_drawdown_ppm === null) return maxDrawdownCell(perf);
  return {
    amount: { text: drawdownText(w.max_drawdown_ppm), cls: "" },
    lines: w.current_drawdown_ppm === null ? [] : [plainLine(`当前 ${drawdownText(w.current_drawdown_ppm)}`)],
    ...settleNotes(drawdownNotes(w), [drawdownPeriod(w)]),
  };
}

function drawdownNotes(w: PerfWindow): PerfNote[] {
  if (w.max_drawdown_ppm === null) return [];
  const notes: PerfNote[] = [];
  if (!w.end_anchored && w.to_day) notes.push(endNote(w.to_day));
  if (!w.drawdown_complete && w.drawdown_from) {
    notes.push({ rank: 3, text: sinceText(w.drawdown_from, false, w.to_day) });
  }
  return notes;
}

/** 最大回撤的起止；没有回撤时为 null。 */
function drawdownPeriod(w: PerfWindow): string | null {
  if (w.max_drawdown_ppm === 1_000_000) return "已亏尽";
  if (!w.dd_peak_day || !w.dd_trough_day) return null;
  const day = (d: string): string => fmtPnlDay(d, w.to_day);
  const recovered = w.dd_recovered_day ? `${day(w.dd_recovered_day)} 修复` : "未修复";
  return `${day(w.dd_peak_day)} 至 ${day(w.dd_trough_day)}，${recovered}`;
}

/* ---------- 组合 ---------- */

/** 组合的今日或累计收益；混合口径时只有金额。 */
export function groupCell(g: PerfGroup, metric: "today" | "total", closedDate: string): PerfCell {
  const excluded = g.pnl[`${metric}_excluded_sids`].length;
  const r = g.perf.rates;
  const notes: PerfNote[] = [];
  if (metric === "today" && g.pnl.mixed_as_of_day) notes.push({ rank: 0, text: "各账户交易日不同，仅供参考" });
  if (excluded > 0 && g.pnl[`${metric}_e4`] !== null) {
    notes.push({ rank: 2, text: `不含 ${excluded} 个`, title: `${excluded} 个策略算不出金额，没有计入` });
  }
  const since = metric === "total" && r && r.return_total_ppm !== null ? totalSinceText(r) : null;
  if (since && !r!.since_limited.includes("total")) notes.push({ rank: 3, text: since });
  const cell = buildCell(toDateRate(g.perf, metric, closedDate), {
    e4: g.pnl[`${metric}_e4`],
    reason: excluded > 0 ? `${excluded} 个策略算不出金额` : reasonCodeText(g.perf.reasons[0] ?? null),
    codes: excluded > 0 ? [] : g.perf.reasons,
    estimated: g.pnl.estimated.includes(metric),
    since: null,
    notes,
  });
  return g.perf.by_basis ? { ...cell, lines: [] } : cell;
}

/** 左侧标题：今日数字对应的时点。 */
export function liveCaption(r: PerfRates, closedDate: string): string {
  if (r.live_state === "unavailable" || !r.as_of_day) {
    return awaitsClose(r, closedDate) ? "等待当日收盘价" : "今日数据未就绪";
  }
  return `${r.live_state === "live" ? "盘中" : "收盘"} ${fmtPnlDay(r.as_of_day, null)}`;
}

function capitalParts(g: PerfGroup, basis: PerfBasis, r: PerfRates) {
  const credit = basis === "credit_limit";
  const { equity_e4, equity_excluded_sids: excluded } = g.pnl.by_basis[basis];
  const net = r.net_capital_e4;
  const missing = excluded.length > 0 ? `，不含 ${excluded.length} 个` : "";
  return {
    label: r.flags.includes("rebased_capital") ? "起算本金" : credit ? "净投入额度" : "净投入",
    value: net === null ? "—" : fmtE4(net),
    remark: net === null ? reasonCodeText(r.window.null_reason) : net < 0 ? "已取回超过投入的金额" : null,
    equity: equity_e4 === null ? null : `${credit ? "额度权益" : "权益"} ${fmtE4(equity_e4)}${missing}`,
  };
}

const capitalCell = (value: string, subs: (string | null)[]): PerfCell => ({
  ...figureCell(value, null),
  lines: subs.flatMap((t) => (t ? [plainLine(t)] : [])),
});

/** 仪表带里的本金，下面依次是提醒、权益和仓位。 */
export function capitalFigure(g: PerfGroup, basis: PerfBasis, r: PerfRates): { label: string; cell: PerfCell } {
  const { label, value, remark, equity } = capitalParts(g, basis, r);
  const live = r.live?.position_ratio_ppm ?? null;
  const ratio = live ?? r.position_ratio_ppm;
  // 仓位只有现金口径才有意义；权益有缺数时两者成员不同，并排会误导
  const showRatio = basis === "cash" && ratio !== null && g.pnl.by_basis[basis].equity_excluded_sids.length === 0;
  const position = showRatio ? `${live === null ? "收盘仓位" : "仓位"} ${fmtPpm(ratio)}` : null;
  return { label, cell: capitalCell(value, [remark, equity, position]) };
}

/** 混合口径表格里的本金；列标题是「净投入」，叫法不同时写在权益前面。 */
export function capitalColumn(g: PerfGroup, basis: PerfBasis, r: PerfRates): PerfCell {
  const { label, value, remark, equity } = capitalParts(g, basis, r);
  const named = [label !== "净投入" && label, equity].filter(Boolean).join("，");
  return capitalCell(value, [remark, named]);
}

/** 标志的并集，不区分口径。 */
export function flagsOf(perf: Perf): ReadonlySet<string> {
  const all = [perf.rates, ...BASES.map((b) => perf.by_basis?.[b].rates)];
  return new Set(all.flatMap((r) => (r ? [...r.flags, ...r.window.flags] : [])));
}

/** 比率还没算完时的进度。 */
export function warmingProgress(data: StrategiesPerformanceResp): { done: number; total: number } | null {
  if (!data.warming) return null;
  const tracked = data.items.filter((i) => i.perf.status !== "not_tracked");
  return { done: tracked.filter((i) => !i.perf.reasons.includes("warming")).length, total: tracked.length };
}
