/* 历史回看的图表：净值与回撤、月年收益率、累计金额。单独成块按需加载，图表库不进主包。 */

import {
  BaselineSeries,
  ColorType,
  createChart,
  HistogramSeries,
  LineSeries,
  LineStyle,
  type AutoscaleInfo,
  type BaselineData,
  type IChartApi,
  type LineData,
  type WhitespaceData,
} from "lightweight-charts";
import { useEffect, useRef, useState, type ReactNode } from "react";

import type { HistoryBreak, HistoryBucket, HistoryPeriod, PerfLive } from "../../../api/strategies";
import { drawdownText, navText, ratioText } from "../perf";
import { pnlAmount } from "../pnl";

import { bucketLabel, gapIndexes, lineShape, rateLines, type LineShape, type RateLine } from "./returnsSeries";

export interface ReturnsChartProps {
  period: HistoryPeriod;
  mode: "rate" | "amount";
  buckets: readonly HistoryBucket[];
  breaks: readonly HistoryBreak[];
  /** 只有日图画今日 */
  live: PerfLive | null;
  /** 每个桶末的累计金额，与 `buckets` 等长 */
  cum: readonly (number | null)[];
  /** 读屏说明 */
  summary: string;
}

type Data = Pick<ReturnsChartProps, "buckets" | "breaks" | "live" | "cum">;
type Point = LineData<string> | WhitespaceData<string>;

const CLEAR = "transparent";
const PERIOD_WORD: Record<HistoryPeriod, string> = { day: "当日", month: "当月", year: "当年" };
const DATE_FORMAT: Record<HistoryPeriod, string> = { day: "yyyy-MM-dd", month: "yyyy-MM", year: "yyyy" };
/** 月、年图每个桶最多占的宽度，以及价格轴的宽度 */
const BUCKET_PX = 72;
const AXIS_PX = 80;

const HIDDEN_BASELINE: Partial<BaselineData<string>> = {
  topLineColor: CLEAR,
  topFillColor1: CLEAR,
  topFillColor2: CLEAR,
  bottomLineColor: CLEAR,
  bottomFillColor1: CLEAR,
  bottomFillColor2: CLEAR,
};

const timeOf = (key: string): string => `${bucketLabel(key)}-01-01`.slice(0, 10);

/** 坐标轴用的缩写金额；精确金额在图上方显示。 */
function axisAmount(v: number): string {
  const a = Math.abs(v);
  if (a >= 1e8) return `${(v / 1e8).toFixed(2)}亿`;
  return a >= 1e4 ? `${(v / 1e4).toFixed(2)}万` : v.toFixed(2);
}

function palette() {
  const css = getComputedStyle(document.documentElement);
  const color = (name: string): string => css.getPropertyValue(name).trim();
  const alpha = (hex: string, a: number): string => {
    const n = Number.parseInt(hex.slice(1), 16);
    return `rgba(${n >> 16}, ${(n >> 8) & 255}, ${n & 255}, ${a})`;
  };
  return { up: color("--up"), down: color("--down"), line: color("--line"), muted: color("--fg2"), accent: color("--accent"), alpha };
}
type Palette = ReturnType<typeof palette>;

const format = (formatter: (v: number) => string) => ({ type: "custom", formatter, minMove: 0.0001 }) as const;
const quiet = { priceLineVisible: false, lastValueVisible: false } as const;

/** 两侧都没有连线的点画成圆点。两格的坐标轴不同，所以每格各有一个，数量固定，与断点多少无关。 */
function addDots(chart: IChartApi, color: string, pane: number) {
  return chart.addSeries(
    LineSeries,
    { ...quiet, color, lineVisible: false, pointMarkersVisible: true, pointMarkersRadius: 3, crosshairMarkerVisible: false },
    pane,
  );
}

const pointsOf = (data: Data, { dots }: LineShape, values: readonly (number | null)[], scale: (v: number) => number): Point[] =>
  dots.map((i) => ({ time: timeOf(data.buckets[i]!.key), value: scale(values[i]!) }));

/** 净值（上格）和回撤（下格）。回撤画成负值，坐标轴显示为正。 */
function dayRate(chart: IChartApi, c: Palette): (data: Data) => void {
  const dashed = { ...quiet, lineStyle: LineStyle.Dashed, lineWidth: 2, crosshairMarkerVisible: false } as const;
  const pct = format((v) => `${Math.abs(v).toFixed(2)}%`);
  const grey = c.alpha(c.muted, 0.9);
  const nav = chart.addSeries(LineSeries, {
    color: c.accent,
    lineWidth: 2,
    priceLineVisible: false,
    priceFormat: format((v) => v.toFixed(4)),
  });
  const navLive = chart.addSeries(LineSeries, { ...dashed, color: c.accent });
  const navDots = addDots(chart, c.accent, 0);
  const fill = [c.alpha(c.muted, 0.05), c.alpha(c.muted, 0.3)] as const;
  const dd = chart.addSeries(
    BaselineSeries,
    {
      ...quiet,
      baseValue: { type: "price", price: 0 },
      topLineColor: grey,
      topFillColor1: CLEAR,
      topFillColor2: CLEAR,
      bottomLineColor: grey,
      bottomFillColor1: fill[0],
      bottomFillColor2: fill[1],
      lineWidth: 1,
      priceFormat: pct,
      // 坐标轴总是从 0% 开始，否则一直没回到高点的区间看起来像没有回撤
      autoscaleInfoProvider: (original: () => AutoscaleInfo | null) => {
        const info = original();
        if (!info?.priceRange) return info;
        return { ...info, priceRange: { minValue: Math.min(info.priceRange.minValue, -0.1), maxValue: 0 } };
      },
    },
    1,
  );
  const ddLive = chart.addSeries(LineSeries, { ...dashed, lineWidth: 1, color: grey, priceFormat: pct }, 1);
  const ddDots = addDots(chart, grey, 1);

  return (data) => {
    const lines = rateLines(data.buckets, data.breaks, data.live);
    const today = data.live && timeOf(data.live.day);
    const last = data.buckets.at(-1);
    const solid = (l: RateLine, scale: (v: number) => number, hidden: object): Point[] => [
      ...data.buckets.map((b, i): Point => {
        const v = l.values[i] ?? null;
        return { time: timeOf(b.key), ...(v !== null && { value: scale(v), ...(l.cut.has(i) && hidden) }) };
      }),
      ...(today ? [{ time: today }] : []),
    ];
    const tail = (l: RateLine, scale: (v: number) => number): Point[] =>
      l.dashed && last && today
        ? [
            { time: timeOf(last.key), value: scale(l.values.at(-1)!) },
            { time: today, value: scale(l.live!) },
          ]
        : [];
    const dots = (l: RateLine, scale: (v: number) => number): Point[] => [
      ...pointsOf(data, l, l.values, scale),
      ...(today && l.live !== null && !l.dashed ? [{ time: today, value: scale(l.live) }] : []),
    ];
    const navScale = (v: number): number => v / 1e6;
    const ddScale = (v: number): number => -v / 1e4;
    nav.setData(solid(lines.nav, navScale, { color: CLEAR }));
    navLive.setData(tail(lines.nav, navScale));
    navDots.setData(dots(lines.nav, navScale));
    dd.setData(solid(lines.drawdown, ddScale, HIDDEN_BASELINE));
    ddLive.setData(tail(lines.drawdown, ddScale));
    ddDots.setData(dots(lines.drawdown, ddScale));
  };
}

/** 月、年：收益率柱，下格是期内最大回撤；期末回撤会掩盖月中跌过又涨回的情况，只写在读数行。 */
function longRate(chart: IChartApi, c: Palette): (data: Data) => void {
  const ret = chart.addSeries(HistogramSeries, { ...quiet, priceFormat: format((v) => `${v.toFixed(2)}%`) });
  const dd = chart.addSeries(
    HistogramSeries,
    { ...quiet, color: c.alpha(c.muted, 0.6), priceFormat: format((v) => `${Math.abs(v).toFixed(2)}%`) },
    1,
  );
  return ({ buckets }) => {
    ret.setData(
      buckets.map(({ key, return_ppm: v }) => ({
        time: timeOf(key),
        ...(v !== null && { value: v / 1e4, color: c.alpha(v >= 0 ? c.up : c.down, 0.8) }),
      })),
    );
    dd.setData(
      buckets.map(({ key, max_drawdown_ppm: v }) => ({ time: timeOf(key), ...(v !== null && { value: -v / 1e4 }) })),
    );
  };
}

function amount(chart: IChartApi, c: Palette): (data: Data) => void {
  const priceFormat = format(axisAmount);
  const cum = chart.addSeries(BaselineSeries, {
    baseValue: { type: "price", price: 0 },
    topLineColor: c.up,
    topFillColor1: c.alpha(c.up, 0.25),
    topFillColor2: c.alpha(c.up, 0.03),
    bottomLineColor: c.down,
    bottomFillColor1: c.alpha(c.down, 0.03),
    bottomFillColor2: c.alpha(c.down, 0.25),
    lineWidth: 2,
    priceLineVisible: false,
    priceFormat,
  });
  const dots = addDots(chart, c.accent, 0);
  const each = chart.addSeries(HistogramSeries, { ...quiet, priceFormat }, 1);
  return (data) => {
    const { buckets, live } = data;
    const keys = [...buckets.map((b) => b.key), ...(live ? [live.day] : [])];
    const values = [...data.cum, ...(live ? [liveCum(data)] : [])];
    const shape = lineShape(values, gapIndexes(values));
    const yuan = (v: number): number => v / 1e4;
    cum.setData(
      keys.map((key, i) => {
        const v = values[i] ?? null;
        return { time: timeOf(key), ...(v !== null && { value: yuan(v), ...(shape.cut.has(i) && HIDDEN_BASELINE) }) };
      }),
    );
    dots.setData(shape.dots.map((i) => ({ time: timeOf(keys[i]!), value: yuan(values[i]!) })));
    each.setData(
      keys.map((key, i) => {
        const v = i < buckets.length ? buckets[i]!.pnl_e4 : live!.pnl_e4;
        const color = v !== null && c.alpha(v >= 0 ? c.up : c.down, i < buckets.length ? 0.8 : 0.4);
        return { time: timeOf(key), ...(v !== null && color && { value: yuan(v), color }) };
      }),
    );
  };
}

function liveCum({ cum, live }: Data): number | null {
  const base = cum.at(-1) ?? null;
  return base === null || live === null || live.pnl_e4 === null ? null : base + live.pnl_e4;
}

interface Reading {
  label: string;
  nav: number | null;
  ppm: number | null;
  drawdown: number | null;
  /** 月、年：期末距历史高点 */
  endDrawdown: number | null;
  pnl: number | null;
  cum: number | null;
  status: string;
}

function readingAt(props: ReturnsChartProps, i: number): Reading | null {
  const { period, buckets, live, cum } = props;
  const b = buckets[i];
  if (b) {
    return {
      label: bucketLabel(b.key),
      nav: b.nav_e6,
      ppm: b.return_ppm,
      drawdown: period === "day" ? b.drawdown_ppm : b.max_drawdown_ppm,
      endDrawdown: period === "day" ? null : b.drawdown_ppm,
      pnl: b.pnl_e4,
      cum: cum[i] ?? null,
      status: [b.kind === "gap" && "缺收盘价", !b.ended && "未结束", b.estimated && "估算"].filter(Boolean).join(" · "),
    };
  }
  return (
    live && {
      label: bucketLabel(live.day),
      nav: live.nav_e6,
      ppm: live.return_ppm,
      drawdown: live.drawdown_ppm,
      endDrawdown: null,
      pnl: live.pnl_e4,
      cum: liveCum(props),
      status: ["盘中，未收盘", live.estimated && "估算"].filter(Boolean).join(" · "),
    }
  );
}

function Readout({ r, period, mode }: { r: Reading; period: HistoryPeriod; mode: "rate" | "amount" }): ReactNode {
  const item = (label: string, text: string, cls = ""): ReactNode => (
    <span>
      {label} <strong className={`mono ${cls}`}>{text}</strong>
    </span>
  );
  const dd = (v: number | null): string => (v === null ? "—" : drawdownText(v));
  const value = (label: string, v: { text: string; cls: string }): ReactNode => item(label, v.text, v.cls);
  return (
    <div className="pnl-readout">
      <span className="mono">{r.label}</span>
      {mode === "rate" ? (
        <>
          {item("净值", navText(r.nav))}
          {value(PERIOD_WORD[period], ratioText(r.ppm))}
          {item(period === "day" ? "回撤" : "期内最大回撤", dd(r.drawdown))}
          {r.endDrawdown !== null && item(period === "month" ? "月末距高点" : "年末距高点", dd(r.endDrawdown))}
        </>
      ) : (
        <>
          {value("累计", pnlAmount(r.cum))}
          {value(PERIOD_WORD[period], pnlAmount(r.pnl))}
        </>
      )}
      <span className="muted">{r.status}</span>
    </div>
  );
}

/** 换周期或换图时由调用方设 `key` 重建。 */
export function ReturnsChart(props: ReturnsChartProps): ReactNode {
  const { period, mode, buckets, breaks, live, cum, summary } = props;
  const containerRef = useRef<HTMLDivElement>(null);
  const refs = useRef<{ chart: IChartApi; paint: (data: Data) => void } | null>(null);
  const [hovered, setHovered] = useState<number | null>(null);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const c = palette();
    const chart = createChart(el, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: CLEAR },
        textColor: c.muted,
        fontSize: 11,
        attributionLogo: false,
        panes: { separatorColor: c.line, enableResize: false },
      },
      localization: { locale: "zh-CN", dateFormat: DATE_FORMAT[period] },
      grid: { vertLines: { visible: false }, horzLines: { color: c.line } },
      rightPriceScale: { borderColor: c.line },
      // 不要开 enableConflation：合并点会丢掉逐点颜色，断线就失效了
      timeScale: { borderColor: c.line, minBarSpacing: 0.1, fixLeftEdge: true, fixRightEdge: true },
      // 滚轮留给页面滚动
      handleScroll: { mouseWheel: false, vertTouchDrag: false },
      handleScale: { mouseWheel: false },
    });
    const paint = mode === "amount" ? amount(chart, c) : period === "day" ? dayRate(chart, c) : longRate(chart, c);
    chart.panes()[0]?.setStretchFactor(2);
    chart.panes()[1]?.setStretchFactor(1);
    chart.subscribeCrosshairMove((e) => setHovered(e.point && e.logical !== undefined ? e.logical : null));
    refs.current = { chart, paint };
    return () => {
      refs.current = null;
      chart.remove();
    };
  }, [period, mode]);

  useEffect(() => refs.current?.paint({ buckets, breaks, live, cum }), [buckets, breaks, live, cum, period, mode]);

  // 定时刷新和当日收盘只在右侧变化，保留用户缩放后的范围；取到更早的数据才重新铺满
  const first = buckets[0]?.key;
  useEffect(() => refs.current?.chart.timeScale().fitContent(), [first, period, mode]);

  const reading = (hovered !== null && readingAt(props, hovered)) || readingAt(props, buckets.length - (live ? 0 : 1));
  return (
    <>
      {reading && <Readout r={reading} period={period} mode={mode} />}
      <div
        ref={containerRef}
        className="ret-chart"
        role="img"
        aria-label={summary}
        style={period === "day" ? undefined : { maxWidth: buckets.length * BUCKET_PX + AXIS_PX }}
      />
    </>
  );
}
