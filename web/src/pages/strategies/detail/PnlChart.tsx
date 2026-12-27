/* 累计收益曲线 + 每日收益柱。单独成块按需加载，图表库不进主包。 */

import {
  BaselineSeries,
  ColorType,
  createChart,
  HistogramSeries,
  type IChartApi,
  type ISeriesApi,
} from "lightweight-charts";
import { useEffect, useRef, useState, type ReactNode } from "react";

import { fmtDate8 } from "../../../lib/format";
import { pnlAmount } from "../pnl";

import type { PnlPoint } from "./pnlSeries";

const UP = "240, 51, 75"; // --up
const DOWN = "9, 187, 96"; // --down
const LINE = "#2b3138"; // --line

/** 坐标轴用的缩写金额；精确金额在图上方显示。 */
function axisAmount(v: number): string {
  const a = Math.abs(v);
  if (a >= 1e8) return `${(v / 1e8).toFixed(2)}亿`;
  return a >= 1e4 ? `${(v / 1e4).toFixed(2)}万` : v.toFixed(2);
}

interface ChartRefs {
  chart: IChartApi;
  cum: ISeriesApi<"Baseline">;
  daily: ISeriesApi<"Histogram">;
}

export function PnlChart({ points }: { points: readonly PnlPoint[] }): ReactNode {
  const containerRef = useRef<HTMLDivElement>(null);
  const refs = useRef<ChartRefs | null>(null);
  const [hovered, setHovered] = useState<number | null>(null);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;
    const chart = createChart(el, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: "#8b949e",
        fontSize: 11,
        attributionLogo: false,
        panes: { separatorColor: LINE, enableResize: false },
      },
      localization: { locale: "zh-CN", dateFormat: "yyyy-MM-dd" },
      grid: { vertLines: { visible: false }, horzLines: { color: LINE } },
      rightPriceScale: { borderColor: LINE },
      timeScale: { borderColor: LINE, minBarSpacing: 0.1, fixLeftEdge: true, fixRightEdge: true },
      // 滚轮留给页面滚动
      handleScroll: { mouseWheel: false, vertTouchDrag: false },
      handleScale: { mouseWheel: false },
    });
    const priceFormat = { type: "custom", formatter: axisAmount, minMove: 0.01 } as const;
    const cum = chart.addSeries(BaselineSeries, {
      baseValue: { type: "price", price: 0 },
      topLineColor: `rgb(${UP})`,
      topFillColor1: `rgba(${UP}, 0.25)`,
      topFillColor2: `rgba(${UP}, 0.03)`,
      bottomLineColor: `rgb(${DOWN})`,
      bottomFillColor1: `rgba(${DOWN}, 0.03)`,
      bottomFillColor2: `rgba(${DOWN}, 0.25)`,
      lineWidth: 2,
      priceLineVisible: false,
      priceFormat,
    });
    const daily = chart.addSeries(HistogramSeries, { priceLineVisible: false, lastValueVisible: false, priceFormat }, 1);
    chart.panes()[0]?.setStretchFactor(2);
    chart.panes()[1]?.setStretchFactor(1);
    chart.subscribeCrosshairMove((e) => setHovered(e.point && e.logical !== undefined ? e.logical : null));
    refs.current = { chart, cum, daily };
    return () => {
      refs.current = null;
      chart.remove();
    };
  }, []);

  const shape = `${points[0]?.day}|${points.length}`;
  useEffect(() => {
    const r = refs.current;
    if (!r) return;
    // 缺数的日子只占位，不画成 0
    r.cum.setData(
      points.map((p) => ({ time: fmtDate8(p.day), ...(p.cum_e4 !== null && { value: p.cum_e4 / 10_000 }) })),
    );
    r.daily.setData(
      points.map((p) => ({
        time: fmtDate8(p.day),
        ...(p.pnl_e4 !== null && {
          value: p.pnl_e4 / 10_000,
          color: `rgba(${p.pnl_e4 >= 0 ? UP : DOWN}, ${p.live ? 0.4 : 0.8})`,
        }),
      })),
    );
  }, [points]);

  // 定时刷新只更新数值时，保留用户缩放后的范围
  useEffect(() => refs.current?.chart.timeScale().fitContent(), [shape]);

  const p = points[hovered ?? points.length - 1] ?? points[points.length - 1];
  const cum = pnlAmount(p?.cum_e4 ?? null);
  const pnl = pnlAmount(p?.pnl_e4 ?? null);
  return (
    <>
      <div className="pnl-readout">
        <span className="mono">{fmtDate8(p?.day)}</span>
        <span>
          累计 <strong className={`mono ${cum.cls}`}>{cum.text}</strong>
        </span>
        <span>
          当日 <strong className={`mono ${pnl.cls}`}>{pnl.text}</strong>
        </span>
        <span className="muted">
          {[p?.live && "未收盘", p?.estimated && "估算", p?.pnl_e4 === null && "缺数"].filter(Boolean).join(" · ")}
        </span>
      </div>
      <div ref={containerRef} className="pnl-chart" role="img" aria-label="累计收益曲线与每日收益柱状图" />
    </>
  );
}
