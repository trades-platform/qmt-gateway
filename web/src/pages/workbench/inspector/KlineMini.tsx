/* KlineMini —— lightweight-charts v5 API（addSeries(CandlestickSeries, ...)），§7.5。 */

import { useEffect, useRef, type ReactNode } from "react";
import {
  CandlestickSeries,
  ColorType,
  createChart,
  HistogramSeries,
  type UTCTimestamp,
} from "lightweight-charts";

import type { KBar } from "../../../api/types";
import { priceDp } from "../../../lib/format";

const UP = "#f0334b"; // 红涨
const DOWN = "#09bb60"; // 绿跌

export function KlineMini({ bars, tickE4 }: { bars: KBar[]; tickE4: number | null }): ReactNode {
  const containerRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    const el = containerRef.current;
    if (!el) return;

    const tick = tickE4 ?? 1;
    const chart = createChart(el, {
      autoSize: true,
      layout: {
        background: { type: ColorType.Solid, color: "transparent" },
        textColor: "#8b949e",
        fontSize: 11,
        attributionLogo: false,
      },
      grid: {
        vertLines: { color: "#2b3138" },
        horzLines: { color: "#2b3138" },
      },
      rightPriceScale: { borderColor: "#2b3138" },
      timeScale: { borderColor: "#2b3138", timeVisible: true, secondsVisible: false },
    });

    const candle = chart.addSeries(CandlestickSeries, {
      upColor: UP,
      borderUpColor: UP,
      wickUpColor: UP,
      downColor: DOWN,
      borderDownColor: DOWN,
      wickDownColor: DOWN,
      priceFormat: { type: "price", precision: priceDp(tick), minMove: tick / 10000 },
    });
    const volume = chart.addSeries(HistogramSeries, {
      priceScaleId: "vol",
      priceFormat: { type: "volume" },
    });
    chart.priceScale("vol").applyOptions({ scaleMargins: { top: 0.8, bottom: 0 } });

    // 喂数前再做一次升序 + 去重（同 t_ms 保留最后一条）
    const sorted = [...bars].sort((a, b) => a.t_ms - b.t_ms);
    const deduped = sorted.filter((b, i) => i === sorted.length - 1 || sorted[i + 1]!.t_ms !== b.t_ms);

    candle.setData(
      deduped.map((b) => ({
        time: (Math.trunc(b.t_ms / 1000) + 28800) as UTCTimestamp, // 北京时间显示
        open: b.o_e4 / 10000,
        high: b.h_e4 / 10000,
        low: b.l_e4 / 10000,
        close: b.c_e4 / 10000,
      })),
    );
    volume.setData(
      deduped.map((b) => ({
        time: (Math.trunc(b.t_ms / 1000) + 28800) as UTCTimestamp,
        value: b.v,
        color: b.c_e4 >= b.o_e4 ? "rgba(240, 51, 75, 0.5)" : "rgba(9, 187, 96, 0.5)",
      })),
    );
    chart.timeScale().fitContent();

    return () => chart.remove();
  }, [bars, tickE4]);

  // 高度由外层 .kline-chart-slot 决定（分栏 clamp / 仅图撑满），autoSize 跟随容器
  return <div ref={containerRef} className="kline-chart" />;
}
