import type { ReactNode } from "react";

import { fmtUsFloat } from "../../../lib/format";
import { binSamples } from "../../../lib/hist";
import { useElementSize } from "./SeqChart";

const PAD_L = 64;
const PAD_R = 12;
const PAD_T = 10;
const PAD_B = 22;

/** 分位数直方图：[min,max] 等宽 20 箱（min==max 1 箱），P50/P90/P99 竖线。 */
export function HistChart({
  samplesUs,
  p50Us,
  p90Us,
  p99Us,
}: {
  samplesUs: number[];
  p50Us: number | null;
  p90Us: number | null;
  p99Us: number | null;
}): ReactNode {
  const [ref, { w, h }] = useElementSize<HTMLDivElement>();
  const hist = binSamples(samplesUs, 20);

  const inner: ReactNode = (() => {
    if (!hist || w < 80 || h < 60) return null;
    const x0 = PAD_L;
    const x1 = w - PAD_R;
    const y0 = h - PAD_B;
    const y1 = PAD_T;
    const maxCount = Math.max(...hist.counts, 1);
    const n = hist.counts.length;
    const slot = (x1 - x0) / n;
    const barW = Math.max(1, slot - 2);
    const xOf = (us: number): number =>
      hist.binWidth === 0 ? x0 + (x1 - x0) / 2 : x0 + ((us - hist.min) / (hist.max - hist.min)) * (x1 - x0);

    const marker = (us: number | null, label: string, color: string): ReactNode => {
      if (us === null) return null;
      const mx = xOf(us);
      return (
        <g key={label}>
          <line x1={mx} x2={mx} y1={y1} y2={y0} stroke={color} strokeWidth={1} />
          <text x={mx + 2} y={y1 + 8} fontSize={10} fill={color} fontFamily="var(--mono)">
            {label}
          </text>
        </g>
      );
    };

    return (
      <svg width={w} height={h} role="img" aria-label="延时直方图">
        <line x1={x0} x2={x1} y1={y0} y2={y0} stroke="var(--line)" />
        <line x1={x0} x2={x0} y1={y1} y2={y0} stroke="var(--line)" />
        {hist.counts.map((c, i) => {
          const bh = (c / maxCount) * (y0 - y1);
          return (
            <rect
              key={i}
              x={x0 + i * slot + 1}
              y={y0 - bh}
              width={barW}
              height={bh}
              fill="var(--accent)"
              opacity={0.75}
            >
              <title>
                [{fmtUsFloat(hist.edges[i]!)}, {fmtUsFloat(hist.edges[i + 1]!)}] ms × {c}
              </title>
            </rect>
          );
        })}
        <text x={x0} y={h - 8} fontSize={10} fill="var(--fg2)" fontFamily="var(--mono)">
          {fmtUsFloat(hist.min)} ms
        </text>
        <text x={x1 - 72} y={h - 8} fontSize={10} fill="var(--fg2)" fontFamily="var(--mono)">
          {fmtUsFloat(hist.max)} ms
        </text>
        {marker(p50Us, "P50", "var(--accent)")}
        {marker(p90Us, "P90", "var(--warn)")}
        {marker(p99Us, "P99", "var(--danger)")}
      </svg>
    );
  })();

  return (
    <div ref={ref} className="chart-box">
      {!hist && <div className="chart-empty">暂无样本</div>}
      {inner}
    </div>
  );
}
