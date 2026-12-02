import { useEffect, useRef, useState, type ReactNode } from "react";

import { fmtUs } from "../../../lib/format";

/** ResizeObserver 容器尺寸（手写 SVG 需要像素坐标）。 */
export function useElementSize<T extends HTMLElement>(): [React.RefObject<T>, { w: number; h: number }] {
  const ref = useRef<T>(null);
  const [size, setSize] = useState({ w: 0, h: 0 });
  useEffect(() => {
    const el = ref.current;
    if (!el) return;
    const ro = new ResizeObserver((entries) => {
      const entry = entries[0];
      if (entry) setSize({ w: entry.contentRect.width, h: entry.contentRect.height });
    });
    ro.observe(el);
    return () => ro.disconnect();
  }, []);
  return [ref, size];
}

const PAD_L = 64;
const PAD_R = 12;
const PAD_T = 10;
const PAD_B = 22;

/** 逐笔折线图：x=序号、y=ms，折线+点，P50/P99 虚线。 */
export function SeqChart({
  samplesUs,
  p50Us,
  p99Us,
}: {
  samplesUs: number[];
  p50Us: number | null;
  p99Us: number | null;
}): ReactNode {
  const [ref, { w, h }] = useElementSize<HTMLDivElement>();

  const inner: ReactNode = (() => {
    if (samplesUs.length === 0 || w < 80 || h < 60) return null;
    const maxUs = Math.max(...samplesUs, p99Us ?? 0, 1);
    const minUs = Math.min(...samplesUs, 0);
    const span = Math.max(1, maxUs - minUs);
    const x0 = PAD_L;
    const x1 = w - PAD_R;
    const y0 = h - PAD_B;
    const y1 = PAD_T;
    const x = (i: number): number => x0 + (samplesUs.length === 1 ? 0.5 : i / (samplesUs.length - 1)) * (x1 - x0);
    const y = (us: number): number => y0 - ((us - minUs) / span) * (y0 - y1);

    const points = samplesUs.map((us, i) => `${x(i).toFixed(1)},${y(us).toFixed(1)}`).join(" ");
    const guide = (us: number, label: string, color: string): ReactNode => {
      const gy = y(us);
      return (
        <g key={label}>
          <line x1={x0} x2={x1} y1={gy} y2={gy} stroke={color} strokeDasharray="4 3" strokeWidth={1} />
          <text x={4} y={gy + 3} fontSize={10} fill={color} fontFamily="var(--mono)">
            {label} {fmtUs(us)}
          </text>
        </g>
      );
    };

    return (
      <svg width={w} height={h} role="img" aria-label="逐笔延时折线图">
        <line x1={x0} x2={x1} y1={y0} y2={y0} stroke="var(--line)" />
        <line x1={x0} x2={x0} y1={y1} y2={y0} stroke="var(--line)" />
        <text x={4} y={y1 + 6} fontSize={10} fill="var(--fg2)" fontFamily="var(--mono)">
          {fmtUs(maxUs)} ms
        </text>
        <text x={x1 - 40} y={h - 8} fontSize={10} fill="var(--fg2)" fontFamily="var(--mono)">
          #{samplesUs.length}
        </text>
        {p50Us !== null && guide(p50Us, "P50", "var(--accent)")}
        {p99Us !== null && guide(p99Us, "P99", "var(--warn)")}
        <polyline points={points} fill="none" stroke="var(--accent)" strokeWidth={1.2} />
        {samplesUs.length <= 300 &&
          samplesUs.map((us, i) => <circle key={i} cx={x(i)} cy={y(us)} r={1.6} fill="var(--accent)" />)}
      </svg>
    );
  })();

  return (
    <div ref={ref} className="chart-box">
      {samplesUs.length === 0 && <div className="chart-empty">暂无样本</div>}
      {inner}
    </div>
  );
}
