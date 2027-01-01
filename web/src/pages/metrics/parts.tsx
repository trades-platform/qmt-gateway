/* 实时视图共用的单元格与耗时图。 */

import type { KeyboardEvent, ReactNode } from "react";

import { fmtInt } from "../../lib/format";
import { Segmented, type SegmentedProps } from "../../ui/Segmented";

import { MIN_SAMPLES, type Latency } from "./live";
import { latencyText } from "./texts";

/** 次数单元格：0 用次要颜色 */
export function NumTd({ v }: { v: number | null }): ReactNode {
  return <td className={v ? "n" : "n z"}>{v === null ? "—" : fmtInt(v)}</td>;
}

/* 全页统一刻度，不同方法可以上下比较 */
const LO = Math.log10(100);
const HI = Math.log10(30_000_000);
const xOf = (us: number): string => `${Math.min(100, Math.max(0, ((Math.log10(us) - LO) / (HI - LO)) * 100))}%`;
const TICKS: readonly [number, string][] = [
  [1e3, "1ms"],
  [1e4, "10"],
  [1e5, "100"],
  [1e6, "1s"],
  [1e7, "10s"],
];

function LatencyBar({ l }: { l: Latency }): ReactNode {
  const end = l.p99 ?? l.p95;
  return (
    <div className="mx-lat" aria-hidden="true">
      {TICKS.map(([us]) => (
        <i key={us} style={{ left: xOf(us) }} />
      ))}
      {l.p50 !== null && end !== null && (
        <span className="r" style={{ left: xOf(l.p50), right: `calc(100% - ${xOf(end)})` }} />
      )}
      {l.p99 !== null && <span className="q" style={{ left: xOf(l.p99) }} />}
      {l.p50 !== null && <span className="p" style={{ left: xOf(l.p50) }} />}
    </div>
  );
}

/** p50 / p95 / p99 与耗时图，共四列 */
export function LatencyTds({ l }: { l: Latency }): ReactNode {
  return (
    <>
      {(["p50", "p95", "p99"] as const).map((p) => (
        <td
          key={p}
          className={l[p] === null ? "n z" : "n"}
          title={
            l[p] !== null
              ? undefined
              : l.n > 0
                ? `只有 ${l.n} 个样本，${p} 至少要 ${MIN_SAMPLES[p]} 个`
                : "没有成功的调用"
          }
        >
          {latencyText(l[p])}
        </td>
      ))}
      <td className="lat">
        <LatencyBar l={l} />
      </td>
    </>
  );
}

export function LatencyThs(): ReactNode {
  return (
    <>
      <th className="n">p50</th>
      <th className="n">p95</th>
      <th className="n">p99</th>
      <th className="lat">
        <div className="mx-axis" aria-hidden="true">
          {TICKS.map(([us, text]) => (
            <span key={us} style={{ left: xOf(us) }}>
              {text}
            </span>
          ))}
        </div>
      </th>
    </>
  );
}

/** "原因 次数、原因 次数" */
export function Breakdown({
  label,
  rows,
  text = (s) => s,
}: {
  label: string;
  rows: readonly (readonly [string, number])[];
  text?: (code: string) => string;
}): ReactNode {
  if (rows.length === 0) return null;
  return (
    <div className="mx-reason">
      {label}：
      {rows.map(([code, n], i) => (
        <span key={code} title={text(code) === code ? undefined : code}>
          {i > 0 && "，"}
          {text(code)} <span className="mono">{fmtInt(n)}</span>
        </span>
      ))}
    </div>
  );
}

/** 单选按钮组，支持左右方向键 */
export function Choice<T extends string>(props: SegmentedProps<T>): ReactNode {
  const { options, value, onChange } = props;
  function onKeyDown(e: KeyboardEvent<HTMLSpanElement>): void {
    const step = { ArrowRight: 1, ArrowLeft: -1 }[e.key];
    if (step === undefined) return;
    e.preventDefault();
    const i = options.findIndex((o) => o.value === value);
    const next = (i + step + options.length) % options.length;
    onChange(options[next]!.value);
    e.currentTarget.querySelectorAll("button")[next]?.focus();
  }
  return (
    <span onKeyDown={onKeyDown}>
      <Segmented {...props} />
    </span>
  );
}
