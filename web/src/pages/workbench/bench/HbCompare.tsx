import type { ReactNode } from "react";

import type { BenchView, HbPeak, HbView } from "../../../api/types";

function cell(v: number | null | undefined, dp = 0, stale = false): string {
  if (v === null || v === undefined) return "--";
  return `${v.toFixed(dp)}${stale ? " ~" : ""}`;
}

function delta(after: number | null | undefined, before: number | null | undefined, dp = 0): string {
  if (after === null || after === undefined || before === null || before === undefined) return "--";
  const d = after - before;
  return `${d >= 0 ? "+" : ""}${d.toFixed(dp)}`;
}

/** Agent HB 前 / 峰值 / 后对比表。hb_after_fresh=false 时「后」列加 ~。 */
export function HbCompare({ bench }: { bench: BenchView | null }): ReactNode {
  const before: HbView | null = bench?.hb_before ?? null;
  const peak: HbPeak | null = bench?.hb_peak ?? null;
  const after: HbView | null = bench?.hb_after ?? null;
  const stale = bench ? !bench.hb_after_fresh : false;

  const rows: { k: string; b: string; p: string; a: string; d: string }[] = [
    {
      k: "gil_lag_p99_ms",
      b: cell(before?.gil_lag_p99_ms, 1),
      p: cell(peak?.gil_lag_p99_ms, 1),
      a: cell(after?.gil_lag_p99_ms, 1, stale),
      d: delta(after?.gil_lag_p99_ms, before?.gil_lag_p99_ms, 1),
    },
    {
      k: "disp_busy_ms",
      b: cell(before?.disp_busy_ms),
      p: cell(peak?.disp_busy_ms),
      a: cell(after?.disp_busy_ms, 0, stale),
      d: delta(after?.disp_busy_ms, before?.disp_busy_ms),
    },
    {
      k: "disp_q",
      b: cell(before?.disp_q),
      p: cell(peak?.disp_q),
      a: cell(after?.disp_q, 0, stale),
      d: delta(after?.disp_q, before?.disp_q),
    },
  ];

  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">Agent HB 对比</span>
        {stale && <span className="muted">~ = 非压测后新 HB（超时取最新）</span>}
      </div>
      <div className="panel-body flush">
        <table className="hb-compare">
          <thead>
            <tr>
              <th>指标</th>
              <th>前</th>
              <th>峰值</th>
              <th>后</th>
              <th>Δ</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.k}>
                <td>{r.k}</td>
                <td>{r.b}</td>
                <td>{r.p}</td>
                <td>{r.a}</td>
                <td>{r.d}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
