import type { ReactNode } from "react";

import type { BenchStats } from "../../../api/types";
import { fmtUs } from "../../../lib/format";

/** avg/stddev 后端保留 1 位小数（非整数），这里直接浮点格式化显示。 */
function fmtMsFloat(us: number): string {
  return (us / 1000).toFixed(3);
}

/** 9 格统计面板：ms 3 位，Ops/s 2 位。统计只在后端算（§D8），前端仅展示。 */
export function StatsGrid({ stats }: { stats: BenchStats | null }): ReactNode {
  const cells: { k: string; v: string }[] = [
    { k: "Min", v: stats ? `${fmtUs(stats.min_us)} ms` : "--" },
    { k: "Avg", v: stats ? `${fmtMsFloat(stats.avg_us)} ms` : "--" },
    { k: "P50", v: stats ? `${fmtUs(stats.p50_us)} ms` : "--" },
    { k: "P90", v: stats ? `${fmtUs(stats.p90_us)} ms` : "--" },
    { k: "P95", v: stats ? `${fmtUs(stats.p95_us)} ms` : "--" },
    { k: "P99", v: stats ? `${fmtUs(stats.p99_us)} ms` : "--" },
    { k: "Max", v: stats ? `${fmtUs(stats.max_us)} ms` : "--" },
    { k: "StdDev", v: stats ? `${fmtMsFloat(stats.stddev_us)} ms` : "--" },
    { k: "Ops/s", v: stats ? stats.ops_per_s.toFixed(2) : "--" },
  ];
  return (
    <div className="stats-grid">
      {cells.map((c) => (
        <div className="stat-cell" key={c.k}>
          <span className="k">{c.k}</span>
          <span className="v">{c.v}</span>
        </div>
      ))}
    </div>
  );
}
