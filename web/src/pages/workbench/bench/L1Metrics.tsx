import type { ReactNode } from "react";

import type { BenchView } from "../../../api/types";
import { L1_DEFAULT_SECTOR, l1MetricCells } from "../../../lib/bench";

/** 模式 2 · L1 批量订阅专属指标：建链（板块解析/批量订阅/LVC 预填）、负载期推送、退订。 */
export function L1Metrics({ bench, sector }: { bench: BenchView | null; sector: string }): ReactNode {
  const l1 = bench?.l1 ?? null;
  const cells = l1MetricCells(l1);
  const shownSector = bench?.sector ?? (sector.trim() || L1_DEFAULT_SECTOR);
  const issues = [
    l1?.prefill_error ? `预填：${l1.prefill_error.code} ${l1.prefill_error.msg}` : null,
    l1?.teardown_error ? `退订：${l1.teardown_error.code} ${l1.teardown_error.msg}` : null,
  ].filter((x): x is string => x !== null);

  const subtitle = l1
    ? `行情源 ${l1.quote_source_agent_id ?? "--"} · ${l1.sub_mode} · 逐轮 get_full_tick ×${l1.requested_count}`
    : "需在当前行情源 Agent 上运行";
  const title = `L1 批量订阅 · ${shownSector}`;

  return (
    <div className="panel">
      <div className="panel-head l1-head">
        <span className="title" title={title}>
          {title}
        </span>
        <span className="sub muted" title={subtitle}>
          {subtitle}
        </span>
      </div>
      <div className="l1-grid">
        {cells.map((c) => (
          <div className="stat-cell" key={c.k} title={c.title}>
            <span className="k">{c.k}</span>
            <span className="v">{c.v}</span>
          </div>
        ))}
      </div>
      {issues.length > 0 && <div className="l1-issues err-text">{issues.join("；")}</div>}
    </div>
  );
}
