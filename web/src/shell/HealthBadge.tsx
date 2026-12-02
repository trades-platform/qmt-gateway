import type { ReactNode } from "react";

import type { HealthView } from "../api/types";
import { Dot } from "../ui/Dot";

/** TopBar 左侧：节点健康（色点+文字双编码）、Agents x/y、未知单琥珀计数。 */
export function HealthBadge({ health }: { health: HealthView | null }): ReactNode {
  if (!health) {
    return (
      <div className="health-badge">
        <span className="status-inline">
          <Dot tone="muted" />
          <span>连接中…</span>
        </span>
      </div>
    );
  }
  const safe = health.safe_mode;
  return (
    <div className="health-badge">
      <span className="node" title={`db_uuid=${health.db_uuid}`}>
        node {health.node_id}
      </span>
      <span className="status-inline" title={health.safe_mode_reason ?? undefined}>
        <Dot tone={safe ? "warn" : "ok"} />
        <span>{safe ? "SAFE_MODE" : "正常"}</span>
      </span>
      <span className="num">
        Agents {health.agents_connected}/{health.agents_total}
      </span>
      {health.unknown_orders > 0 && (
        <span className="status-inline" title="未知来源在途单">
          <Dot tone="warn" />
          <span className="num">未知单 {health.unknown_orders}</span>
        </span>
      )}
    </div>
  );
}
