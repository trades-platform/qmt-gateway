import { useState, type ReactNode } from "react";

import type { AgentView } from "../api/types";
import { fmtUs } from "../lib/format";
import { Dot, type DotTone } from "../ui/Dot";
import { Popover } from "../ui/Popover";
import { Tag } from "../ui/Tag";

const STATUS_TONE: Record<AgentView["status"], DotTone> = {
  ONLINE: "ok",
  DEGRADED: "warn",
  OFFLINE: "muted",
};
const STATUS_TEXT: Record<AgentView["status"], string> = {
  ONLINE: "在线",
  DEGRADED: "降级",
  OFFLINE: "离线",
};
const BUSY_TEXT: Record<NonNullable<AgentView["busy"]>, string> = {
  BENCH: "压测中",
  ORDER_LOOP: "闭环中",
};

export function transportLabel(a: Pick<AgentView, "transport">): string | null {
  if (a.transport === "tcp") return "TCP";
  if (a.transport === "zmq+tcp") return "ZMQ";
  if (a.transport === "npipe") return "PIPE";
  return null;
}

function AgentMeta({ a }: { a: AgentView }): ReactNode {
  return (
    <span className="line2">
      <span>
        RTT p50 {a.ping?.p50_rtt_us != null ? `${fmtUs(a.ping.p50_rtt_us)} ms` : "--"}
      </span>
      <span>GIL p99 {a.hb != null ? `${a.hb.gil_lag_p99_ms.toFixed(1)} ms` : "--"}</span>
    </span>
  );
}

/** Agent 选择器：行内含传输/派发模式标签、状态、RTT、GIL、busy 徽标。 */
export function AgentPicker({
  agents,
  value,
  onChange,
}: {
  agents: AgentView[];
  value: string | null;
  onChange: (id: string) => void;
}): ReactNode {
  const [open, setOpen] = useState(false);
  const current = agents.find((a) => a.agent_id === value) ?? null;

  return (
    <span className="popover-wrap">
      <button
        type="button"
        className="btn picker-btn"
        onClick={() => setOpen((v) => !v)}
        aria-haspopup="dialog"
        aria-expanded={open}
      >
        <span className="picker-btn-face">
          {current ? (
            <>
              <Dot tone={STATUS_TONE[current.status]} />
              <span className="id">{current.agent_id}</span>
              {transportLabel(current) && <Tag>{transportLabel(current)}</Tag>}
              {current.dispatch_mode && <Tag>{current.dispatch_mode}</Tag>}
            </>
          ) : (
            <span className="muted">选择 Agent</span>
          )}
        </span>
        <span className="muted">▾</span>
      </button>
      <Popover open={open} onClose={() => setOpen(false)}>
        {agents.length === 0 && <div className="table-empty">暂无 Agent</div>}
        {agents.map((a) => (
          <button
            key={a.agent_id}
            type="button"
            className={`picker-row${a.agent_id === value ? " selected" : ""}`}
            onClick={() => {
              onChange(a.agent_id);
              setOpen(false);
            }}
          >
            <span className="line1">
              <Dot tone={STATUS_TONE[a.status]} />
              <span className="id">{a.agent_id}</span>
              <span className="muted">· {a.provider}</span>
              {transportLabel(a) && <Tag>{transportLabel(a)}</Tag>}
              {a.dispatch_mode && <Tag>{a.dispatch_mode}</Tag>}
              {a.busy && <Tag tone="warn">{BUSY_TEXT[a.busy]}</Tag>}
            </span>
            <span className="line2">
              <span>
                {STATUS_TEXT[a.status]}
              </span>
              <AgentMeta a={a} />
            </span>
          </button>
        ))}
      </Popover>
    </span>
  );
}
