import type { ReactNode } from "react";

import type { FallbackStatus } from "../../api/systemSettings";
import { fmtEpochUs } from "../../lib/format";
import { describeStatus, sourceErrorText, switchReasonText } from "../../lib/quoteFallback";
import { Dot } from "../../ui/Dot";

function sourceHealth(s: FallbackStatus): string {
  if (s.source_health === "unknown") return "尚未使用";
  if (s.source_health === "ok") return `正常 · 最近更新 ${fmtEpochUs(s.last_ok_us, "time")}`;
  return `异常：${sourceErrorText(s.last_error)}`;
}

/** 备用行情实时状态：当前行情源、切换原因与 TickFlow 自身健康。 */
export function TickflowStatusCard({ status, failed }: { status: FallbackStatus | null; failed: boolean }): ReactNode {
  if (status === null) {
    return <div className="settings-status muted">{failed ? "状态读取失败，正在重试…" : "正在读取状态…"}</div>;
  }
  const view = describeStatus(status);
  const standby = status.mode === "FALLBACK_TICKFLOW";
  const rows: [string, ReactNode][] = [
    ["当前行情源", standby ? "TickFlow" : status.primary_agent_id === null ? "无" : `QMT ${status.primary_agent_id}`],
  ];
  if (standby) {
    rows.push(
      ["切入时间", `${fmtEpochUs(status.since_us, "datetime")}（${switchReasonText(status.reason)}）`],
      ["覆盖标的", `${status.covered} / ${status.desired}${status.depth_available ? "" : " · 无五档"}`],
    );
  }
  if (status.state !== "OFF") rows.push(["TickFlow 服务", sourceHealth(status)]);
  return (
    <div className="settings-status">
      <div className="settings-status-head">
        <Dot tone={view.tone} />
        <strong>{view.label}</strong>
        <span className="muted">{view.detail}</span>
        {failed && <span className="warn-text">状态可能已过期</span>}
      </div>
      <dl>
        {rows.map(([k, v]) => (
          <div key={k}>
            <dt>{k}</dt>
            <dd>{v}</dd>
          </div>
        ))}
      </dl>
      {status.state !== "OFF" && status.webhook_count === 0 && (
        <p className="warn-text">未配置外部通知，切换消息只会显示在告警中心。</p>
      )}
    </div>
  );
}
