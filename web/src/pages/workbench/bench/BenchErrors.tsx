import type { ReactNode } from "react";

import type { BenchView } from "../../../api/types";

const STATE_LABEL: Record<BenchView["state"], string> = {
  RUNNING: "进行中",
  DONE: "已完成",
  FAILED: "失败",
  ABORTED: "已中止",
};

/** 模式 2 压测错误条：逐条展示 #轮次 错误码 消息（含建链失败、源切换、RPC 失败）；无错误时不渲染。 */
export function BenchErrors({ bench }: { bench: BenchView | null }): ReactNode {
  if (!bench || bench.errors.length === 0) return null;
  const truncated = bench.error_count > bench.errors.length;
  return (
    <div className="panel bench-errors" role="alert">
      <div className="panel-head">
        <span className="title err-text">压测错误</span>
        <span className="muted">
          {STATE_LABEL[bench.state]} · 共 {bench.error_count} 条{truncated ? `（仅保留前 ${bench.errors.length} 条）` : ""}
        </span>
      </div>
      <ul className="bench-err-list">
        {bench.errors.map((e, idx) => (
          <li key={`${idx}-${e.i}-${e.code}`}>
            <span className="muted num">#{e.i}</span>
            <code className="err-text">{e.code}</code>
            <span className="msg">{e.msg}</span>
          </li>
        ))}
      </ul>
    </div>
  );
}
