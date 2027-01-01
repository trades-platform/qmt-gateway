/* 停机状态：工具栏胶囊 + 停机清单浮层，以及仅在有异常或未收尾事项时出现的横幅。 */

import { useState, type ReactNode } from "react";

import { Button } from "../../ui/Button";
import { Dot, type DotTone } from "../../ui/Dot";
import { Popover } from "../../ui/Popover";
import { SymbolText } from "../../ui/SymbolLabel";

import type { ShutdownItem, ShutdownStatus } from "./shutdown";

const TONE: Readonly<Record<ShutdownStatus["state"], DotTone & ("muted" | "ok" | "accent" | "warn")>> = {
  unknown: "muted",
  safe: "ok",
  running: "accent",
  blocked: "warn",
};

const SUMMARY: Readonly<Record<ShutdownStatus["state"], string>> = {
  unknown: "尚未取得最新的停机状态，请勿据此关闭网关。",
  safe: "停机条件已全部满足，可以安全关闭网关。",
  running: "策略正在正常运行。如需关闭网关，请先全部停止，等这里显示「可安全停机」后再关闭。",
  blocked: "以下事项完成前，请不要关闭网关。",
};

function label(status: ShutdownStatus): string {
  switch (status.state) {
    case "unknown":
      return "停机状态未知";
    case "safe":
      return "可安全停机";
    case "running":
      return "运行中";
    case "blocked":
      return `停机受阻(${status.attention.length})`;
  }
}

function ItemList({ items }: { items: ShutdownItem[] }): ReactNode {
  return (
    <ul className="b10-list">
      {items.map((it, i) => (
        <li key={i} title={it.codes.join(", ") || undefined}>
          {it.who && (
            <strong>
              <SymbolText>{it.who}</SymbolText>：
            </strong>
          )}
          {it.text}
        </li>
      ))}
    </ul>
  );
}

export function ShutdownBadge({
  status,
  stopAllDisabled,
  onStopAll,
}: {
  status: ShutdownStatus;
  stopAllDisabled: boolean;
  onStopAll: () => void;
}): ReactNode {
  const [open, setOpen] = useState(false);
  const tone = TONE[status.state];
  return (
    <span className="popover-wrap">
      <button
        type="button"
        className={`alert-trigger alert-trigger-${tone}`}
        onClick={() => setOpen((v) => !v)}
        aria-haspopup="dialog"
        aria-expanded={open}
        title="点击查看停机检查清单"
      >
        <Dot tone={tone} />
        <span>{label(status)}</span>
      </button>
      <Popover open={open} onClose={() => setOpen(false)} ariaLabel="停机清单">
        <div className="shutdown-pop">
          <div>{SUMMARY[status.state]}</div>
          {status.attention.length > 0 && (
            <div>
              <div className="warn-text">需要处理或等待 ({status.attention.length})</div>
              <ItemList items={status.attention} />
            </div>
          )}
          {status.normal.length > 0 && (
            <div>
              <div className="muted">正常运行 ({status.normal.length})</div>
              <ItemList items={status.normal} />
            </div>
          )}
          {status.blockers.length > 0 && (
            <details className="muted">
              <summary>技术详情</summary>
              {status.blockers.map((b, i) => (
                <div key={i} className="mono">
                  [{b.code}] {b.detail}
                </div>
              ))}
            </details>
          )}
          <div className="shutdown-pop-foot">
            <Button
              size="sm"
              variant="danger"
              disabled={stopAllDisabled}
              onClick={() => {
                setOpen(false);
                onStopAll();
              }}
            >
              全部停止
            </Button>
          </div>
        </div>
      </Popover>
    </span>
  );
}

export function ShutdownBanner({ status }: { status: ShutdownStatus }): ReactNode {
  if (status.state !== "blocked") return null;
  return (
    <div className="banner banner-warn">
      <strong>暂时不能安全停机：</strong>
      <ItemList items={status.attention} />
    </div>
  );
}
