import { useState, type ReactNode } from "react";

import type { AccountView, Readiness } from "../api/types";
import { Dot, type DotTone } from "../ui/Dot";
import { Popover } from "../ui/Popover";
import { Tag } from "../ui/Tag";

const READY_TONE: Record<Readiness, DotTone> = {
  READY: "ok",
  RECONCILING: "accent",
  DEGRADED: "warn",
  OFFLINE: "muted",
};
const READY_TEXT: Record<Readiness, string> = {
  READY: "就绪",
  RECONCILING: "对账中",
  DEGRADED: "降级",
  OFFLINE: "离线",
};

/** Account 选择器：只列所选 Agent 的账户。 */
export function AccountPicker({
  accounts,
  value,
  onChange,
}: {
  accounts: AccountView[];
  value: string | null;
  onChange: (id: string) => void;
}): ReactNode {
  const [open, setOpen] = useState(false);
  const current = accounts.find((a) => a.account_id === value) ?? null;

  return (
    <span className="popover-wrap">
      <button
        type="button"
        className="btn picker-btn"
        onClick={() => setOpen((v) => !v)}
        aria-haspopup="dialog"
        aria-expanded={open}
        disabled={accounts.length === 0}
      >
        <span className="picker-btn-face">
          {current ? (
            <>
              <Dot tone={READY_TONE[current.readiness]} />
              <span className="id">{current.account_id}</span>
              <Tag tone={current.account_type === "CREDIT" ? "accent" : "default"}>{current.account_type}</Tag>
            </>
          ) : (
            <span className="muted">选择账户</span>
          )}
        </span>
        <span className="muted">▾</span>
      </button>
      <Popover open={open} onClose={() => setOpen(false)}>
        {accounts.map((a) => (
          <button
            key={a.account_id}
            type="button"
            className={`picker-row${a.account_id === value ? " selected" : ""}`}
            onClick={() => {
              onChange(a.account_id);
              setOpen(false);
            }}
          >
            <span className="line1">
              <Dot tone={READY_TONE[a.readiness]} />
              <span className="id">{a.account_id}</span>
              <Tag tone={a.account_type === "CREDIT" ? "accent" : "default"}>{a.account_type}</Tag>
            </span>
            <span className="line2">
              <span>{READY_TEXT[a.readiness]}</span>
              <span>{a.broker_account_mask}</span>
            </span>
          </button>
        ))}
      </Popover>
    </span>
  );
}
