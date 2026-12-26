import { useId, useState, type ReactNode } from "react";

import { api, ApiHttpError } from "../api/client";
import { Button } from "../ui/Button";
import { Popover } from "../ui/Popover";
import { toast } from "../ui/Toast";
import { useShell } from "./context";

/**
 * 一键撤掉测试挂单（仅 strategy=wb_probe）。
 * Popover 二选一「当前账户 / 全部账户」→ 确认 → Toast「已撤 N / 跳过 M」。
 * 计数仅作提示：轮询有滞后，撤单入口不因计数为 0 而禁用。
 */
export function CleanupButton(): ReactNode {
  const { accountId, health, refresh } = useShell();
  const count = health?.open_wb_probe_orders ?? 0;
  const groupName = useId(); // 顶栏与工作台可能同时存在，单选组不能同名
  const [open, setOpen] = useState(false);
  const [scope, setScope] = useState<"current" | "all">("current");
  const [running, setRunning] = useState(false);

  const canCurrent = accountId !== null;
  const effectiveScope = scope === "current" && !canCurrent ? "all" : scope;

  const run = async (): Promise<void> => {
    setRunning(true);
    try {
      const resp = await api.cleanup(effectiveScope === "current" ? accountId : null);
      toast(`已撤 ${resp.cancelled.length} / 跳过 ${resp.skipped}`, "ok");
      setOpen(false);
      refresh();
    } catch (e) {
      const msg = e instanceof ApiHttpError ? `${e.code}: ${e.message}` : String(e);
      toast(`撤单失败：${msg}`, "danger");
    } finally {
      setRunning(false);
    }
  };

  return (
    <span className="popover-wrap">
      <Button variant="danger" onClick={() => setOpen((v) => !v)} aria-haspopup="dialog" aria-expanded={open}>
        撤掉测试挂单{count > 0 ? `（${count}）` : ""}
      </Button>
      <Popover open={open} onClose={() => setOpen(false)} align="right">
        <div style={{ display: "flex", flexDirection: "column", gap: 8, minWidth: 260 }}>
          <div className="muted" style={{ fontSize: 12 }}>
            将撤销 strategy=wb_probe 的全部在途单
          </div>
          <label style={{ display: "flex", alignItems: "center", gap: 6, fontSize: 12 }}>
            <input
              type="radio"
              name={groupName}
              checked={effectiveScope === "current"}
              disabled={!canCurrent}
              onChange={() => setScope("current")}
            />
            当前账户{accountId ? `（${accountId}）` : ""}
          </label>
          <label style={{ display: "flex", alignItems: "center", gap: 6, fontSize: 12 }}>
            <input
              type="radio"
              name={groupName}
              checked={effectiveScope === "all"}
              onChange={() => setScope("all")}
            />
            全部账户
          </label>
          <div style={{ display: "flex", justifyContent: "flex-end", gap: 8 }}>
            <Button variant="ghost" size="sm" onClick={() => setOpen(false)}>
              取消
            </Button>
            <Button variant="danger" size="sm" disabled={running} onClick={() => void run()}>
              {running ? "撤单中…" : "确认撤单"}
            </Button>
          </div>
        </div>
      </Popover>
    </span>
  );
}
