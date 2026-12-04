import type { ReactNode } from "react";

import type { BenchProgress, BenchTarget } from "../../../api/types";
import { useShell } from "../../../shell/context";
import { Button } from "../../../ui/Button";
import { Segmented } from "../../../ui/Segmented";
import { toast } from "../../../ui/Toast";

export interface BenchFormState {
  target: BenchTarget;
  symbol: string;
  warmup: number;
  rounds: 20 | 50 | 100 | 200 | 500;
  intervalMs: number;
}

export const TARGET_DEFS: { value: BenchTarget; label: string; needsSymbol: boolean; needsAccount: boolean }[] = [
  { value: "sys.ping", label: "链路心跳 sys.ping", needsSymbol: false, needsAccount: false },
  { value: "query_account", label: "资金查询", needsSymbol: false, needsAccount: true },
  { value: "query_positions", label: "持仓查询", needsSymbol: false, needsAccount: true },
  { value: "query_orders", label: "委托查询", needsSymbol: false, needsAccount: true },
  { value: "query_trades", label: "成交查询", needsSymbol: false, needsAccount: true },
  { value: "get_instrument_detail", label: "合约详情", needsSymbol: true, needsAccount: false },
  { value: "get_market_data", label: "K 线读取（1d × 120）", needsSymbol: true, needsAccount: false },
  { value: "lvc_snapshot", label: "L1 快照读取", needsSymbol: true, needsAccount: false },
];

const ROUNDS: readonly (20 | 50 | 100 | 200 | 500)[] = [20, 50, 100, 200, 500];

/** 模式 2 左栏：压测参数表单 + 开始/中止 + 进度条。 */
export function BenchForm({
  form,
  onChange,
  onStart,
  onAbort,
  running,
  progress,
}: {
  form: BenchFormState;
  onChange: (patch: Partial<BenchFormState>) => void;
  onStart: () => void;
  onAbort: () => void;
  running: boolean;
  progress: BenchProgress | null;
}): ReactNode {
  const { agent, account } = useShell();
  const def = TARGET_DEFS.find((t) => t.value === form.target)!;
  const busyLoop = agent?.busy === "ORDER_LOOP";

  const validate = (): string | null => {
    if (!agent) return "请先选择 Agent";
    if (def.needsAccount && !account) return "该目标需要选择账户";
    if (def.needsSymbol && form.symbol.trim() === "") return "该目标需要 symbol";
    if (!Number.isInteger(form.warmup) || form.warmup < 0 || form.warmup > 50) return "预热须为 0..50 整数";
    if (!Number.isInteger(form.intervalMs) || form.intervalMs < 0 || form.intervalMs > 1000)
      return "间隔须为 0..1000 ms 整数";
    return null;
  };

  const pct = progress && progress.total > 0 ? Math.min(100, Math.round((progress.done / progress.total) * 100)) : 0;

  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">延时基准压测</span>
        <span className="spacer" />
        {busyLoop && <span className="muted">闭环中</span>}
      </div>
      <div className="panel-body">
        <div className="bench-form">
          <div className="row" style={{ alignItems: "flex-start" }}>
            <label>目标</label>
            <div style={{ display: "flex", flexDirection: "column", gap: 4 }}>
              {TARGET_DEFS.map((t) => (
                <label key={t.value} style={{ display: "flex", alignItems: "center", gap: 6, fontSize: 12 }}>
                  <input
                    type="radio"
                    name="bench-target"
                    checked={form.target === t.value}
                    disabled={running}
                    onChange={() => onChange({ target: t.value })}
                  />
                  {t.label}
                </label>
              ))}
            </div>
          </div>
          {def.needsSymbol && (
            <div className="row">
              <label>symbol</label>
              <input
                type="text"
                value={form.symbol}
                onChange={(e) => onChange({ symbol: e.target.value })}
                style={{ width: 130, fontFamily: "var(--mono)" }}
                disabled={running}
              />
            </div>
          )}
          <div className="row">
            <label>预热</label>
            <input
              type="number"
              min={0}
              max={50}
              value={form.warmup}
              onChange={(e) => onChange({ warmup: Number(e.target.value) })}
              disabled={running}
            />
          </div>
          <div className="row">
            <label>轮数</label>
            <Segmented
              options={ROUNDS.map((r) => ({ value: r, label: r }))}
              value={form.rounds}
              onChange={(v) => onChange({ rounds: v })}
              disabled={running}
            />
          </div>
          <div className="row">
            <label>间隔 ms</label>
            <input
              type="number"
              min={0}
              max={1000}
              value={form.intervalMs}
              onChange={(e) => onChange({ intervalMs: Number(e.target.value) })}
              disabled={running}
            />
          </div>
          <div className="row">
            <Button
              variant="primary"
              disabled={running || busyLoop}
              title={busyLoop ? "闭环中" : undefined}
              onClick={() => {
                const err = validate();
                if (err) {
                  toast(err, "warn");
                  return;
                }
                onStart();
              }}
            >
              开始
            </Button>
            <Button variant="danger" disabled={!running} onClick={onAbort}>
              中止
            </Button>
          </div>
          {(running || progress) && (
            <>
              <div className="progress-track" role="progressbar" aria-valuenow={pct} aria-valuemin={0} aria-valuemax={100}>
                <div className="progress-fill" style={{ width: `${pct}%` }} />
              </div>
              <div className="muted num" style={{ fontSize: 12, textAlign: "right" }}>
                {progress
                  ? `${progress.phase === "WARMUP" ? "预热" : "正式"} ${progress.done}/${progress.total} · 错误 ${progress.error_count}`
                  : "等待进度帧…"}
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
