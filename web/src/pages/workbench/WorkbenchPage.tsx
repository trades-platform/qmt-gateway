import { useCallback, useEffect, useState, type ReactNode } from "react";
import { useSearchParams } from "react-router-dom";

import { api, ApiHttpError } from "../../api/client";
import { openSse } from "../../api/sse";
import type { BenchProgress, BenchView } from "../../api/types";
import { L1_DEFAULT_SECTOR, L1_DEFAULT_SYMBOL_COUNT, L1_TARGET } from "../../lib/bench";
import { CleanupButton } from "../../shell/CleanupButton";
import { useShell } from "../../shell/context";
import { Segmented } from "../../ui/Segmented";
import { toast } from "../../ui/Toast";
import { BenchErrors } from "./bench/BenchErrors";
import { BenchForm, TARGET_DEFS, type BenchFormState } from "./bench/BenchForm";
import { HbCompare } from "./bench/HbCompare";
import { HistChart } from "./bench/HistChart";
import { L1Metrics } from "./bench/L1Metrics";
import { SeqChart } from "./bench/SeqChart";
import { StatsGrid } from "./bench/StatsGrid";
import { CreditDebtsSection } from "./credit/CreditDebtsSection";
import { OrderLoopCard } from "./inspector/OrderLoopCard";
import { ProbeList, type ProbeSelection } from "./inspector/ProbeList";
import { ResultPane, type RightLayout } from "./inspector/ResultPane";
import { TickflowSection } from "./tickflow/TickflowSection";

const BENCH_TERMINAL = new Set(["DONE", "FAILED", "ABORTED"]);

/** 模式 1：只读点测 + 受控挂撤单闭环。常驻挂载，切模式不丢结果。 */
function InspectorSection({ visible }: { visible: boolean }): ReactNode {
  const [selection, setSelection] = useState<ProbeSelection | null>(null);
  const [sessionTag, setSessionTag] = useState<string | null>(null);

  // 右栏三态：两面板常驻挂载，仅 CSS 折叠 .panel-body，SSE 流与表单状态不重置
  const [rightLayout, setRightLayout] = useState<RightLayout>("split");

  const handleSelect = useCallback((sel: ProbeSelection | null) => setSelection(sel), []);
  const handleRun = useCallback((tag: string | null) => setSessionTag(tag), []);

  return (
    <div className="wb-inspector" style={{ display: visible ? "grid" : "none" }}>
      <ProbeList onSelect={handleSelect} />
      <div className="wb-inspector-right" data-layout={rightLayout}>
        <ResultPane selection={selection} sessionTag={sessionTag} layout={rightLayout} onLayout={setRightLayout} />
        <OrderLoopCard onRun={handleRun} layout={rightLayout} onLayout={setRightLayout} />
      </div>
    </div>
  );
}

/** 模式 2：延时基准压测。常驻挂载。 */
function BenchSection({ visible }: { visible: boolean }): ReactNode {
  const { agent, account } = useShell();
  const [form, setForm] = useState<BenchFormState>({
    target: "sys.ping",
    symbol: "510300.SH",
    warmup: 5,
    rounds: 100,
    intervalMs: 0,
    sector: L1_DEFAULT_SECTOR,
    symbolCount: L1_DEFAULT_SYMBOL_COUNT,
  });
  const [bench, setBench] = useState<BenchView | null>(null);
  const [samples, setSamples] = useState<number[]>([]);
  const [progress, setProgress] = useState<BenchProgress | null>(null);

  const running = bench?.state === "RUNNING";

  // SSE 跟进；BenchProgress.reset=true → 整体替换缓冲；断流降级 500ms 轮询（§7.3）
  useEffect(() => {
    if (!bench || bench.state !== "RUNNING") return;
    const benchId = bench.bench_id;
    let cancelled = false;
    const ac = new AbortController();

    const poll = async (): Promise<void> => {
      while (!cancelled) {
        await new Promise((r) => window.setTimeout(r, 500));
        if (cancelled) return;
        try {
          const v = await api.getBench(benchId);
          if (cancelled) return;
          setBench(v);
          setSamples(v.samples_us);
          if (BENCH_TERMINAL.has(v.state)) return;
        } catch {
          /* 继续轮询 */
        }
      }
    };

    void (async () => {
      try {
        const { ended } = await openSse(`/api/v1/workbench/bench/${encodeURIComponent(benchId)}/stream`, {
          signal: ac.signal,
          onEvent: (name, data) => {
            if (cancelled) return;
            if (name === "progress") {
              const p = data as BenchProgress;
              setProgress(p);
              setSamples((prev) => (p.reset ? [...p.new_samples_us] : [...prev, ...p.new_samples_us]));
            } else if (name === "end") {
              const v = data as BenchView;
              setBench(v);
              setSamples(v.samples_us);
            }
          },
        });
        if (!ended) void poll();
      } catch {
        if (!cancelled) void poll();
      }
    })();

    return () => {
      cancelled = true;
      ac.abort();
    };
    // bench 对象随 SSE 更新；只在标识或 RUNNING 状态变化时重连
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [bench?.bench_id, bench?.state]);

  const patchForm = useCallback((p: Partial<BenchFormState>) => setForm((prev) => ({ ...prev, ...p })), []);

  const start = useCallback((): void => {
    if (!agent) return;
    const def = TARGET_DEFS.find((t) => t.value === form.target)!;
    setSamples([]);
    setProgress(null);
    setBench(null);
    void api
      .startBench({
        target: form.target,
        agent_id: agent.agent_id,
        account_id: def.needsAccount ? (account?.account_id ?? null) : null,
        symbol: def.needsSymbol ? form.symbol.trim() : null,
        warmup: form.warmup,
        rounds: form.rounds,
        interval_ms: form.intervalMs,
        ...(def.needsSector ? { sector: form.sector.trim(), symbol_count: form.symbolCount } : {}),
      })
      .then(({ data }) => setBench(data))
      .catch((e) => {
        toast(`启动压测失败：${e instanceof ApiHttpError ? `${e.code}: ${e.message}` : String(e)}`, "danger");
      });
  }, [agent, account, form]);

  const abort = useCallback((): void => {
    if (!bench) return;
    void api
      .abortBench(bench.bench_id)
      .then(({ data }) => {
        setBench(data);
        setSamples(data.samples_us);
      })
      .catch((e) => {
        toast(`中止失败：${e instanceof ApiHttpError ? e.message : String(e)}`, "danger");
      });
  }, [bench]);

  const stats = bench?.stats ?? null;
  // 有结果时按结果目标展示 L1 面板；尚无结果时跟随表单选择
  const showL1 = (bench?.target ?? form.target) === L1_TARGET;
  const showErrors = (bench?.errors.length ?? 0) > 0;

  return (
    <div className="wb-bench" style={{ display: visible ? "grid" : "none" }}>
      <BenchForm form={form} onChange={patchForm} onStart={start} onAbort={abort} running={running} progress={progress} />
      <div className={showL1 || showErrors ? "wb-bench-right has-extra" : "wb-bench-right"}>
        <StatsGrid stats={stats} />
        {(showL1 || showErrors) && (
          <div className="wb-bench-extra">
            {showL1 && <L1Metrics bench={bench} sector={form.sector} />}
            <BenchErrors bench={bench} />
          </div>
        )}
        <div className="wb-charts">
          <div className="panel">
            <div className="panel-head">
              <span className="title">逐笔延时</span>
              <span className="muted">
                {bench ? `${bench.target} · n=${samples.length} · 错误 ${bench.error_count}` : ""}
              </span>
            </div>
            <div className="panel-body flush">
              <SeqChart samplesUs={samples} p50Us={stats?.p50_us ?? null} p99Us={stats?.p99_us ?? null} />
            </div>
          </div>
          <div className="panel">
            <div className="panel-head">
              <span className="title">分位数直方图</span>
            </div>
            <div className="panel-body flush">
              <HistChart
                samplesUs={samples}
                p50Us={stats?.p50_us ?? null}
                p90Us={stats?.p90_us ?? null}
                p99Us={stats?.p99_us ?? null}
              />
            </div>
          </div>
        </div>
        <HbCompare bench={bench} />
      </div>
    </div>
  );
}

type Mode = "inspector" | "bench" | "credit" | "tickflow";

function parseMode(raw: string | null): Mode {
  if (raw === "bench") return "bench";
  if (raw === "credit") return "credit";
  if (raw === "tickflow") return "tickflow";
  return "inspector";
}

/** §7.1：?mode=inspector|bench|credit|tickflow（默认 inspector）；各模式同时挂载、CSS 隐藏，切换不丢结果。 */
export function WorkbenchPage(): ReactNode {
  const [searchParams, setSearchParams] = useSearchParams();
  const mode: Mode = parseMode(searchParams.get("mode"));

  return (
    <div className="wb">
      <div className="wb-mode-bar">
        <Segmented<Mode>
          options={[
            { value: "inspector", label: "模式 1 · 点测与闭环" },
            { value: "bench", label: "模式 2 · 延时基准" },
            { value: "credit", label: "模式 3 · 信用负债" },
            { value: "tickflow", label: "模式 4 · TickFlow 行情" },
          ]}
          value={mode}
          onChange={(m) => setSearchParams({ mode: m }, { replace: true })}
        />
        <span className="hint">切换模式不会丢失当前结果</span>
        <span className="spacer" />
        <CleanupButton />
      </div>
      <InspectorSection visible={mode === "inspector"} />
      <BenchSection visible={mode === "bench"} />
      <CreditDebtsSection visible={mode === "credit"} />
      <TickflowSection visible={mode === "tickflow"} />
    </div>
  );
}
