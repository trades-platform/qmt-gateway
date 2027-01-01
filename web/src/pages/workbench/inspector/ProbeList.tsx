import { Fragment, useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";

import { api, ApiHttpError } from "../../../api/client";
import type { ProbeDef, ProbeResp } from "../../../api/types";
import { fmtUs } from "../../../lib/format";
import { hintText, parseProbeParams, selftestDefs } from "../../../lib/probes";
import { useShell } from "../../../shell/context";
import { Button } from "../../../ui/Button";
import { Dot, type DotTone } from "../../../ui/Dot";
import { Spinner } from "../../../ui/Spinner";
import { SymbolEcho } from "../../../ui/SymbolLabel";
import { toast } from "../../../ui/Toast";

export interface ProbeRun {
  phase: "running" | "done" | "http_error";
  resp?: ProbeResp;
  raw?: string;
  error?: string;
}

export interface ProbeSelection {
  resp: ProbeResp | null;
  raw: string;
}

/** 模式 1 左栏：23 项点测（17 项只读自检）+ 一键自检。 */
export function ProbeList({ onSelect }: { onSelect: (sel: ProbeSelection | null) => void }): ReactNode {
  const { agent, account, hasToken } = useShell();
  const [defs, setDefs] = useState<ProbeDef[] | null>(null);
  const [symbol, setSymbol] = useState("510300.SH");
  const [runs, setRuns] = useState<Partial<Record<string, ProbeRun>>>({});
  const [paramsText, setParamsText] = useState<Partial<Record<string, string>>>({});
  const [selected, setSelected] = useState<string | null>(null);
  const selectedRef = useRef<string | null>(null);
  selectedRef.current = selected;
  const [selfTesting, setSelfTesting] = useState(false);
  const selfTestAbort = useRef(false);

  // 仅在持有令牌后拉取目录；TokenGate 登录完成（hasToken → true）自动补拉
  useEffect(() => {
    if (!hasToken || defs !== null) return;
    let dead = false;
    api
      .probes()
      .then((r) => {
        if (!dead) setDefs(r.probes);
      })
      .catch((e) => {
        if (!dead) toast(`加载点测目录失败：${e instanceof ApiHttpError ? e.message : String(e)}`, "danger");
      });
    return () => {
      dead = true;
    };
  }, [hasToken, defs]);

  // 切换 Agent/账户后结果失效，并中断进行中的一键自检
  useEffect(() => {
    selfTestAbort.current = true;
    setRuns({});
    setParamsText({});
    setSelected(null);
    onSelect(null);
    // 仅在 Agent/账户切换时重置；onSelect 由父级 useCallback 稳定化
  }, [agent?.agent_id, account?.account_id, onSelect]);

  // 卸载时中断在途自检
  useEffect(
    () => () => {
      selfTestAbort.current = true;
    },
    [],
  );

  const busyBench = agent?.busy === "BENCH";

  const runOne = useCallback(
    async (def: ProbeDef, mode: "manual" | "selftest"): Promise<void> => {
      if (!agent) return;
      let params: Record<string, unknown> | null = null;
      if (mode === "manual") {
        const pp = parseProbeParams(def, paramsText[def.id]);
        if (!pp.ok) {
          toast(pp.error, "danger");
          setRuns((prev) => ({ ...prev, [def.id]: { phase: "http_error", error: pp.error } }));
          if (selectedRef.current === def.id) onSelect(null);
          return;
        }
        params = pp.params;
      }
      const sym = def.needs_symbol ? symbol.trim() || null : null;
      setRuns((prev) => ({ ...prev, [def.id]: { phase: "running" } }));
      try {
        const { data, raw } = await api.probe({
          probe: def.id,
          agent_id: agent.agent_id,
          account_id: def.scope === "account" ? (account?.account_id ?? null) : null,
          symbol: sym,
          params,
        });
        setRuns((prev) => ({ ...prev, [def.id]: { phase: "done", resp: data, raw } }));
        if (selectedRef.current === def.id) onSelect({ resp: data, raw });
      } catch (e) {
        const msg = e instanceof ApiHttpError ? `${e.code}: ${e.message}` : String(e);
        toast(msg, "danger");
        setRuns((prev) => ({ ...prev, [def.id]: { phase: "http_error", error: msg } }));
        if (selectedRef.current === def.id) onSelect(null);
      }
    },
    [agent, account, symbol, paramsText, onSelect],
  );

  const selfTest = useCallback(async (): Promise<void> => {
    if (!defs || selfTesting) return;
    setSelfTesting(true);
    selfTestAbort.current = false;
    try {
      for (const def of selftestDefs(defs)) {
        if (selfTestAbort.current) break;
        await runOne(def, "selftest"); // 串行；失败不中断
      }
    } finally {
      setSelfTesting(false);
    }
  }, [defs, selfTesting, runOne]);

  const totals = useMemo(() => {
    let ok = 0;
    let fail = 0;
    let skip = 0;
    let sum = 0;
    for (const r of Object.values(runs)) {
      if (r?.phase === "done" && r.resp) {
        sum += r.resp.latency_us;
        if (r.resp.status === "OK") ok += 1;
        else if (r.resp.status === "FAIL") fail += 1;
        else skip += 1;
      } else if (r?.phase === "http_error") {
        fail += 1;
      }
    }
    return { ok, fail, skip, sum };
  }, [runs]);

  const statusOf = (id: string): { kind: "dot"; tone: DotTone } | { kind: "spinner" } | { kind: "skip" } => {
    const r = runs[id];
    if (!r) return { kind: "dot", tone: "idle" };
    if (r.phase === "running") return { kind: "spinner" };
    if (r.phase === "http_error") return { kind: "dot", tone: "danger" };
    if (r.resp?.status === "OK") return { kind: "dot", tone: "ok" };
    if (r.resp?.status === "FAIL") return { kind: "dot", tone: "danger" };
    return { kind: "skip" };
  };

  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">只读点测</span>
        <span className="spacer" />
        {busyBench && <span className="muted">压测中</span>}
      </div>
      <div className="probe-toolbar">
        <input
          type="text"
          value={symbol}
          onChange={(e) => setSymbol(e.target.value)}
          placeholder="symbol，如 510300.SH"
          aria-label="点测 symbol"
        />
        <SymbolEcho value={symbol} />
        <Button
          variant="primary"
          disabled={!defs || !agent || selfTesting || busyBench}
          title={busyBench ? "压测中" : `串行执行 ${selftestDefs(defs ?? []).length} 项只读自检，失败不中断`}
          onClick={() => void selfTest()}
        >
          {selfTesting ? "自检中…" : "▶ 一键只读自检"}
        </Button>
      </div>
      <div className="probe-list">
        {(defs ?? []).map((def) => {
          const st = statusOf(def.id);
          const run = runs[def.id];
          const lat = run?.phase === "done" && run.resp ? `${fmtUs(run.resp.latency_us)} ms` : "";
          const rowDisabled = !agent || (def.scope === "account" && !account) || busyBench;
          return (
            <Fragment key={def.id}>
              <div
                className={`probe-row${selected === def.id ? " selected" : ""}`}
                title={run?.error ?? def.id}
                onClick={() => {
                  setSelected(def.id);
                  const r = runs[def.id];
                  onSelect(r?.phase === "done" && r.resp && r.raw !== undefined ? { resp: r.resp, raw: r.raw } : null);
                }}
              >
                {st.kind === "spinner" ? <Spinner /> : st.kind === "skip" ? <Dot tone="skip" /> : <Dot tone={st.tone} />}
                <span className="label" title={def.id}>
                  {def.label}
                  {def.credit_only ? <span className="muted">（两融）</span> : null}
                  {!def.selftest ? <span className="muted">（手动）</span> : null}
                </span>
                <span className="lat">{lat}</span>
                <Button
                  size="sm"
                  variant="ghost"
                  disabled={rowDisabled || run?.phase === "running"}
                  title={`运行 ${def.id}`}
                  onClick={(e) => {
                    e.stopPropagation();
                    void runOne(def, "manual");
                  }}
                >
                  ▷
                </Button>
              </div>
              {selected === def.id && def.params_hint ? (
                <textarea
                  className="probe-params"
                  rows={Math.min(7, Math.max(3, (paramsText[def.id] ?? hintText(def)).split("\n").length))}
                  spellCheck={false}
                  aria-label={`${def.id} params`}
                  title={
                    def.id === "get_market_data"
                      ? "start_time/end_time: '' | YYYYMMDD | YYYYMMDDHHMMSS；设区间后将 count 改为 -1 或 null 取区间内全部 K 线（否则仅取最近 count 根）"
                      : undefined
                  }
                  value={paramsText[def.id] ?? hintText(def)}
                  onChange={(e) => setParamsText((p) => ({ ...p, [def.id]: e.target.value }))}
                  onClick={(e) => e.stopPropagation()}
                />
              ) : null}
            </Fragment>
          );
        })}
        {defs === null && <div className="table-empty">加载目录中…</div>}
      </div>
      <div className="probe-foot">
        OK {totals.ok} · FAIL {totals.fail} · SKIP {totals.skip} · Σ {fmtUs(totals.sum)} ms
      </div>
    </div>
  );
}
