import { useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";

import { api, ApiHttpError } from "../../../api/client";
import { openSse } from "../../../api/sse";
import type { Guard, LoopBiz, LoopView, PrefillResp, StageView } from "../../../api/types";
import { e4ToInput, fmtE4, parseE4Input, priceDp } from "../../../lib/format";
import { guardLabel, loopStateBadge, loopSummary, stageDisplay } from "../../../lib/inspectorSchema";
import { beginSeq, bumpSeq, loopLayoutButtons, type RightLayout } from "../../../lib/inspectorUi";
import { ACCOUNT_TYPE, enumZh, INSTRUMENT_CLASS, LOOP_BIZ_LABEL } from "../../../lib/qmtEnums";
import { useShell } from "../../../shell/context";
import { Button } from "../../../ui/Button";
import { Segmented } from "../../../ui/Segmented";
import { SymbolEcho, SymbolLabel } from "../../../ui/SymbolLabel";
import { Tag, type TagTone } from "../../../ui/Tag";
import { toast } from "../../../ui/Toast";
import { CellView } from "./CellView";
import { TagCheckView } from "./TagCheckView";

const BIZ_LABEL: Record<LoopBiz, string> = LOOP_BIZ_LABEL;

const LOOP_TERMINAL = new Set(["PASSED", "FAILED", "ABORTED"]);

function isRecord(v: unknown): v is Record<string, unknown> {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function guardsFromErrorData(data: unknown): Guard[] | null {
  if (!isRecord(data) || !Array.isArray(data["guards"])) return null;
  const out: Guard[] = [];
  for (const g of data["guards"] as unknown[]) {
    if (isRecord(g) && typeof g["id"] === "string" && typeof g["ok"] === "boolean") {
      out.push({ id: g["id"] as Guard["id"], ok: g["ok"], msg: typeof g["msg"] === "string" ? g["msg"] : "" });
    }
  }
  return out.length > 0 ? out : null;
}

/** 本地按 §6.3.2 重评三条价格相关守卫；其余沿用 Prefill 评估结果。 */
function mergeGuards(prefill: PrefillResp, priceE4: number | null): Guard[] {
  return prefill.guards.map((g) => {
    if (g.id === "G_TICK_ALIGNED") {
      const ok =
        priceE4 !== null &&
        priceE4 > 0 &&
        prefill.tick_e4 !== null &&
        prefill.tick_e4 > 0 &&
        priceE4 % prefill.tick_e4 === 0;
      return { ...g, ok, msg: ok ? "价格已对齐 tick" : "价格未对齐 tick" };
    }
    if (g.id === "G_PRICE_BAND") {
      const ok =
        priceE4 !== null &&
        prefill.down_limit_e4 !== null &&
        prefill.up_limit_e4 !== null &&
        prefill.down_limit_e4 <= priceE4 &&
        priceE4 <= prefill.up_limit_e4;
      return { ...g, ok, msg: ok ? "价格在涨跌停区间内" : "价格超出涨跌停区间" };
    }
    if (g.id === "G_BELOW_BID") {
      const ok = priceE4 !== null && prefill.bid1_e4 !== null && prefill.bid1_e4 > 0 && priceE4 * 100 <= prefill.bid1_e4 * 98;
      return { ...g, ok, msg: ok ? "价格 ≤ 买一 98%" : "价格高于买一 98%（可能触发偏离风控）" };
    }
    return g;
  });
}

function StageNode({ s }: { s: StageView }): ReactNode {
  const d = stageDisplay(s);
  const cls = s.status.toLowerCase();
  return (
    <div className={`step ${cls}`} title={d.title}>
      <span className="s-head">
        <span className={s.implied && s.status === "DONE" ? "implied-check" : ""}>{d.icon}</span>
        <span className="s-label">{d.label}</span>
      </span>
      <span className="s-raw">{d.raw}</span>
      <span className="s-times">
        <span title="t_us（距 t0 累计）">{d.cum}</span>
        <span title="dt_us（距上一 DONE）">{d.step}</span>
      </span>
      {s.detail && <span className="s-detail">{s.detail}</span>}
    </div>
  );
}

function loopTagTone(state: string): TagTone {
  const t = loopStateBadge(state).tone;
  return t === "ok" || t === "accent" || t === "warn" || t === "danger" || t === "unknown" ? t : "default";
}

/** 模式 1 右下：6 阶段受控挂撤单闭环。 */
export function OrderLoopCard({
  onRun,
  layout = "split",
  onLayout,
}: {
  onRun: (brokerTag: string | null) => void;
  layout?: RightLayout;
  onLayout?: (l: RightLayout) => void;
}): ReactNode {
  const { agent, account } = useShell();
  const [symbol, setSymbol] = useState("510300.SH");
  const [prefill, setPrefill] = useState<PrefillResp | null>(null);
  const [prefillErr, setPrefillErr] = useState<string | null>(null);
  const [prefilling, setPrefilling] = useState(false);
  const [priceText, setPriceText] = useState("");
  const [biz, setBiz] = useState<LoopBiz>("BUY");
  const [autoCancel, setAutoCancel] = useState(true);
  const [delayText, setDelayText] = useState("500");
  const [confirm, setConfirm] = useState("");
  const [view, setView] = useState<LoopView | null>(null);
  const [starting, setStarting] = useState(false);
  const [startErr, setStartErr] = useState<{ code: string; msg: string } | null>(null);
  const [guardOverride, setGuardOverride] = useState<Guard[] | null>(null);
  const stepperRef = useRef<HTMLDivElement | null>(null);
  // prefill 请求代数：换账户 / 改标的 / 重新评估时递增，迟到的旧响应与旧报错一律丢弃
  const prefillSeqRef = useRef(0);

  // 换账户：清空确认与上次运行
  useEffect(() => {
    setConfirm("");
    setPrefill(null);
    setPrefillErr(null);
    setView(null);
    setStartErr(null);
    setGuardOverride(null);
  }, [account?.account_id]);

  // 换账户 / 改标的：作废在途 prefill，并释放「评估中…」以便立即对新输入重新评估
  useEffect(() => {
    bumpSeq(prefillSeqRef);
    setPrefilling(false);
  }, [account?.account_id, symbol]);

  const priceE4 = useMemo(() => parseE4Input(priceText), [priceText]);
  const guards = useMemo(
    () => guardOverride ?? (prefill ? mergeGuards(prefill, priceE4) : []),
    [guardOverride, prefill, priceE4],
  );
  const guardsOk = guards.length > 0 && guards.every((g) => g.ok);

  const doPrefill = useCallback(async (): Promise<void> => {
    if (!account) return;
    const isCurrent = beginSeq(prefillSeqRef);
    setPrefilling(true);
    setPrefillErr(null);
    setGuardOverride(null);
    try {
      const p = await api.prefill(account.account_id, symbol.trim());
      if (!isCurrent()) return;
      setPrefill(p);
      setPriceText(e4ToInput(p.price_e4));
      setBiz(p.biz);
    } catch (e) {
      if (!isCurrent()) return;
      setPrefillErr(e instanceof ApiHttpError ? `${e.code}: ${e.message}` : String(e));
    } finally {
      if (isCurrent()) setPrefilling(false);
    }
  }, [account, symbol]);

  // SSE 跟进运行中的闭环；断流降级 500ms 轮询（§7.3）
  useEffect(() => {
    if (!view || view.state !== "RUNNING") return;
    const runId = view.run_id;
    let cancelled = false;
    const ac = new AbortController();

    const apply = (v: LoopView): void => {
      if (cancelled) return;
      setView(v);
    };
    const poll = async (): Promise<void> => {
      while (!cancelled) {
        await new Promise((r) => window.setTimeout(r, 500));
        if (cancelled) return;
        try {
          const v = await api.getLoop(runId);
          apply(v);
          if (LOOP_TERMINAL.has(v.state)) return;
        } catch {
          /* 网络抖动继续轮询 */
        }
      }
    };

    void (async () => {
      try {
        const { ended } = await openSse(`/api/v1/workbench/order-loop/${encodeURIComponent(runId)}/stream`, {
          signal: ac.signal,
          onEvent: (name, data) => {
            if (name === "loop" || name === "end") apply(data as LoopView);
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
    // view 对象随 SSE 更新；只在 run 标识或 RUNNING 状态变化时重连
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [view?.run_id, view?.state]);

  // 步进器出现时滚动到可视区域（无需手动内滚即可直视 6 阶段推进）
  useEffect(() => {
    if (view) stepperRef.current?.scrollIntoView({ block: "nearest" });
  }, [view?.run_id, view?.state, view?.stages]); // eslint-disable-line react-hooks/exhaustive-deps

  const busyLoop = agent?.busy === "ORDER_LOOP";
  const busyBench = agent?.busy === "BENCH";
  const agentBusy = agent !== null && agent.busy !== null;
  const running = view?.state === "RUNNING";
  const acceptedDone = view?.stages.some((s) => s.stage === "ACCEPTED" && s.status === "DONE") ?? false;
  const riskBand =
    startErr?.code === "E_RISK_PRICE_BAND" || view?.error?.code === "E_RISK_PRICE_BAND";

  const canSend =
    prefill !== null &&
    account !== null &&
    prefill.account_id === account.account_id &&
    prefill.symbol === symbol.trim() &&
    priceE4 !== null &&
    guardsOk &&
    confirm === account.account_id &&
    !starting &&
    !running &&
    !agentBusy;

  const send = async (): Promise<void> => {
    if (!account || !prefill || priceE4 === null) return;
    const delay = Number(delayText);
    if (!Number.isInteger(delay) || delay < 0 || delay > 10000) {
      toast("撤单延迟须为 0..10000 ms 整数", "warn");
      return;
    }
    setStarting(true);
    setStartErr(null);
    try {
      const { data } = await api.startLoop({
        account_id: account.account_id,
        symbol: prefill.symbol,
        biz,
        qty: prefill.lot_qty,
        price_e4: priceE4,
        auto_cancel: autoCancel,
        cancel_delay_ms: delay,
        confirm,
      });
      setView(data);
      // A synchronous gateway risk reject (PERSISTED failed) never reached the broker: keep the session tag.
      if (data.stages.find((s) => s.stage === "PERSISTED")?.status !== "FAILED") {
        onRun(data.broker_tag);
      }
      if (data.state === "FAILED" && data.error) {
        toast(`闭环失败：${data.error.code}`, "danger");
      }
    } catch (e) {
      if (e instanceof ApiHttpError) {
        setStartErr({ code: e.code, msg: e.message });
        setGuardOverride(guardsFromErrorData(e.data));
      } else {
        setStartErr({ code: "E_INTERNAL", msg: String(e) });
      }
    } finally {
      setStarting(false);
    }
  };

  const cancelNow = async (): Promise<void> => {
    if (!view) return;
    try {
      const { data } = await api.cancelLoop(view.run_id);
      setView(data);
    } catch (e) {
      toast(`撤单失败：${e instanceof ApiHttpError ? e.message : String(e)}`, "danger");
    }
  };

  const dp = priceDp(prefill?.tick_e4 ?? null);
  const collapsed = layout === "result-max";
  const manualCancel = view !== null && !view.auto_cancel && running && acceptedDone;
  const badge = view ? loopStateBadge(view.state) : null;
  const layoutBtns = loopLayoutButtons(layout);

  return (
    <div className={`panel loop-card${collapsed ? " collapsed" : ""}`}>
      <div className="panel-head">
        <span className="title">受控挂撤单闭环</span>
        <span className="muted" title="strategy=wb_probe · LIMIT · 买入类 · 1 手 · 安全价">
          策略 wb_probe · 限价 1 手 · 安全价
        </span>
        <span className="spacer" />
        {busyLoop && <span className="muted">闭环运行中（Agent 占用）</span>}
        {busyBench && <span className="muted">压测中（Agent 占用）</span>}
        {view && badge && (
          <Tag tone={loopTagTone(view.state)} title={view.state}>
            {badge.label}
          </Tag>
        )}
        {collapsed && manualCancel && (
          <Button size="sm" variant="danger" onClick={() => void cancelNow()}>
            立即撤单
          </Button>
        )}
        {onLayout &&
          layoutBtns.map((b) => (
            <Button key={b.ariaLabel} size="sm" variant="ghost" aria-label={b.ariaLabel} title={b.title} onClick={() => onLayout(b.next)}>
              {b.label}
            </Button>
          ))}
      </div>
      <div className="panel-body">
        <div className="loop-form">
          {riskBand && (
            <div className="risk-band-hint">
              该账户启用了价格偏离风控（如 max_price_deviation_bp=500），请改用〔买一−3%〕后重发。
            </div>
          )}
          <div className="loop-row">
            <label>标的</label>
            <input
              type="text"
              value={symbol}
              onChange={(e) => {
                setSymbol(e.target.value);
                // 改 symbol 使旧 prefill 失效，防止误用旧标的安全价发单
                setPrefill(null);
                setPrefillErr(null);
                setStartErr(null);
                setGuardOverride(null);
              }}
              style={{ width: 120 }}
              aria-label="闭环 symbol"
            />
            <SymbolEcho value={symbol} />
            <Button variant="primary" disabled={!account || prefilling || running} onClick={() => void doPrefill()}>
              {prefilling ? "评估中…" : "一键填入安全价"}
            </Button>
            {prefillErr && <span className="err-text">{prefillErr}</span>}
          </div>

          {prefill && (
            <>
              <div className="loop-info">
                <span>
                  <SymbolLabel symbol={prefill.symbol} name={prefill.name} />{" "}
                  <Tag title={prefill.instrument_class}>{enumZh(INSTRUMENT_CLASS, prefill.instrument_class).label}</Tag>{" "}
                  <Tag tone={prefill.account_type === "CREDIT" ? "accent" : "default"} title={prefill.account_type}>
                    {enumZh(ACCOUNT_TYPE, prefill.account_type).label}
                  </Tag>
                </span>
                <span title="lot_qty">
                  1 手 = <span className="num">{prefill.lot_qty}</span> 股
                </span>
                <span title="down_limit_e4">
                  跌停 <span className="num">{fmtE4(prefill.down_limit_e4, dp)}</span>
                </span>
                <span title="up_limit_e4">
                  涨停 <span className="num">{fmtE4(prefill.up_limit_e4, dp)}</span>
                </span>
                <span title="last_e4">
                  最新 <span className="num">{fmtE4(prefill.last_e4, dp)}</span>
                </span>
                <span title="bid1_e4">
                  买一 <span className="num">{fmtE4(prefill.bid1_e4, dp)}</span>
                </span>
                <span title="quote_age_ms">
                  行情延迟 <span className="num">{prefill.quote_age_ms ?? "--"}</span> ms
                </span>
              </div>
              {prefill.account_type === "CREDIT" && (
                <div className="loop-row">
                  <label>业务类型</label>
                  <Segmented
                    options={prefill.biz_options.map((b) => ({ value: b, label: BIZ_LABEL[b] }))}
                    value={biz}
                    onChange={setBiz}
                    disabled={running}
                  />
                </div>
              )}
              <div className="loop-row">
                <label>价格</label>
                <input
                  type="text"
                  value={priceText}
                  onChange={(e) => {
                    setPriceText(e.target.value);
                    // 改价后丢弃 422 服务端守卫快照，回到本地实时重评
                    setGuardOverride(null);
                  }}
                  style={{ width: 110 }}
                  disabled={running}
                  aria-label="限价"
                />
                <Button
                  size="sm"
                  disabled={prefill.price_e4 === null || running}
                  onClick={() => setPriceText(e4ToInput(prefill.price_e4))}
                >
                  跌停+1tick
                </Button>
                <Button
                  size="sm"
                  disabled={prefill.alt_price_e4 === null || running}
                  title={prefill.alt_price_e4 === null ? "无备选价（缺行情或低于跌停）" : "买一−3% 备选价"}
                  onClick={() => setPriceText(e4ToInput(prefill.alt_price_e4))}
                >
                  买一−3%
                </Button>
                <label style={{ width: "auto" }}>自动撤单</label>
                <input
                  type="checkbox"
                  checked={autoCancel}
                  disabled={running}
                  onChange={(e) => setAutoCancel(e.target.checked)}
                />
                <input
                  type="number"
                  value={delayText}
                  onChange={(e) => setDelayText(e.target.value)}
                  style={{ width: 80 }}
                  min={0}
                  max={10000}
                  step={100}
                  disabled={!autoCancel || running}
                  aria-label="撤单延迟 ms"
                />
                <span className="muted">ms</span>
              </div>
              <div className="guard-list">
                {guards.map((g) => (
                  <div className="guard-item" key={g.id}>
                    <span style={{ color: g.ok ? "var(--ok)" : "var(--danger)", width: 14 }}>
                      {g.ok ? "✓" : "✗"}
                    </span>
                    <span className="g-id" title={g.id}>
                      {guardLabel(g.id)}
                    </span>
                    <span className="g-msg" title={g.msg}>
                      {g.msg}
                    </span>
                  </div>
                ))}
              </div>
            </>
          )}

          <div className="loop-row">
            <label>确认</label>
            <input
              type="text"
              value={confirm}
              onChange={(e) => setConfirm(e.target.value)}
              placeholder="输入账户 ID 确认"
              style={{ width: 200 }}
              disabled={running}
              aria-label="确认账户 ID"
            />
            <Button variant="primary" disabled={!canSend} onClick={() => void send()}>
              {starting ? "发送中…" : "发送 1 手测试单"}
            </Button>
            {manualCancel && (
              <Button variant="danger" onClick={() => void cancelNow()}>
                立即撤单
              </Button>
            )}
          </div>
          {startErr && (
            <div className="err-text">
              {startErr.code}: {startErr.msg}
            </div>
          )}

          {view && (
            <>
              <div className="stepper" ref={stepperRef}>
                {view.stages.map((s) => (
                  <StageNode key={s.stage} s={s} />
                ))}
              </div>
              {view.tag_check && <TagCheckView check={view.tag_check} />}
              {view.error && (
                <div className="err-text">
                  {view.error.code}: {view.error.msg}
                </div>
              )}
              <div className="loop-summary-grid">
                {loopSummary(view).map((it) => (
                  <div className="lsg-cell" key={it.rawKey}>
                    <span className="lsg-k" title={it.rawKey}>
                      {it.label}
                    </span>
                    <span className="lsg-v">
                      <CellView cell={it.value} />
                    </span>
                  </div>
                ))}
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
