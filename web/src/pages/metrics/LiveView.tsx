/* 实时视图：下单与撤单、Agent 调用、策略调用与查询通道、行情与回报、网关进程。 */

import { useState, type ReactNode } from "react";
import { Link } from "react-router-dom";

import type { MetricsResp, Origin } from "../../api/metrics";
import { fmtInt } from "../../lib/format";
import { Dot } from "../../ui/Dot";

import { hasOrderOrigin, LiveData, rpcRows, type Latency } from "./live";
import { Breakdown, Choice, LatencyTds, LatencyThs, NumTd } from "./parts";
import { ageText, codeText, latencyText, storeText } from "./texts";

const ROWS_SHOWN = 5;

function Cell({ label, v, title }: { label: string; v: number | null; title?: string }): ReactNode {
  return (
    <div className="c" title={title}>
      <span>{label}</span>
      <b className={v ? "" : "z"}>{v === null ? "—" : fmtInt(v)}</b>
    </div>
  );
}

function TradeSection({ d, sel }: { d: LiveData; sel: readonly Origin[] }): ReactNode {
  const head = (
    <div className="mx-h">
      <h2>下单与撤单</h2>
    </div>
  );
  if (!hasOrderOrigin(sel)) {
    return (
      <section className="mx-section">
        {head}
        <div className="mx-empty">所选来源没有下单。下单只来自策略；工作台的测试单归入探测。</div>
      </section>
    );
  }
  const submits = (result: string): number => d.sum("order_submit_total", { result });
  const refused = d.by("order_submit_total", "code", { result: ["refused", "rejected"] });
  const acks = (result: string | readonly string[]): number => d.sum("cancel_ack_total", { result });
  const accounts = d.labels(["order_broker_ack_latency_us"], "account");
  const latencies: { name: string; note?: string; l: Latency }[] = [
    { name: "本地落库", note: "风控通过后写入订单库", l: d.latency("order_local_latency_us") },
    ...(accounts.length > 0 ? accounts : [null]).map((account, i) => ({
      name: account === null ? "柜台确认" : `柜台确认 ${d.view.accounts[account] ?? account}`,
      note: i === 0 ? "从派单起算，到拿到委托号；含 Agent 和柜台，不含本地落库" : undefined,
      l: account === null ? d.latency("order_broker_ack_latency_us") : d.latency("order_broker_ack_latency_us", { account }),
    })),
    { name: "撤单生效", note: "从发出撤单到柜台确认撤掉", l: d.latency("cancel_effective_latency_us") },
  ];
  return (
    <section className="mx-section">
      {head}
      <div className="mx-trade">
        <div>
          <div className="mx-res">
            <span className="rk">下单</span>
            <Cell label="提交" v={d.sum("order_submit_total")} />
            <Cell label="已派单" v={submits("ok")} />
            <Cell label="拒绝" v={submits("refused") + submits("rejected")} title="被网关的风控或状态检查拦下，没有发往柜台" />
            <Cell label="待查" v={d.sum("order_uncertain_total")} title="派单后没收到 Agent 的结果，网关会向柜台查询" />
            <span className="rk">撤单</span>
            <Cell label="提交" v={d.sum("cancel_submit_total")} />
            <Cell label="已受理" v={acks("accepted")} />
            <Cell label="柜台拒绝" v={acks(["refused", "uncancellable"])} />
            <Cell label="等待发出" v={d.sum("cancel_submit_total", { result: "DEFERRED" })} title="还没有委托号，拿到后再撤" />
            <span className="rk">订单</span>
            <Cell label="当前未完结" v={d.view.gauges.length > 0 ? (d.gauge("orders_open") ?? 0) : null} />
            <Cell label="全部成交" v={d.sum("order_final_total", { state: "FILLED" })} />
            <Cell label="柜台拒单" v={d.sum("order_final_total", { state: "REJECTED", by: "BROKER" })} />
            <Cell label="对账补回" v={d.sum("recon_repair_total")} title="回报没有及时到达，由对账补上的委托和成交" />
          </div>
          <Breakdown label="拒绝原因" rows={refused} text={codeText} />
          <Breakdown label="撤单没有结果" rows={[["超时", acks("timeout")] as const, ["断线", acks("offline")] as const].filter(([, n]) => n > 0)} />
        </div>
        <div className="mx-scroll">
          <table className="mx-t">
            <thead>
              <tr>
                <th>耗时</th>
                <th className="n">样本</th>
                <LatencyThs />
              </tr>
            </thead>
            <tbody>
              {latencies.map(({ name, note, l }) => (
                <tr key={name}>
                  <td>
                    {name}
                    {note && <span className="sub">{note}</span>}
                  </td>
                  <NumTd v={l.n} />
                  <LatencyTds l={l} />
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    </section>
  );
}

function AgentSection({ d, agents }: { d: LiveData; agents: readonly string[] }): ReactNode {
  const [showAll, setShowAll] = useState(false);
  const groups = agents.map((agent) => ({ agent, rows: rpcRows(d, agent) }));
  const hidden = groups.reduce((a, g) => a + Math.max(0, g.rows.length - ROWS_SHOWN), 0);
  return (
    <section className="mx-section">
      <div className="mx-h">
        <h2>Agent 调用</h2>
        <span className="muted">网关发往 QMT，耗时只算成功的调用</span>
      </div>
      <div className="mx-scroll">
        <table className="mx-t">
          <thead>
            <tr>
              <th>方法</th>
              <th className="n">次数</th>
              <th className="n">超时</th>
              <th className="n">报错</th>
              <th className="n" title="Agent 正常返回，但内容是拒绝或部分失败，例如撤单被拒、订阅失败">
                被拒
              </th>
              <LatencyThs />
            </tr>
          </thead>
          {groups.map(({ agent, rows }) => {
            const connected = d.gauge("agent_host", { agent, field: "connected" });
            const errors = d.by("agent_rpc_error_total", "code", { agent });
            const late = d.sum("agent_rpc_late_total", { agent });
            const mixed = d.sum("agent_rpc_mixed_total", { agent });
            return (
              <tbody key={agent}>
                <tr className="g">
                  <td colSpan={9}>
                    <div className="gi">
                      <Dot tone={connected === null ? "muted" : connected ? "ok" : "danger"} />
                      <b>{agent}</b>
                      {connected === 0 && <span className="err-text">未连接，</span>}
                      当前在途 <span className="mono">{fmtInt(d.gauge("agent_rpc_inflight", { agent }) ?? 0)}</span>，断链{" "}
                      <span className="mono">{fmtInt(d.sum("agent_link_total", { agent, event: "lost" }))}</span> 次
                      {late > 0 && (
                        <span title="超时之后才到的响应">
                          ，迟到 <span className="mono">{fmtInt(late)}</span>
                        </span>
                      )}
                      {errors.length > 0 && "，错误码 "}
                      {errors.map(([code, n], i) => (
                        <span key={code} className="mono">
                          {i > 0 && "、"}
                          {code} {fmtInt(n)}
                        </span>
                      ))}
                      {mixed > 0 && (
                        <span title="一次请求里同时有真实和探测的需求，分不开来源，没有计入下面各行">
                          ，另有 <span className="mono">{fmtInt(mixed)}</span> 次与探测合并
                        </span>
                      )}
                    </div>
                  </td>
                </tr>
                {rows.length === 0 && (
                  <tr>
                    <td colSpan={9} className="z">
                      这段时间没有调用
                    </td>
                  </tr>
                )}
                {rows.slice(0, showAll ? undefined : ROWS_SHOWN).map((r) => (
                  <tr key={r.method}>
                    <td className="mono">{r.method}</td>
                    <NumTd v={r.calls} />
                    <NumTd v={r.timeout} />
                    <NumTd v={r.error} />
                    <NumTd v={r.refused} />
                    <LatencyTds l={r.latency} />
                  </tr>
                ))}
              </tbody>
            );
          })}
        </table>
      </div>
      {agents.length === 0 && <div className="mx-empty">没有配置 Agent。</div>}
      {hidden > 0 && (
        <button type="button" className="link-btn mx-more" onClick={() => setShowAll(!showAll)}>
          {showAll ? "收起" : `显示其余 ${hidden} 个方法`}
        </button>
      )}
    </section>
  );
}

const GATES = [
  ["light", "轻量查询"],
  ["heavy", "重型查询"],
] as const;

export type NbView = "strategy" | "method";

function StrategySection({
  d,
  by,
  onBy,
  strategies,
}: {
  d: LiveData;
  by: NbView;
  onBy: (v: NbView) => void;
  strategies: Readonly<Record<string, string>>;
}): ReactNode {
  const rows = by === "strategy" ? d.by("nb_strategy_rpc_total", "strategy") : d.by("nb_rpc_total", "method");
  return (
    <section className="mx-section">
      <div className="mx-h">
        <h2>策略调用</h2>
        <span className="muted">策略发给网关</span>
        <span className="spacer" />
        <Choice
          ariaLabel="分组方式"
          value={by}
          onChange={onBy}
          options={[
            { value: "strategy", label: "按策略" },
            { value: "method", label: "按方法" },
          ]}
        />
      </div>
      {rows.length === 0 ? (
        <div className="mx-empty">这段时间没有策略调用。</div>
      ) : (
        <div className="mx-scroll">
          <table className="mx-t">
            <thead>
              <tr>
                <th>{by === "strategy" ? "策略" : "方法"}</th>
                <th className="n">次数</th>
                {by === "strategy" ? (
                  <>
                    <th className="n">被限流</th>
                    <th className="n">报错</th>
                    <th className="n" title="请求正常处理，但结果是拒绝、重复或部分失败">
                      被拒
                    </th>
                    <th className="n">中途断开</th>
                  </>
                ) : (
                  <LatencyThs />
                )}
              </tr>
            </thead>
            <tbody>
              {rows.map(([key, n]) => (
                <tr key={key}>
                  {by === "strategy" ? (
                    <>
                      <td>
                        {key === "_other" ? "其他" : (
                          <Link to={`/strategies/${encodeURIComponent(key)}`} title={key}>
                            {strategies[key] ?? key}
                          </Link>
                        )}
                      </td>
                      <NumTd v={n} />
                      {["busy", ["client_err", "server_err"], ["negative", "partial"], "closed"].map((outcome) => (
                        <NumTd key={String(outcome)} v={d.sum("nb_strategy_rpc_total", { strategy: key, outcome })} />
                      ))}
                    </>
                  ) : (
                    <>
                      <td className="mono">{key}</td>
                      <NumTd v={n} />
                      <LatencyTds l={d.latency("nb_rpc_latency_us", { method: key })} />
                    </>
                  )}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <Breakdown label="限流原因" rows={d.by("nb_busy_total", "reason")} text={codeText} />
      <div className="mx-h mx-h-sub">
        <h2>查询通道</h2>
        <span className="muted">占用和排队是当前值</span>
      </div>
      <table className="mx-t">
        <thead>
          <tr>
            <th>通道</th>
            <th className="n">占用</th>
            <th className="n">排队</th>
            <th className="n">排队耗时 p95</th>
          </tr>
        </thead>
        <tbody>
          {GATES.map(([gate, name]) => {
            const slot = (state: string): number | null => d.gauge("nb_gate_slots", { gate, state });
            const wait = d.latency("nb_gate_wait_us", { gate });
            return (
              <tr key={gate}>
                <td>{name}</td>
                <td className="n">
                  {slot("in_use") ?? "—"} / {slot("capacity") ?? "—"}
                </td>
                <NumTd v={slot("waiting")} />
                <td
                  className={wait.p95 === null ? "n z" : "n"}
                  title={wait.p95 === null ? `只有 ${wait.n} 个样本，不足以计算` : undefined}
                >
                  {latencyText(wait.p95)}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </section>
  );
}

function FeedSection({ d, agents }: { d: LiveData; agents: readonly string[] }): ReactNode {
  return (
    <section className="mx-section">
      <div className="mx-h">
        <h2>行情与回报</h2>
        <span className="muted">行数和回报数按窗口统计，其余是当前值</span>
      </div>
      <div className="mx-scroll">
        <table className="mx-t">
          <thead>
            <tr>
              <th>Agent</th>
              <th className="n">行情行数</th>
              <th className="n">距上次推送</th>
              <th className="n">委托成交回报</th>
              <th className="n">距上次回报</th>
              <th className="n">待处理</th>
              <th className="n">待重发</th>
              <th className="n">心跳</th>
            </tr>
          </thead>
          <tbody>
            {agents.map((agent) => {
              const host = (field: string): number | null => d.gauge("agent_host", { agent, field });
              const age = (ms: number | null): ReactNode => <td className={ms === null ? "n z" : "n"}>{ageText(ms)}</td>;
              const cb = host("last_cb_age_s");
              return (
                <tr key={agent}>
                  <td className="mono">
                    {agent}
                    {host("connected") === 0 && <span className="sub err-text">未连接</span>}
                  </td>
                  <NumTd v={d.sum("quote_rows_total", { agent })} />
                  {age(d.gauge("quote_push_age_ms", { agent }))}
                  <NumTd v={d.sum("agent_event_total", { agent })} />
                  {age(cb === null ? null : cb * 1000)}
                  <NumTd v={host("disp_queue")} />
                  <NumTd v={host("retx_len")} />
                  {age(host("hb_age_ms"))}
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function ProcessSection({ d }: { d: LiveData }): ReactNode {
  const pair = (name: string): ReactNode => {
    const l = d.latency(name);
    return (
      <span title={l.p99 === null ? `只有 ${l.n} 个样本` : undefined}>
        {latencyText(l.p50)} / {latencyText(l.p99)}
      </span>
    );
  };
  const alerts = d.by("alert_total", "code");
  const dropped = d.by("metrics_dropped_total", "reason");
  const unmatched = d.sum("agent_rpc_unmatched_total");
  const store = storeText(d.view.store, d.view.server_us);
  return (
    <section className="mx-section">
      <div className="mx-h">
        <h2>网关进程</h2>
      </div>
      <dl className="mx-kv">
        <div>
          <dt>事件循环延迟 p50 / p99</dt>
          <dd>{pair("loop_lag_us")}</dd>
        </div>
        <div>
          <dt>订单库提交 p50 / p99</dt>
          <dd>{pair("db_commit_us")}</dd>
        </div>
        <div>
          <dt>告警</dt>
          <dd>{alerts.length > 0 ? alerts.map(([code, n]) => `${code} ${fmtInt(n)}`).join("、") : 0}</dd>
        </div>
        <div>
          <dt>历史数据写入</dt>
          <dd className={store.ok ? "" : "warn-text"}>{store.text}</dd>
        </div>
        <div>
          <dt>对不上请求的 Agent 响应</dt>
          <dd>{fmtInt(unmatched)}</dd>
        </div>
        <div>
          <dt>未记录的指标</dt>
          <dd title={dropped.map(([r, n]) => `${r} ${n}`).join("，") || undefined}>
            {fmtInt(dropped.reduce((a, [, n]) => a + n, 0))}
          </dd>
        </div>
      </dl>
    </section>
  );
}

export function LiveView({
  view,
  sel,
  agents,
  strategies,
  nb,
  onNb,
}: {
  view: MetricsResp;
  sel: readonly Origin[];
  /** 已配置的 Agent；没有调用的也列出 */
  agents: readonly string[];
  strategies: Readonly<Record<string, string>>;
  nb: NbView;
  onNb: (v: NbView) => void;
}): ReactNode {
  const d = new LiveData(view, sel);
  const allAgents = [...new Set([...agents, ...d.labels(["agent_rpc_total", "agent_host"], "agent")])];
  return (
    <>
      <TradeSection d={d} sel={sel} />
      <div className="mx-cols">
        <AgentSection d={d} agents={allAgents} />
        <StrategySection d={d} by={nb} onBy={onNb} strategies={strategies} />
      </div>
      <div className="mx-cols">
        <FeedSection d={d} agents={allAgents} />
        <ProcessSection d={d} />
      </div>
      <div className="mx-foot">
        来源筛选作用于下单与撤单、Agent 调用、策略调用和排队耗时；行情与回报、网关进程不分来源，包含探测。顶部的异常订单始终包含所有订单。
        耗时图：圆点是 p50，横线延伸到 p95 或 p99。耗时取所在区间的上限，实际值不高于所示；样本太少时显示“—”。当前值每 10 秒采样一次。
      </div>
    </>
  );
}
