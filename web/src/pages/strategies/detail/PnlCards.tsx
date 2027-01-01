/* 概览顶部的四项收益：今日、本月、今年、累计。 */

import type { ReactNode } from "react";
import { Link } from "react-router-dom";

import type { PnlMetric, StrategyPnlView } from "../../../api/strategies";
import { useAnnotate } from "../../../lib/symbolNames";
import { SymbolText } from "../../../ui/SymbolLabel";
import { Tag } from "../../../ui/Tag";
import { fmtPnlDay, pnlText, untrackedText } from "../pnl";
import { strategyPath, useStrategies } from "../strategiesContext";

const CARDS: readonly [PnlMetric, string][] = [
  ["today", "今日收益"],
  ["month", "本月收益"],
  ["year", "今年收益"],
  ["total", "累计收益"],
];

function Card({ it, metric, label }: { it: StrategyPnlView; metric: PnlMetric; label: string }): ReactNode {
  const v = pnlText(it, metric);
  const since =
    metric === "total" && it.total_e4 !== null && it.since_day && !it.since_limited.includes("total")
      ? `自 ${fmtPnlDay(it.since_day, it.as_of_day)} 起`
      : null;
  const annotate = useAnnotate([v.title ?? ""]);
  return (
    <div className="b10-alloc-tile" title={v.title && annotate(v.title)}>
      <span className="b10-alloc-tile-label">{label}</span>
      <strong className={`b10-alloc-tile-val mono ${v.cls}`}>{v.text}</strong>
      <span className="b10-alloc-tile-sub">
        <SymbolText>{[v.note, since].filter(Boolean).join(" · ")}</SymbolText>
      </span>
    </div>
  );
}

export function PnlCards({ sid }: { sid: string }): ReactNode {
  const { pnl } = useStrategies();
  const it = pnl.data?.items.find((x) => x.sid === sid);
  const untracked = it ? untrackedText(it) : null;
  let empty: string | null = untracked?.long ?? null;
  if (!it) empty = pnl.failed ? "收益加载失败，将自动重试。" : pnl.data ? "暂无收益数据。" : "正在加载收益...";
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">收益（元）</span>
        {it?.as_of_day && <span className="muted">截至 {fmtPnlDay(it.as_of_day, null)}</span>}
        {it && pnl.failed && <Tag tone="warn">数据可能过期</Tag>}
        <span className="spacer" />
        <Link to={strategyPath(sid, "pnl")} replace>
          曲线与明细
        </Link>
      </div>
      <div className="panel-body">
        {!it || empty !== null ? (
          <div className="muted">{empty}</div>
        ) : (
          <>
            <div className="b10-alloc-tiles">
              {CARDS.map(([metric, label]) => (
                <Card key={metric} it={it} metric={metric} label={label} />
              ))}
            </div>
            <div className="b10-hint">
              按策略分账账本计算，手续费为估算；资金划拨、持仓划拨和人工调整不算收益。
              {(it.basis === "credit_limit" || it.basis === "mixed") && "两融账户未扣融资利息。"}
            </div>
          </>
        )}
      </div>
    </div>
  );
}
