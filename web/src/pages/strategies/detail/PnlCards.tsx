/* 概览顶部的四项收益与最大回撤，和列表共用同一份数据与取值规则。 */

import { Fragment, type ReactNode } from "react";
import { Link } from "react-router-dom";

import type { PnlMetric, StrategyPerfView } from "../../../api/strategies";
import { useAnnotate } from "../../../lib/symbolNames";
import { SymbolText } from "../../../ui/SymbolLabel";
import { Tag } from "../../../ui/Tag";
import { annualizedLines, closedText, drawdownCell, strategyCell, windowLabel, type PerfLine } from "../perf";
import { LineText } from "../PerfFigs";
import { fmtPnlDay, untrackedText } from "../pnl";
import { strategyPath, useStrategies } from "../strategiesContext";

const CARDS: readonly [PnlMetric, string][] = [
  ["today", "今日收益"],
  ["month", "本月收益"],
  ["year", "今年收益"],
  ["total", "累计收益"],
];

const lineText = (l: PerfLine): string => (l.label ? `${l.label} ${l.text}` : l.text);

function Card({
  it,
  metric,
  label,
  closedDate,
}: {
  it: StrategyPerfView;
  metric: PnlMetric;
  label: string;
  closedDate: string;
}): ReactNode {
  const cell = strategyCell(it, metric, closedDate);
  const { total_e4, since_day, since_limited, as_of_day } = it.pnl;
  const since =
    metric === "total" && total_e4 !== null && since_day && !since_limited.includes("total")
      ? `自 ${fmtPnlDay(since_day, as_of_day)} 起`
      : null;
  const annotate = useAnnotate([cell.title ?? ""]);
  return (
    <div className="b10-alloc-tile" title={cell.title && annotate(cell.title)}>
      <span className="b10-alloc-tile-label">{label}</span>
      {cell.amount && <strong className={`b10-alloc-tile-val mono ${cell.amount.cls}`}>{cell.amount.text}</strong>}
      {cell.lines.map((l, i) => (
        <span key={i} className={l.plain ? "b10-alloc-tile-sub" : `mono pnl-rate ${l.cls}`}>
          <SymbolText>{lineText(l)}</SymbolText>
        </span>
      ))}
      <span className="b10-alloc-tile-sub">
        <SymbolText>{[...new Set([...cell.notes.map((n) => n.text), since])].filter(Boolean).join(" · ")}</SymbolText>
      </span>
    </div>
  );
}

export function PnlCards({ sid }: { sid: string }): ReactNode {
  const { perf } = useStrategies();
  const { data, failed } = perf;
  const it = data?.items.find((x) => x.sid === sid);
  const untracked = it ? untrackedText(it.pnl) : null;
  let empty: string | null = untracked?.long ?? null;
  if (!it) empty = failed ? "收益加载失败，将自动重试。" : data ? "暂无收益数据。" : "正在加载收益...";
  const drawdown = it && data && empty === null ? drawdownCell(it.perf) : null;
  const annual = it && data && empty === null ? annualizedLines(it.perf) : null;
  // 有合计时只写合计；算不出时只写原因，混合口径写两种口径
  const drawdownTexts =
    drawdown?.amount && drawdown.amount.text !== "—" ? [drawdown.amount.text] : drawdown?.lines.map(lineText);
  return (
    <div className="panel">
      <div className="panel-head pnl-cards-head">
        <span className="title">收益（元）</span>
        {it?.pnl.as_of_day && <span className="muted">截至 {fmtPnlDay(it.pnl.as_of_day, null)}</span>}
        {drawdownTexts && (
          <span title={drawdown?.title}>
            最大回撤（{windowLabel(data!.window)}） {drawdownTexts.join(" · ")}
          </span>
        )}
        {annual && annual.lines.length > 0 && (
          <span title={annual.title}>
            年化收益率（{windowLabel(data!.window)}，{closedText(data!.closed_through)}）{" "}
            {annual.lines.map((l, i) => (
              <Fragment key={i}>
                {i > 0 && " · "}
                <span className={l.cls}>
                  <LineText line={l} />
                </span>
              </Fragment>
            ))}
          </span>
        )}
        {it && failed && <Tag tone="warn">数据可能过期</Tag>}
        <span className="spacer" />
        <Link to={strategyPath(sid, "pnl")} replace>
          曲线与明细
        </Link>
      </div>
      <div className="panel-body">
        {!it || !data || empty !== null ? (
          <div className="muted">{empty}</div>
        ) : (
          <>
            <div className="b10-alloc-tiles">
              {CARDS.map(([metric, label]) => (
                <Card key={metric} it={it} metric={metric} label={label} closedDate={data.closed_date} />
              ))}
            </div>
            <div className="b10-hint">
              按策略分账账本计算，手续费为估算；资金划拨、持仓划拨和人工调整不算收益。
              {(it.pnl.basis === "credit_limit" || it.pnl.basis === "mixed") &&
                "两融账户按买入额度计算收益率，未扣融资利息。"}
            </div>
          </>
        )}
      </div>
    </div>
  );
}
