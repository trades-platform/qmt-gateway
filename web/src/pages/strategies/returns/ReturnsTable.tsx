/* 历史回看的明细表：最新在前，盘中的今日单列一行，不加进当月或当年。 */

import { useLayoutEffect, useRef, type ReactNode } from "react";
import { Link } from "react-router-dom";

import type { HistoryBreak, HistoryBucket, HistoryPeriod, PerfLive } from "../../../api/strategies";
import { fmtE4, fmtInt, fmtSignedE4 } from "../../../lib/format";
import { Button } from "../../../ui/Button";
import { drawdownText, navText, ratioText } from "../perf";
import { pnlAmount, reasonCodeText } from "../pnl";

import { bucketLabel, bucketNotes } from "./returnsSeries";

const MAX_NOTES = 2;
const HEAD: Record<HistoryPeriod, { title: string; key: string; drawdown: string }> = {
  day: { title: "每日明细", key: "日期", drawdown: "回撤" },
  month: { title: "每月明细", key: "月份", drawdown: "期内最大回撤" },
  year: { title: "每年明细", key: "年份", drawdown: "期内最大回撤" },
};

/** 「估」固定留位，数字始终对齐；每个数字只看自己的标记。 */
function NumTd({ text, cls = "", estimated }: { text: string; cls?: string; estimated: boolean }): ReactNode {
  return (
    <td className={`b10-num mono ${cls}`}>
      {text}
      <span className="est" title={estimated ? "估算：部分价格不是当日收盘价" : undefined}>
        {estimated && "估"}
      </span>
    </td>
  );
}

const drawdownOf = (v: number | null): string => (v === null ? "—" : drawdownText(v));
const equityOf = (v: number | null): string => (v === null ? "—" : fmtE4(v));

/** 本金进出不是盈亏，不着色；同一期有进有出时分两行，不互相抵消。 */
function FlowTd({ b }: { b: HistoryBucket }): ReactNode {
  const parts = [b.inflow_e4 ? b.inflow_e4 : null, b.outflow_e4 ? -b.outflow_e4 : null].filter((v) => v !== null);
  return (
    <td className="b10-num mono">
      {parts.length === 0 ? "—" : parts.map((v) => <div key={v}>{fmtSignedE4(v)}</div>)}
    </td>
  );
}

function LiveRow({ live, mixed, period }: { live: PerfLive; mixed: boolean; period: HistoryPeriod }): ReactNode {
  const pnl = pnlAmount(live.pnl_e4);
  const ppm = ratioText(live.return_ppm);
  const reason = live.return_ppm === null && live.reason !== null && reasonCodeText(live.reason);
  return (
    <tr className="ret-live">
      <td className="mono">{bucketLabel(live.day)}</td>
      <NumTd {...pnl} estimated={live.estimated} />
      {!mixed && (
        <>
          <NumTd {...ppm} estimated={live.estimated} />
          <NumTd
            text={period === "day" ? drawdownOf(live.drawdown_ppm) : "—"}
            estimated={period === "day" && live.drawdown_estimated}
          />
          <NumTd text={navText(live.nav_e6)} estimated={live.nav_estimated} />
          <NumTd text="—" estimated={false} />
        </>
      )}
      <td className="b10-num">—</td>
      {!mixed && period !== "day" && <td className="b10-num">—</td>}
      <td className="muted">{[reason, "盘中，收盘后并入明细"].filter(Boolean).join(" · ")}</td>
    </tr>
  );
}

export interface ReturnsTableProps {
  period: HistoryPeriod;
  /** 混合口径只有金额，比率、净值和权益整列不显示 */
  mixed: boolean;
  /** 按时间升序 */
  buckets: readonly HistoryBucket[];
  breaks: readonly HistoryBreak[];
  live: PerfLive | null;
  /** 已显示的行数，不含今日 */
  visible: number;
  hasOlder: boolean;
  loadingMore: boolean;
  /** 整套数据被替换的原因 */
  changed: string | null;
  drillTo: (key: string) => string;
  onMore: () => void;
}

export function ReturnsTable({
  period,
  mixed,
  buckets,
  breaks,
  live,
  visible,
  hasOlder,
  loadingMore,
  changed,
  drillTo,
  onMore,
}: ReturnsTableProps): ReactNode {
  const bodyRef = useRef<HTMLTableSectionElement>(null);
  const moreRef = useRef<HTMLDivElement>(null);
  /** 点「显示更早」时已有的行数；按钮消失后焦点移到第一个新行 */
  const focusFrom = useRef<number | null>(null);
  const head = HEAD[period];
  const rows = [...buckets].reverse().slice(0, visible);
  const bridges = new Map(breaks.flatMap((b) => (b.kind === "bridge" && period === "day" ? [[b.day, b] as const] : [])));
  const more = visible < buckets.length || hasOlder;
  const ref = buckets.at(-1)?.to_day ?? null;

  useLayoutEffect(() => {
    const from = focusFrom.current;
    if (from === null || rows.length <= from) return;
    focusFrom.current = null;
    if (!moreRef.current) bodyRef.current?.querySelectorAll<HTMLElement>("tr:not(.ret-live)")[from]?.focus();
  }, [rows.length]);

  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">{head.title}（最新在前）</span>
        {period !== "day" && <span className="muted">点{head.key}查看{period === "month" ? "当月每日" : "当年每月"}</span>}
        <span role="status">{changed}</span>
      </div>
      <div className="panel-body flush">
        <table className="b10-table ret-table">
          <caption className="ret-caption">{head.title}</caption>
          <thead>
            <tr>
              <th scope="col">{head.key}</th>
              <th scope="col" className="b10-num est-slot">
                收益（元）
              </th>
              {!mixed && (
                <>
                  <th scope="col" className="b10-num est-slot">
                    收益率
                  </th>
                  <th scope="col" className="b10-num est-slot">
                    {head.drawdown}
                  </th>
                  <th scope="col" className="b10-num est-slot">
                    净值
                  </th>
                  <th scope="col" className="b10-num est-slot">
                    期末权益（元）
                  </th>
                </>
              )}
              <th scope="col" className="b10-num">
                本金进出（元）
              </th>
              {!mixed && period !== "day" && (
                <th scope="col" className="b10-num">
                  交易日
                </th>
              )}
              <th scope="col">说明</th>
            </tr>
          </thead>
          <tbody ref={bodyRef}>
            {live && <LiveRow live={live} mixed={mixed} period={period} />}
            {rows.map((b) => {
              const notes = bucketNotes(b, period, bridges.get(b.key), ref);
              const day = period === "day";
              return (
                <tr key={b.key} tabIndex={-1}>
                  <td className="mono">
                    {day ? bucketLabel(b.key) : <Link to={{ search: drillTo(b.key) }}>{bucketLabel(b.key)}</Link>}
                  </td>
                  <NumTd {...pnlAmount(b.pnl_e4)} estimated={b.estimated && b.pnl_e4 !== null} />
                  {!mixed && (
                    <>
                      <NumTd {...ratioText(b.return_ppm)} estimated={b.estimated && b.return_ppm !== null} />
                      {day ? (
                        <NumTd text={drawdownOf(b.drawdown_ppm)} estimated={b.drawdown_estimated} />
                      ) : (
                        <NumTd
                          text={drawdownOf(b.max_drawdown_ppm)}
                          estimated={b.estimated && b.max_drawdown_ppm !== null}
                        />
                      )}
                      <NumTd text={navText(b.nav_e6)} estimated={b.nav_estimated} />
                      <NumTd text={equityOf(b.equity_e4)} estimated={b.estimated && b.equity_e4 !== null} />
                    </>
                  )}
                  <FlowTd b={b} />
                  {!mixed && !day && <td className="b10-num mono">{fmtInt(b.days)}</td>}
                  <td className="muted" title={notes.length > MAX_NOTES ? notes.join(" · ") : undefined}>
                    {notes.slice(0, MAX_NOTES).join(" · ")}
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
      {buckets.length > 0 && (
        <div className="ret-more">
          <span role="status">
            已显示 {rows.length} / {buckets.length}
            {hasOlder && "+"}
          </span>
          {more && (
            <div ref={moreRef}>
              <Button
                size="sm"
                // 不用 disabled：加载时按钮失去焦点，键盘用户会回到页首
                aria-disabled={loadingMore}
                onClick={() => {
                  if (loadingMore) return;
                  focusFrom.current = rows.length;
                  onMore();
                }}
              >
                {loadingMore ? "加载中..." : "显示更早的记录"}
              </Button>
            </div>
          )}
        </div>
      )}
    </div>
  );
}
