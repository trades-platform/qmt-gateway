import type { ReactNode } from "react";

import { fmtE4, fmtInt } from "../../../lib/format";
import { Dot } from "../../../ui/Dot";

/** L1 五档快照（domain QuoteSnapshot 透传，omit_defaults）。 */
interface QuoteLike {
  last_e4?: number | null;
  open_e4?: number | null;
  high_e4?: number | null;
  low_e4?: number | null;
  pre_close_e4?: number | null;
  volume?: number | null;
  amount_e4?: number | null;
  bid_px_e4?: number[];
  bid_vol?: number[];
  ask_px_e4?: number[];
  ask_vol?: number[];
  stale?: boolean;
}

export interface QuoteEntry {
  quote: QuoteLike;
  age_ms: number | null;
  stale: boolean;
}

/** 由快照内全部非空价格推导统一显示位数：存在 %10≠0 → 4；存在 %100≠0 → 3；否则 2。 */
function snapDp(q: QuoteLike): number {
  const vals: (number | null | undefined)[] = [
    q.last_e4,
    q.pre_close_e4,
    ...(q.bid_px_e4 ?? []),
    ...(q.ask_px_e4 ?? []),
  ];
  let dp = 2;
  for (const v of vals) {
    if (v === null || v === undefined || !Number.isSafeInteger(v)) continue;
    const a = Math.abs(v);
    if (a % 10 !== 0) return 4;
    if (a % 100 !== 0) dp = 3;
  }
  return dp;
}

/** 价格显示：整表统一小数位，保证 tabular-nums 纵向对齐。 */
function fmtPx(v: number | null | undefined, dp: number): string {
  if (v === null || v === undefined) return "--";
  return fmtE4(v, dp);
}

function BookSide({
  title,
  px,
  vol,
  maxVol,
  side,
  reversed,
  dp,
}: {
  title: string;
  px: number[];
  vol: number[];
  maxVol: number;
  side: "ask" | "bid";
  reversed?: boolean;
  dp: number;
}): ReactNode {
  const idx = [0, 1, 2, 3, 4].filter((i) => i < px.length || i < vol.length);
  const rows = reversed ? [...idx].reverse() : idx;
  // 红=买/涨，绿=卖/跌（仅方向语义）
  const color = side === "bid" ? "var(--up)" : "var(--down)";
  return (
    <div className="l1-side">
      <h4>{title}</h4>
      {rows.map((i) => {
        const v = vol[i] ?? 0;
        return (
          <div className="l1-row" key={i}>
            <span className="muted">{side === "ask" ? `卖${i + 1}` : `买${i + 1}`}</span>
            <span className="px" style={{ color }}>
              {fmtPx(px[i], dp)}
            </span>
            <span className="l1-bar-track">
              <span
                className="l1-bar"
                style={{ width: `${maxVol > 0 ? Math.round((v / maxVol) * 100) : 0}%`, background: color }}
              />
            </span>
            <span className="vol">{fmtInt(v)}</span>
          </div>
        );
      })}
    </div>
  );
}

/** 卖 5→卖 1 / 买 1→买 5：价、量、量条。 */
export function Level1Book({
  entry,
  meta,
}: {
  entry: QuoteEntry;
  meta?: { first_tick_ms?: number; source_agent_id?: string; subscribed?: boolean };
}): ReactNode {
  const q = entry.quote;
  const bidPx = q.bid_px_e4 ?? [];
  const askPx = q.ask_px_e4 ?? [];
  const bidVol = q.bid_vol ?? [];
  const askVol = q.ask_vol ?? [];
  const maxVol = Math.max(1, ...bidVol, ...askVol);
  const dp = snapDp(q);

  return (
    <div>
      <div className="l1-meta">
        <span>
          最新 <span style={{ color: "var(--fg)" }}>{fmtPx(q.last_e4, dp)}</span>
        </span>
        <span>昨结 {fmtPx(q.pre_close_e4, dp)}</span>
        <span>量 {fmtInt(q.volume ?? null)}</span>
        <span>额 {fmtE4(q.amount_e4 ?? null, 2)}</span>
        <span>age {entry.age_ms ?? "--"} ms</span>
        <span className="status-inline">
          <Dot tone={entry.stale ? "warn" : "ok"} />
          <span>{entry.stale ? "陈旧" : "新鲜"}</span>
        </span>
        {meta?.first_tick_ms !== undefined && <span>首帧 {meta.first_tick_ms} ms</span>}
        {meta?.source_agent_id && <span>源 {meta.source_agent_id}</span>}
      </div>
      <div className="l1-book">
        <BookSide title="卖盘" px={askPx} vol={askVol} maxVol={maxVol} side="ask" reversed dp={dp} />
        <BookSide title="买盘" px={bidPx} vol={bidVol} maxVol={maxVol} side="bid" dp={dp} />
      </div>
    </div>
  );
}
