import type { ReactNode } from "react";

import { fmtE4, fmtInt } from "../../../lib/format";
import type { QuoteVM } from "../../../lib/inspectorSchema";
import { StatStrip } from "./CellView";

/** 价格显示：整表统一小数位，保证 tabular-nums 纵向对齐；空档（0 / 缺失）→ "--"。 */
function fmtPx(v: number | undefined, dp: number): string {
  if (v === undefined || v === 0 || !Number.isSafeInteger(v)) return "--";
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
      <h4 title={side === "ask" ? "ask_px_e4 / ask_vol" : "bid_px_e4 / bid_vol"}>{title}</h4>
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

/** L1 五档：顶部行情摘要（flex:none）+ 卖 5→卖 1 / 买 1→买 5 + 元数据条；quote_snapshot 与 get_full_tick 复用。 */
export function Level1Book({ vm, children }: { vm: QuoteVM; children?: ReactNode }): ReactNode {
  const { book, dp } = vm;
  const maxVol = Math.max(1, ...book.bidVol, ...book.askVol);
  return (
    <div className="view-pane">
      <StatStrip items={vm.head} />
      <div className="kv-scroll">
        <div className="l1-book">
          <BookSide title="卖盘" px={book.askPx} vol={book.askVol} maxVol={maxVol} side="ask" reversed dp={dp} />
          <BookSide title="买盘" px={book.bidPx} vol={book.bidVol} maxVol={maxVol} side="bid" dp={dp} />
        </div>
        <StatStrip items={vm.foot} className="kpi-strip l1-foot" />
        {children}
      </div>
    </div>
  );
}
