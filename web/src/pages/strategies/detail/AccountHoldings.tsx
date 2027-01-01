/* 策略在各授权账户内的资金与持仓，取自共享分账账本。每个账户单独加载，一个出错不影响其他账户。 */

import type { ReactNode } from "react";
import { Link } from "react-router-dom";

import { allocationsApi, type AccountAllocationsResp, type AllocOwnerView } from "../../../api/allocations";
import { fmtBp, fmtE4, fmtInt, inferE4Dp } from "../../../lib/format";
import { SymbolLabel, SymbolText } from "../../../ui/SymbolLabel";
import { Tag } from "../../../ui/Tag";
import { computePositionMarketValueE4, fmtE4OrPending } from "../../allocations/helpers";
import { pnlAmount } from "../pnl";

import { heldPositions, summarizeFunds, unitCostE4 } from "./holdings";
import type { StrategyTabContext } from "./tabs";
import { useAutoReload, useResource } from "./useResource";

const REFRESH_MS = 10_000;

function Tile({ label, value, note }: { label: string; value: string; note?: string | null }): ReactNode {
  return (
    <div className="b10-alloc-tile">
      <span className="b10-alloc-tile-label">{label}</span>
      <strong className="b10-alloc-tile-val mono">{value}</strong>
      {note && (
        <span className="b10-alloc-tile-sub">
          <SymbolText>{note}</SymbolText>
        </span>
      )}
    </div>
  );
}

function Funds({ owner, credit }: { owner: AllocOwnerView; credit: boolean }): ReactNode {
  const f = summarizeFunds(owner);
  const orDash = (v: number | null): string => (v === null ? "—" : fmtE4(v));
  const priceNote =
    f.missing.length > 0 ? `无法计价：${f.missing.slice(0, 2).join("、")}${f.missing.length > 2 ? " 等" : ""}` : null;
  return (
    <div className="b10-alloc-tiles sd-funds">
      <Tile label={credit ? "可用额度（元）" : "可用资金（元）"} value={fmtE4(owner.free_cash_e4)} />
      <Tile label={credit ? "冻结额度（元）" : "冻结资金（元）"} value={fmtE4(owner.reserved_cash_e4)} note="未成交买单占用" />
      <Tile
        label="持仓总市值（元）"
        value={orDash(f.market_value_e4)}
        note={priceNote ?? (f.stale ? "行情滞后" : null)}
      />
      <Tile
        label="策略总权益（元）"
        value={orDash(f.equity_e4)}
        note={credit ? "额度 + 市值，不是净资产" : "现金 + 市值"}
      />
      <Tile label="仓位占比" value={f.position_bp === null ? "—" : fmtBp(f.position_bp)} note="市值 / 总权益" />
      {credit && <Tile label="融资负债（元）" value={fmtE4OrPending(owner.fin_debt_e4)} note="本金，不含利息" />}
    </div>
  );
}

function Positions({ owner }: { owner: AllocOwnerView }): ReactNode {
  const held = heldPositions(owner);
  if (held.length === 0) return <div className="muted">当前空仓，没有持仓。</div>;
  const priceDp = inferE4Dp(held.map((p) => p.last_px_e4));
  return (
    <div className="b10-table-scroll">
      <table className="b10-table b10-table-sticky">
        <thead>
          <tr>
            <th className="sym-col">标的</th>
            <th className="b10-num">持仓（股）</th>
            <th className="b10-num">可卖（股）</th>
            <th className="b10-num">成本价（元）</th>
            <th className="b10-num">现价（元）</th>
            <th className="b10-num">市值（元）</th>
            <th className="b10-num">浮动盈亏（元）</th>
          </tr>
        </thead>
        <tbody>
          {held.map((p) => {
            const cost = unitCostE4(p);
            const mv = computePositionMarketValueE4(p.total_qty, p.last_px_e4);
            const pnl = pnlAmount(p.unrealized_pnl_e4);
            return (
              <tr key={p.symbol}>
                <td className="sym-col">
                  <SymbolLabel symbol={p.symbol} />
                </td>
                <td className="b10-num mono">{fmtInt(p.total_qty)}</td>
                <td className="b10-num mono">
                  {fmtInt(p.sellable_qty)}
                  {p.reserved_sell_qty > 0 && <div className="b10-hint">卖单占用 {fmtInt(p.reserved_sell_qty)}</div>}
                </td>
                <td className="b10-num mono">{cost === null ? "—" : fmtE4(cost, Math.max(3, priceDp))}</td>
                <td className="b10-num mono">
                  {p.last_px_e4 === null ? "—" : fmtE4(p.last_px_e4, priceDp)}
                  {p.pnl_stale && <div className="b10-hint">{p.last_px_e4 === null ? "缺行情" : "行情滞后"}</div>}
                </td>
                <td className="b10-num mono">{mv === null ? "—" : fmtE4(mv)}</td>
                <td className={`b10-num mono ${pnl.cls}`}>{pnl.text}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function AccountBody({ s, data }: StrategyTabContext & { data: AccountAllocationsResp }): ReactNode {
  const owner = data.enabled ? data.owners.find((o) => o.owner === s.sid) : undefined;
  if (owner) {
    return (
      <>
        <Funds owner={owner} credit={data.account_type === "CREDIT"} />
        <Positions owner={owner} />
      </>
    );
  }
  if (s.mode === "paper") return <div className="muted">模拟盘的资金和持仓只存在于策略进程内，这里不显示。</div>;
  return (
    <div className="muted">
      {data.enabled
        ? "策略还不是这个共享账户的成员，没有独立的资金与持仓。"
        : "未启用共享分账，无法按策略归属独立资金与持仓。"}{" "}
      <Link to="/allocations">前往分账页</Link>
    </div>
  );
}

function AccountPanel({ s, account }: StrategyTabContext & { account: string }): ReactNode {
  const res = useResource((signal) => allocationsApi.get(account, signal), "");
  useAutoReload(res, REFRESH_MS);
  const { data, error } = res;
  const owner = data?.owners.find((o) => o.owner === s.sid);
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">资金与持仓</span>
        <span className="mono">{account}</span>
        {data?.account_type && <Tag>{data.account_type === "CREDIT" ? "两融账户" : "普通账户"}</Tag>}
        {data?.enabled && data.state !== "ACTIVE" && (
          <Tag tone="warn">{data.state === "ENABLING" ? "分账启用中" : "分账停用中"}</Tag>
        )}
        {owner?.state === "RETIRED" && <Tag tone="warn">已退出分账</Tag>}
        {owner?.trade_suspended && <Tag tone="warn">已暂停交易</Tag>}
        {data && error && <Tag tone="warn">数据可能过期</Tag>}
      </div>
      <div className="panel-body sd-stack">
        {data ? (
          <AccountBody s={s} data={data} />
        ) : error ? (
          <div className="banner banner-warn">资金与持仓读取失败，将自动重试：<SymbolText>{error}</SymbolText></div>
        ) : (
          <div className="muted">正在加载资金与持仓...</div>
        )}
      </div>
    </div>
  );
}

export function AccountHoldings({ s }: StrategyTabContext): ReactNode {
  return s.allowed_accounts.map((acc) => <AccountPanel key={acc} s={s} account={acc} />);
}
