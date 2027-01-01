/* 委托与成交：当前挂单（4s 轮询，可撤单）、某一交易日的委托和成交。 */

import { useState, type ReactNode } from "react";

import {
  strategiesApi,
  type StrategyOrderView,
  type StrategyPageResp,
  type StrategyTradeView,
} from "../../../api/strategies";
import { fmtDate8, fmtE4, fmtEpochMs, fmtEpochUs, fmtInt, fmtTime6, inferE4Dp } from "../../../lib/format";
import { CANCEL_STATE, enumZh, ORDER_BIZ, ORDER_STATE, PRICE_TYPE } from "../../../lib/qmtEnums";
import { Button } from "../../../ui/Button";
import { Select } from "../../../ui/Select";
import { SymbolLabel, SymbolText } from "../../../ui/SymbolLabel";
import { Tag } from "../../../ui/Tag";
import { useStrategies } from "../strategiesContext";

import type { StrategyTabContext } from "./tabs";
import { useAutoReload, useResource, type Resource } from "./useResource";

const ACTIVE_POLL_MS = 4_000;
const TODAY_POLL_MS = 10_000;
const PAGE_ROWS = 200;
const MAX_ACTIVE_ROWS = 500;

function Direction({ biz, side }: { biz?: string; side?: string }): ReactNode {
  const hit = enumZh(ORDER_BIZ, biz ?? side);
  return <span className={side === "BUY" ? "tone-up" : side === "SELL" ? "tone-down" : ""}>{hit.label}</span>;
}

function orderPrice(o: StrategyOrderView, dp: number): string {
  if (o.biz === "DIRECT_REPAY") return "-";
  if (o.price_type === "LIMIT") return fmtE4(o.price_e4, dp);
  const guard = o.protect_price_e4 ? `（保护价 ${fmtE4(o.protect_price_e4, dp)}）` : "";
  return `${enumZh(PRICE_TYPE, o.price_type).label}${guard}`;
}

function OrdersTable({ items, withDate }: { items: readonly StrategyOrderView[]; withDate: boolean }): ReactNode {
  const dp = inferE4Dp(items.map((o) => o.price_e4));
  return (
    <div className="b10-table-scroll">
      <table className="b10-table b10-table-sticky">
        <thead>
          <tr>
            <th>委托时间</th>
            <th>账户</th>
            <th className="sym-col">标的</th>
            <th>方向</th>
            <th className="b10-num">委托价（元）</th>
            <th className="b10-num">委托量（股）</th>
            <th className="b10-num">已成量（股）</th>
            <th>状态</th>
            <th>拒单原因</th>
          </tr>
        </thead>
        <tbody>
          {items.map((o) => {
            const state = enumZh(ORDER_STATE, o.state);
            return (
              <tr key={o.order_uid} title={`order_uid：${o.order_uid}，柜台委托号：${o.broker_order_id ?? "未返回"}`}>
                <td className="mono">{fmtEpochUs(o.created_us, withDate ? "datetime" : "time")}</td>
                <td className="mono">{o.account_id}</td>
                <td className="sym-col">{o.symbol ? <SymbolLabel symbol={o.symbol} /> : "-"}</td>
                <td>
                  <Direction biz={o.biz} side={o.side} />
                </td>
                <td className="b10-num mono">{orderPrice(o, dp)}</td>
                <td className="b10-num mono">
                  {o.amount_e4 != null ? `${fmtE4(o.amount_e4)} 元` : fmtInt(o.qty)}
                </td>
                <td className="b10-num mono">{fmtInt(o.filled_qty)}</td>
                <td>
                  <span className={`tone-${state.tone}`} title={o.state}>
                    {state.label}
                  </span>
                  {o.cancel_state !== "NONE" && o.cancel_state !== "DONE" && (
                    <div className="b10-hint">{enumZh(CANCEL_STATE, o.cancel_state).label}</div>
                  )}
                </td>
                <td className="sd-reason" title={o.reject_code}>
                  <SymbolText>{o.reject_msg ?? o.reject_code ?? ""}</SymbolText>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}

function TradesTable({ items }: { items: readonly StrategyTradeView[] }): ReactNode {
  const dp = inferE4Dp(items.map((t) => t.price_e4));
  return (
    <div className="b10-table-scroll">
      <table className="b10-table b10-table-sticky">
        <thead>
          <tr>
            <th>成交时间</th>
            <th>账户</th>
            <th className="sym-col">标的</th>
            <th>方向</th>
            <th className="b10-num">成交价（元）</th>
            <th className="b10-num">成交量（股）</th>
            <th className="b10-num">成交额（元）</th>
            <th className="b10-num" title="券商随成交回报的费用；券商没有返回时为「—」">
              费用（元）
            </th>
          </tr>
        </thead>
        <tbody>
          {items.map((t) => (
            <tr key={t.trade_uid} title={`order_uid：${t.order_uid ?? "-"}，成交编号：${t.broker_trade_id}`}>
              <td className="mono">{t.trade_time ? fmtTime6(t.trade_time) : fmtEpochUs(t.recv_us, "time")}</td>
              <td className="mono">{t.account_id}</td>
              <td className="sym-col">
                <SymbolLabel symbol={t.symbol} />
              </td>
              <td>
                <Direction biz={t.biz} side={t.side} />
              </td>
              <td className="b10-num mono">{fmtE4(t.price_e4, dp)}</td>
              <td className="b10-num mono">{fmtInt(t.qty)}</td>
              <td className="b10-num mono">{fmtE4(t.amount_e4)}</td>
              <td className="b10-num mono">{t.commission_e4 == null ? "—" : fmtE4(t.commission_e4)}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

/** 加载、出错和空列表的统一显示；更新失败时保留上次结果。 */
function PageBody<T>({
  res,
  empty,
  children,
}: {
  res: Resource<StrategyPageResp<T>>;
  empty: string;
  children: (items: T[]) => ReactNode;
}): ReactNode {
  const { data, error } = res;
  return (
    <>
      {error && (
        <div className="banner banner-warn">
          {data ? "更新失败，显示的是上次结果，将自动重试：" : "读取失败，将自动重试："}
          <SymbolText>{error}</SymbolText>
        </div>
      )}
      {!data && !error && <div className="muted">正在加载...</div>}
      {data && (data.items.length > 0 ? children(data.items) : <div className="muted">{empty}</div>)}
    </>
  );
}

function ActiveOrders({ s, accountId }: StrategyTabContext & { accountId: string }): ReactNode {
  const { safeMode, busySid, openConfirm } = useStrategies();
  const res = useResource(
    (signal) =>
      strategiesApi.orders(s.sid, { active_only: true, account_id: accountId, limit: MAX_ACTIVE_ROWS }, signal),
    "",
  );
  useAutoReload(res, ACTIVE_POLL_MS);
  const count = res.data?.items.length ?? 0;
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">当前活跃挂单{res.data && `（${count}${res.data.has_more ? "+" : ""}）`}</span>
        <span className="muted">含以前交易日未了结的委托</span>
        <span className="spacer" />
        <Button
          size="sm"
          variant="danger"
          disabled={safeMode || busySid !== null || count === 0}
          title={safeMode ? "安全模式下不能撤单" : "撤销该策略在全部账户的挂单，并暂停它的新委托"}
          onClick={() => openConfirm(s, "cancel_all")}
        >
          暂停并全部撤单
        </Button>
      </div>
      <div className="panel-body sd-stack">
        <PageBody res={res} empty="当前没有活跃挂单。">
          {(items) => <OrdersTable items={items} withDate />}
        </PageBody>
      </div>
    </div>
  );
}

function DayList<T>({
  title,
  empty,
  live,
  load,
  children,
}: {
  title: string;
  empty: string;
  /** 看今天时自动刷新 */
  live: boolean;
  load: (page: { limit: number; offset: number }, signal: AbortSignal) => Promise<StrategyPageResp<T>>;
  children: (items: T[]) => ReactNode;
}): ReactNode {
  const [offset, setOffset] = useState(0);
  const res = useResource((signal) => load({ limit: PAGE_ROWS, offset }, signal), String(offset));
  useAutoReload(res, live || res.error !== null ? TODAY_POLL_MS : null);
  const { data, loading } = res;
  const paged = data !== null && (data.offset > 0 || data.has_more);
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">{title}</span>
        {data?.trading_day && <span className="muted mono">{fmtDate8(data.trading_day)}</span>}
        <span className="spacer" />
        {paged && (
          <>
            <span className="muted">
              第 {data.offset + 1}–{data.offset + data.items.length} 笔
            </span>
            <Button size="sm" disabled={loading || offset === 0} onClick={() => setOffset(offset - PAGE_ROWS)}>
              较新
            </Button>
            <Button size="sm" disabled={loading || !data.has_more} onClick={() => setOffset(offset + PAGE_ROWS)}>
              较早
            </Button>
          </>
        )}
      </div>
      <div className="panel-body sd-stack">
        <PageBody res={res} empty={empty}>
          {children}
        </PageBody>
      </div>
    </div>
  );
}

export function OrdersTab({ s }: StrategyTabContext): ReactNode {
  const [accountId, setAccountId] = useState("");
  // 空串为今天，由网关按当前交易日判断，跨零点后不会停在昨天
  const [day, setDay] = useState("");
  const today = fmtEpochMs(Date.now(), "date");
  const query = { trading_day: day.replaceAll("-", ""), account_id: accountId };
  const scope = `${day}|${accountId}`;
  return (
    <>
      {s.allowed_accounts.length > 1 && (
        <div className="b10-toolbar">
          <Select
            ariaLabel="账户"
            value={accountId}
            onChange={setAccountId}
            options={[
              { value: "", label: "全部账户" },
              ...s.allowed_accounts.map((a) => ({ value: a, label: a })),
            ]}
          />
        </div>
      )}
      {/* key：换账户或日期时重新加载，旧条件下晚到的响应不会显示出来 */}
      <ActiveOrders key={accountId} s={s} accountId={accountId} />
      <div className="b10-toolbar">
        <label className="b10-check">
          <span>交易日</span>
          <input
            type="date"
            aria-label="交易日"
            max={today}
            value={day || today}
            onChange={(e) => setDay(e.target.value === today ? "" : e.target.value)}
          />
        </label>
        {day !== "" && (
          <>
            <Button size="sm" onClick={() => setDay("")}>
              回到今天
            </Button>
            <Tag>历史数据，不自动刷新</Tag>
          </>
        )}
      </div>
      <DayList
        key={`orders|${scope}`}
        title={day ? "当日委托" : "今日委托"}
        empty="这一天没有委托。"
        live={day === ""}
        load={(page, signal) => strategiesApi.orders(s.sid, { ...query, ...page }, signal)}
      >
        {(items) => <OrdersTable items={items} withDate={false} />}
      </DayList>
      <DayList
        key={`trades|${scope}`}
        title={day ? "当日成交" : "今日成交"}
        empty="这一天没有成交。"
        live={day === ""}
        load={(page, signal) => strategiesApi.trades(s.sid, { ...query, ...page }, signal)}
      >
        {(items) => <TradesTable items={items} />}
      </DayList>
    </>
  );
}
