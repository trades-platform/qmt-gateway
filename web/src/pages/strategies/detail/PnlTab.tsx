/* 收益：累计曲线与每日柱、分月汇总、本金进出和口径。 */

import { lazy, Suspense, useEffect, useMemo, useState, type ReactNode } from "react";
import { Link } from "react-router-dom";

import { strategiesApi, type PnlFlowView, type StrategyPnlDailyResp } from "../../../api/strategies";
import { fmtDate8, fmtE4, fmtInt, fmtSignedE4, inferE4Dp } from "../../../lib/format";
import { Button } from "../../../ui/Button";
import { Segmented, type SegmentedOption } from "../../../ui/Segmented";
import { Select } from "../../../ui/Select";
import { Spinner } from "../../../ui/Spinner";
import { SymbolLabel, SymbolText } from "../../../ui/SymbolLabel";
import { fmtPnlDay, pnlAmount, reasonText, untrackedText } from "../pnl";
import { useStrategies } from "../strategiesContext";

import {
  dailyPoints,
  missingText,
  monthlyPnl,
  partialMonthStart,
  rangeStart,
  sumPnl,
  type PnlPoint,
  type PnlRange,
} from "./pnlSeries";
import type { StrategyTabContext } from "./tabs";
import { useResource } from "./useResource";

const PnlChart = lazy(() => import("./PnlChart").then((m) => ({ default: m.PnlChart })));

const RANGES: readonly SegmentedOption<PnlRange>[] = [
  { value: "30d", label: "近 30 天" },
  { value: "90d", label: "近 90 天" },
  { value: "ytd", label: "今年以来" },
  { value: "all", label: "全部" },
];
const REFRESH_MS = 60_000;
const RETRY_MS = 10_000;

function Months({ resp, points }: { resp: StrategyPnlDailyResp; points: readonly PnlPoint[] }): ReactNode {
  const start = partialMonthStart(resp);
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">分月收益（元）</span>
      </div>
      <div className="panel-body">
        <table className="b10-table">
          <thead>
            <tr>
              <th>月份</th>
              <th className="b10-num">收益</th>
              <th className="b10-num">交易日数</th>
              <th>说明</th>
            </tr>
          </thead>
          <tbody>
            {monthlyPnl(points).map((m) => {
              const v = pnlAmount(m.pnl_e4);
              const notes = [
                start?.slice(0, 6) === m.month && `仅含 ${fmtPnlDay(start, null)} 起`,
                missingText(m),
                m.estimated && "含估算",
              ];
              return (
                <tr key={m.month}>
                  <td className="mono">{`${m.month.slice(0, 4)}-${m.month.slice(4)}`}</td>
                  <td className={`b10-num mono ${v.cls}`}>{v.text}</td>
                  <td className="b10-num mono">{m.days}</td>
                  <td className="muted">{notes.filter(Boolean).join(" · ")}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </div>
  );
}

function flowLabel(f: PnlFlowView): string {
  if (f.kind === "ADJUST") return "人工调整";
  return f.symbol !== null ? (f.qty >= 0 ? "持仓划入" : "持仓划出") : (f.cash_e4 ?? 0) >= 0 ? "资金划入" : "资金划出";
}

function Flows({ resp, showAccount }: { resp: StrategyPnlDailyResp; showAccount: boolean }): ReactNode {
  const priceDp = inferE4Dp(resp.flows.map((f) => f.price_e4));
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">本金进出（{resp.flows.length}）</span>
        {resp.flows_truncated && <span className="muted">只显示最近 {resp.flows.length} 笔</span>}
      </div>
      <div className="panel-body">
        <div className="b10-hint">不计入收益。持仓按划转当时的市价计入本金；标「估算」的按当日收盘价计。</div>
        {resp.flows.length === 0 ? (
          <div className="muted">所选范围内没有本金进出。</div>
        ) : (
          <div className="b10-table-scroll">
            <table className="b10-table b10-table-sticky">
              <thead>
                <tr>
                  <th>日期</th>
                  {showAccount && <th>账户</th>}
                  <th>类型</th>
                  <th className="sym-col">标的</th>
                  <th className="b10-num">数量</th>
                  <th className="b10-num">计价（元）</th>
                  <th className="b10-num">金额（元）</th>
                  <th>备注</th>
                </tr>
              </thead>
              <tbody>
                {resp.flows.map((f) => (
                  <tr key={f.jid} title={f.request_id ? `request_id：${f.request_id}` : undefined}>
                    <td className="mono">{fmtDate8(f.trading_day)}</td>
                    {showAccount && <td className="mono">{f.account_id}</td>}
                    <td>{flowLabel(f)}</td>
                    <td className="sym-col">{f.symbol !== null ? <SymbolLabel symbol={f.symbol} /> : "-"}</td>
                    <td className="b10-num mono">{f.symbol !== null ? fmtInt(f.qty) : "-"}</td>
                    <td className="b10-num mono">{f.price_e4 !== null ? fmtE4(f.price_e4, priceDp) : "-"}</td>
                    <td className="b10-num mono">
                      {f.amount_e4 !== null ? fmtSignedE4(f.amount_e4) : <span className="muted">待补价格</span>}
                    </td>
                    <td className="muted">{[f.estimated && "估算", f.note].filter(Boolean).join(" · ")}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}

function Warnings({ resp }: { resp: StrategyPnlDailyResp }): ReactNode {
  const it = resp.summary;
  return (
    <>
      {it.ex_rights_symbols.length > 0 && (
        <div className="banner banner-warn">
          <strong>疑似除权未录入：</strong>
          <SymbolText>{it.ex_rights_symbols.join("、")}</SymbolText>。录入公司行为前，今日收益可能不准。
        </div>
      )}
      {(it.status === "partial" || it.status === "unavailable") && (
        <div className="banner banner-warn">
          <strong>部分收益暂时算不出：</strong>
          <SymbolText>{reasonText(it)}</SymbolText>
        </div>
      )}
      {it.since_limited.includes("total") && it.since_day && (
        <div className="b10-hint">更早的持仓缺少收盘价，累计收益从 {fmtDate8(it.since_day)} 起算。</div>
      )}
    </>
  );
}

function PnlContent({ resp }: { resp: StrategyPnlDailyResp }): ReactNode {
  const points = useMemo(() => dailyPoints(resp), [resp]);
  const untracked = untrackedText(resp.summary);
  if (untracked) {
    return (
      <div className="panel">
        <div className="panel-body sd-pad">
          {untracked.long} {resp.summary.reasons.includes("not_shared") && <Link to="/allocations">前往分账页</Link>}
        </div>
      </div>
    );
  }
  if (resp.summary.since_day === null) {
    return (
      <div className="panel">
        <div className="panel-body sd-pad muted">还没有分账流水，划入资金或持仓后开始统计。</div>
      </div>
    );
  }
  const total = sumPnl(points);
  const v = pnlAmount(total.pnl_e4);
  const drawable = points.filter((p) => p.cum_e4 !== null).length >= 2;
  return (
    <>
      <Warnings resp={resp} />
      <div className="panel">
        <div className="panel-head pnl-head">
          <span className="title">累计收益（元）</span>
          <span>
            区间收益 <strong className={`mono ${v.cls}`}>{v.text}</strong>
            {total.missing > 0 && `（${missingText(total)}）`}
          </span>
          {resp.rows_truncated && <span className="muted">只显示最近 {resp.rows.length} 个交易日</span>}
        </div>
        <div className="panel-body">
          {drawable ? (
            <Suspense fallback={<div className="pnl-chart muted">图表加载中...</div>}>
              <PnlChart points={points} />
            </Suspense>
          ) : (
            <div className="muted">
              {total.missing > 0
                ? "所选范围内的历史数据还不完整，补齐后显示曲线。"
                : "所选范围内不足两个交易日，暂时画不出曲线。"}
            </div>
          )}
        </div>
      </div>
      {points.length > 0 && <Months resp={resp} points={points} />}
      <Flows resp={resp} showAccount={resp.summary.accounts.length > 1} />
      <div className="panel">
        <div className="panel-head">
          <span className="title">口径说明</span>
        </div>
        <div className="panel-body">
          <ul className="b10-list">
            {resp.notes.map((n) => (
              <li key={n.code}>{n.text}</li>
            ))}
          </ul>
        </div>
      </div>
    </>
  );
}

function PnlBody({ sid, range, accountId }: { sid: string; range: PnlRange; accountId: string }): ReactNode {
  const { data, error, loading, reload } = useResource(
    (signal) =>
      strategiesApi.pnlDaily(sid, { from: rangeStart(range, Date.now()), account_id: accountId || undefined }, signal),
    "",
  );
  const every = data ? REFRESH_MS : RETRY_MS;
  useEffect(() => {
    const t = window.setInterval(() => {
      if (!document.hidden) reload();
    }, every);
    return () => window.clearInterval(t);
  }, [every, reload]);
  return (
    <>
      {error && (
        <div className="banner banner-warn">
          {data ? "收益更新失败，显示的是上次结果，将自动重试：" : "收益加载失败，将自动重试："}
          <SymbolText>{error}</SymbolText>{" "}
          <Button size="sm" disabled={loading} onClick={reload}>
            重试
          </Button>
        </div>
      )}
      {data && <PnlContent resp={data} />}
      {!data && !error && (
        <div className="muted">
          <Spinner /> 正在加载收益...
        </div>
      )}
    </>
  );
}

export function PnlTab({ s }: StrategyTabContext): ReactNode {
  const { pnl } = useStrategies();
  const [range, setRange] = useState<PnlRange>("90d");
  const [accountId, setAccountId] = useState("");
  const accounts = pnl.data?.items.find((it) => it.sid === s.sid)?.accounts.map((a) => a.account_id) ?? [];
  return (
    <>
      <div className="b10-toolbar">
        <Segmented options={RANGES} value={range} onChange={setRange} ariaLabel="时间范围" />
        {(accounts.length > 1 || accountId !== "") && (
          <Select
            ariaLabel="账户"
            value={accountId}
            onChange={setAccountId}
            options={[
              { value: "", label: "全部账户" },
              ...[...new Set([...accounts, accountId])].filter(Boolean).map((a) => ({ value: a, label: a })),
            ]}
          />
        )}
      </div>
      {/* key：换条件时重新加载，不把旧范围的数据显示在新条件下 */}
      <PnlBody key={`${range}|${accountId}`} sid={s.sid} range={range} accountId={accountId} />
    </>
  );
}
