/* 收益：历史回看，加上逐笔的本金进出。 */

import type { ReactNode } from "react";

import { strategiesApi, type PnlFlowView, type StrategyPnlDailyResp } from "../../../api/strategies";
import { fmtDate8, fmtE4, fmtInt, fmtSignedE4, inferE4Dp } from "../../../lib/format";
import { Button } from "../../../ui/Button";
import { SymbolLabel, SymbolText } from "../../../ui/SymbolLabel";
import { formatStrategyLabel } from "../helpers";
import { flagsOf } from "../perf";
import { ReturnsReview, useReturnsParams } from "../returns/ReturnsReview";
import { auditFrom } from "../returns/returnsSeries";
import { useStrategies } from "../strategiesContext";

import type { StrategyTabContext } from "./tabs";
import { useAutoReload, useResource } from "./useResource";

const REFRESH_MS = 60_000;
const RETRY_MS = 10_000;

function flowLabel(f: PnlFlowView): string {
  if (f.kind === "ADJUST") return "人工调整";
  return f.symbol !== null ? (f.qty >= 0 ? "持仓划入" : "持仓划出") : (f.cash_e4 ?? 0) >= 0 ? "资金划入" : "资金划出";
}

function Flows({ resp, allBases }: { resp: StrategyPnlDailyResp; allBases: boolean }): ReactNode {
  const showAccount = resp.summary.accounts.length > 1;
  const priceDp = inferE4Dp(resp.flows.map((f) => f.price_e4));
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">本金进出（{resp.flows.length}）</span>
        {allBases && <span className="muted">全部口径</span>}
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
        {resp.notes.length > 0 && (
          <ul className="b10-list muted">
            {resp.notes.map((n) => (
              <li key={n.code}>{n.text}</li>
            ))}
          </ul>
        )}
      </div>
    </div>
  );
}

/** 回看接口只有每期汇总，逐笔进出另取；单独加载，失败只影响这一块。 */
function Audit({
  sid,
  from,
  to,
  account,
  allBases,
}: {
  sid: string;
  from: string;
  to: string | undefined;
  account: string | null;
  allBases: boolean;
}): ReactNode {
  const res = useResource(
    (signal) => strategiesApi.pnlDaily(sid, { from, to, account_id: account ?? undefined }, signal),
    from,
  );
  const { data, error, loading, reload } = res;
  useAutoReload(res, data ? REFRESH_MS : RETRY_MS);
  // 不统计或从未注资的策略，回看部分已经说明
  const shown = data !== null && data.summary.status !== "not_tracked" && data.summary.since_day !== null;
  return (
    <>
      {error !== null && (
        <div className="banner banner-warn">
          本金进出{data ? "更新失败，显示的是上次结果" : "加载失败"}，将自动重试：<SymbolText>{error}</SymbolText>{" "}
          <Button size="sm" disabled={loading} onClick={reload}>
            重试
          </Button>
        </div>
      )}
      {shown && <Flows resp={data} allBases={allBases} />}
    </>
  );
}

export function PnlTab({ s }: StrategyTabContext): ReactNode {
  const { perf } = useStrategies();
  const { params } = useReturnsParams();
  const { drill, account, basis, period, range } = params;
  const today = perf.data?.today ?? null;
  const it = perf.data?.items.find((x) => x.sid === s.sid);
  const exRights = it?.pnl.ex_rights_symbols ?? [];
  return (
    <>
      {exRights.length > 0 && (
        <div className="banner banner-warn">
          <strong>疑似除权未录入：</strong>
          <SymbolText>{exRights.join("、")}</SymbolText>。录入公司行为前，今日收益可能不准。
        </div>
      )}
      <ReturnsReview
        target={{ sid: s.sid }}
        today={today}
        knownMixed={it?.perf.basis === "mixed"}
        accounts={it?.pnl.accounts.map((a) => a.account_id)}
        legacy={it !== undefined && flagsOf(it.perf).has("legacy_ledger")}
        nameOf={(sid) => formatStrategyLabel(sid, s.display_name)}
      />
      {/* key：换条件时重新加载，不把旧范围的数据显示在新条件下 */}
      <Audit
        key={JSON.stringify([drill, period === "day" && range, account])}
        sid={s.sid}
        from={auditFrom(params, today)}
        to={drill?.to}
        account={account}
        allBases={basis === "cash" || basis === "credit_limit"}
      />
    </>
  );
}
