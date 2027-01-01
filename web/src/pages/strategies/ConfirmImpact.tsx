/* 保存或回滚需要确认时，列出将遗留的持仓与委托，并要求输入策略 ID。 */

import type { ReactNode } from "react";

import type { ConfigConfirmRequired } from "../../api/strategies";
import { fmtInt } from "../../lib/format";
import { SymbolLabel, SymbolText } from "../../ui/SymbolLabel";

const FIELD_LABELS: Readonly<Record<string, string>> = {
  allowed_accounts: "授权账户",
  can_trade: "交易权限",
  mode: "运行模式",
  kind: "托管方式",
  entry: "策略入口",
};

export function ConfirmImpact({
  sid,
  impact,
  value,
  onChange,
}: {
  sid: string;
  impact: ConfigConfirmRequired | null;
  value: string;
  onChange: (next: string) => void;
}): ReactNode {
  return (
    <div className="b10-field" data-invalid={(impact !== null && value.trim() !== sid) || undefined}>
      {impact && <ImpactDetail impact={impact} />}
      <label className="b10-field">
        <span>
          {impact
            ? `仍要继续，请输入策略 ID：${sid}`
            : `修改账户、交易权限、模式、托管方式、策略入口，或移除代码时，请输入策略 ID 确认：${sid}`}
        </span>
        <input type="text" placeholder={sid} value={value} onChange={(e) => onChange(e.target.value)} />
      </label>
    </div>
  );
}

function ImpactDetail({ impact }: { impact: ConfigConfirmRequired }): ReactNode {
  const { changed, removed, added, positions, positions_unavailable: unavailable, open_orders: orders } = impact;
  return (
    <div className="banner banner-warn" role="alert">
      {changed.length > 0 && <div>将修改：{changed.map((k) => FIELD_LABELS[k] ?? k).join("、")}</div>}
      {removed.length > 0 && (
        <div>
          将移除代码{" "}
          <span className="mono">
            <SymbolText>{removed.join("、")}</SymbolText>
          </span>
          {added.length > 0 && (
            <>
              ，新增{" "}
              <span className="mono">
                <SymbolText>{added.join("、")}</SymbolText>
              </span>
            </>
          )}
        </div>
      )}
      {(positions.length > 0 || orders.length > 0) && (
        <ul className="b10-list">
          {positions.map((p) => (
            <li key={`p-${p.account_id}-${p.symbol}`}>
              {p.scope === "strategy" ? "策略仍持有" : "账户持有（无法区分是否属于本策略）"}{" "}
              <span className="mono">
                <SymbolLabel symbol={p.symbol} /> {fmtInt(p.total_qty)} 股 · {p.account_id}
              </span>
            </li>
          ))}
          {orders.map((o) => (
            <li key={`o-${o.account_id}-${o.symbol}`}>
              未完成委托{" "}
              <span className="mono">
                <SymbolLabel symbol={o.symbol} /> {fmtInt(o.count)} 笔 · {o.account_id}
              </span>
              {o.without_broker_id > 0 && `，其中 ${o.without_broker_id} 笔还没有券商委托号，启动时不会自动撤销`}
            </li>
          ))}
        </ul>
      )}
      {positions.length === 0 && orders.length === 0 && unavailable.length === 0 && <div>没有遗留持仓或未完成委托。</div>}
      {unavailable.length > 0 && <div>账户 {unavailable.join("、")} 暂无持仓数据，请自行核对。</div>}
      {removed.length > 0 && (
        <div>移除后策略不再管理这些代码，已保存的策略状态也可能不适用于新代码。建议为新代码新建策略。</div>
      )}
    </div>
  );
}
