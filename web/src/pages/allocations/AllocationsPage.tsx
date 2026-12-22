/* 共享账户分账页面（alloc §8.1–§8.2, B10）。 */

import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";

import { allocationsApi, type AccountAllocationsResp, type AllocFreezeView } from "../../api/allocations";
import { strategiesApi, type FeeScheduleView } from "../../api/strategies";
import { fmtE4, fmtInt } from "../../lib/format";
import { useShell } from "../../shell/context";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";

import { formatStrategyError } from "../strategies/helpers";
import { AllocActionDialog, type AllocDialogKind } from "./AllocationDialogs";

export interface AllocationsViewProps {
  accounts: string[];
  selectedAcc: string;
  onSelectAcc: (acc: string) => void;
  data: AccountAllocationsResp | null;
  feeSchedules: FeeScheduleView[];
  safeMode: boolean;
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
  onOpenAction: (kind: AllocDialogKind, preset?: { sid?: string; symbol?: string; reason?: AllocFreezeView["reason"] }) => void;
}

export function AllocationsView({
  accounts,
  selectedAcc,
  onSelectAcc,
  data,
  feeSchedules,
  safeMode,
  loading,
  error,
  onRefresh,
  onOpenAction,
}: AllocationsViewProps): ReactNode {
  return (
    <div className="b10-page">
      <div className="b10-toolbar">
        <h2 className="b10-title">共享账户分账</h2>
        <select aria-label="选择账户" value={selectedAcc} onChange={(e) => onSelectAcc(e.target.value)}>
          {accounts.map((a) => (
            <option key={a} value={a}>
              {a}
            </option>
          ))}
        </select>
        {data && (
          <>
            <Tag tone={data.state === "ACTIVE" ? "ok" : data.state === "DISABLED" ? "default" : "warn"}>
              {data.state}
            </Tag>
            {data.account_day && <span className="muted mono">账日 {data.account_day}</span>}
            {data.fee_ver !== undefined && <span className="muted mono">费率 v{data.fee_ver}</span>}
            {data.members_version !== undefined && <span className="muted mono">成员 v{data.members_version}</span>}
          </>
        )}
        <span className="spacer" />
        <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("fee_schedule")}>
          + 费率模板 ({feeSchedules.length})
        </Button>
        <Button size="sm" disabled={safeMode || !selectedAcc} onClick={() => onOpenAction("reconcile")}>
          全量对账
        </Button>
        <Button size="sm" onClick={onRefresh} disabled={loading}>
          {loading ? <Spinner /> : "刷新"}
        </Button>
      </div>

      {safeMode && <div className="banner banner-danger">当前处于 SAFE_MODE，分账写操作已禁用。</div>}
      {error && <div className="banner banner-danger">{error}</div>}

      {data && (
        <div className="b10-actions">
          {data.state === "DISABLED" && (
            <Button size="sm" variant="primary" disabled={safeMode} onClick={() => onOpenAction("enable")}>
              启用共享分账
            </Button>
          )}
          {data.state === "ENABLING" && (
            <Button size="sm" variant="danger" disabled={safeMode} onClick={() => onOpenAction("cancel_enable")}>
              取消启用过渡
            </Button>
          )}
          {data.enabled && (
            <>
              <Button size="sm" variant="primary" disabled={safeMode} onClick={() => onOpenAction("transfer")}>
                资金/持仓划拨
              </Button>
              <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("adjust")}>
                人工调整 (ADJUST)
              </Button>
              <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("corp_action")}>
                公司行为
              </Button>
              <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("settle_order")}>
                未决核销
              </Button>
              <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("add_owner")}>
                + 添加成员
              </Button>
              <Button size="sm" variant="danger" disabled={safeMode} onClick={() => onOpenAction("disable")}>
                停用共享分账
              </Button>
            </>
          )}
        </div>
      )}

      {/* 隔离负账缺口区（严禁抵消正向认领！） */}
      {data && data.deficits.length > 0 && (
        <div className="banner banner-danger">
          <strong>负账缺口（独立隔离，不抵消正向认领）：</strong>
          <ul className="b10-list">
            {data.deficits.map((d, i) => (
              <li key={i} className="mono">
                {d.owner} · {d.kind === "cash" ? `现金缺口 ${fmtE4(d.value ?? 0)}` : `${d.symbol} total=${fmtInt(d.total_qty)} sellable=${fmtInt(d.sellable_qty)}`}
              </li>
            ))}
          </ul>
        </div>
      )}

      {/* 冻结清单与按原因显式解冻 */}
      {data && data.freezes.length > 0 && (
        <div className="panel">
          <div className="panel-head">
            <span className="title">分账冻结清单 ({data.freezes.length}) — 仅支持按原因显式解冻</span>
          </div>
          <div className="panel-body">
            <table className="b10-table">
              <thead>
                <tr>
                  <th>标的</th>
                  <th>冻结原因</th>
                  <th>方向</th>
                  <th>操作</th>
                </tr>
              </thead>
              <tbody>
                {data.freezes.map((f, i) => (
                  <tr key={`${f.symbol}-${f.reason}-${i}`}>
                    <td className="mono">{f.symbol}</td>
                    <td>
                      <Tag tone="danger">{f.reason}</Tag>
                    </td>
                    <td className="mono">{f.side}</td>
                    <td>
                      <Button
                        size="sm"
                        disabled={safeMode}
                        onClick={() => onOpenAction("unfreeze", { symbol: f.symbol, reason: f.reason })}
                      >
                        解冻 ({f.reason})
                      </Button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* 成员资金、持仓与浮盈表 */}
      {data && (
        <div className="panel">
          <div className="panel-head">
            <span className="title">共享成员台账 ({data.owners.length})</span>
          </div>
          <div className="panel-body">
            <table className="b10-table">
              <thead>
                <tr>
                  <th>成员</th>
                  <th>状态</th>
                  <th>资金 (总额 / 占用 / 可用)</th>
                  <th>浮盈 (QuoteHub)</th>
                  <th>持仓明细 (total / sellable / today_buy / reserved / cost / 浮盈)</th>
                  <th>成员管理</th>
                </tr>
              </thead>
              <tbody>
                {data.owners.map((o) => (
                  <tr key={o.owner}>
                    <td className="mono">
                      <strong>{o.owner}</strong>
                    </td>
                    <td>
                      <Tag tone={o.state === "ACTIVE" ? "ok" : "unknown"}>{o.state}</Tag>
                      {o.trade_suspended && <Tag tone="warn">suspended</Tag>}
                    </td>
                    <td className="mono">
                      {fmtE4(o.cash_e4)} / {fmtE4(o.reserved_cash_e4)} / <strong>{fmtE4(o.free_cash_e4)}</strong>
                    </td>
                    <td className="mono">
                      {fmtE4(o.unrealized_pnl_e4)}{" "}
                      {o.pnl_stale && <Tag tone="warn">stale</Tag>}
                    </td>
                    <td className="mono">
                      {o.positions.length === 0 ? (
                        <span className="muted">无持仓</span>
                      ) : (
                        o.positions.map((p) => {
                          const todayBuy = Math.max(0, p.total_qty - p.sellable_qty);
                          return (
                            <div key={p.symbol}>
                              {p.symbol}: {fmtInt(p.total_qty)} / {fmtInt(p.sellable_qty)} / +{fmtInt(todayBuy)} /{" "}
                              {fmtInt(p.reserved_sell_qty)} / 成本 {fmtE4(p.cost_e4)} / 浮盈 {fmtE4(p.unrealized_pnl_e4)}{" "}
                              {p.pnl_stale && <Tag tone="warn">stale</Tag>}
                            </div>
                          );
                        })
                      )}
                    </td>
                    <td>
                      <div className="b10-actions">
                        {o.state === "ACTIVE" ? (
                          <Button
                            size="sm"
                            disabled={safeMode}
                            onClick={() => onOpenAction("retire_owner", { sid: o.owner })}
                          >
                            退役
                          </Button>
                        ) : (
                          <Button
                            size="sm"
                            disabled={safeMode}
                            onClick={() => onOpenAction("reactivate_owner", { sid: o.owner })}
                          >
                            激活
                          </Button>
                        )}
                      </div>
                    </td>
                  </tr>
                ))}
                {data.owners.length === 0 && (
                  <tr>
                    <td colSpan={6} className="muted">
                      暂无共享成员
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* 推导出的 UNASSIGNED 公共池 */}
      {data && data.unassigned && (
        <div className="panel">
          <div className="panel-head">
            <span className="title">UNASSIGNED 未分配公共池（实时推导，不落库）</span>
          </div>
          <div className="panel-body mono">
            <div>
              可划拨未分配资金：<strong>{fmtE4(data.unassigned.cash_e4)}</strong>
            </div>
            {data.unassigned.positions.length > 0 && (
              <div className="b10-unassigned-pos">
                {data.unassigned.positions.map((p) => (
                  <div key={p.symbol}>
                    {p.symbol}: total={fmtInt(p.total_qty)} · sellable={fmtInt(p.sellable_qty)} · locked={fmtInt(p.locked_qty)}
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      )}
    </div>
  );
}

export function AllocationsPage(): ReactNode {
  const { accounts, accountId, health } = useShell();
  const safeMode = Boolean(health?.safe_mode);
  const stockAccounts = accounts.map((a) => a.account_id);
  const [selectedAcc, setSelectedAcc] = useState<string>(accountId ?? stockAccounts[0] ?? "");
  const [data, setData] = useState<AccountAllocationsResp | null>(null);
  const [feeSchedules, setFeeSchedules] = useState<FeeScheduleView[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [dialog, setDialog] = useState<{
    kind: AllocDialogKind;
    preset?: { sid?: string; symbol?: string; reason?: AllocFreezeView["reason"] };
  } | null>(null);

  const abortRef = useRef<AbortController | null>(null);
  const reqSeqRef = useRef(0);

  useEffect(() => {
    if (!selectedAcc && stockAccounts.length > 0) {
      setSelectedAcc(stockAccounts[0]!);
    }
  }, [selectedAcc, stockAccounts]);

  const refresh = useCallback(
    async (accOverride?: string) => {
      const targetAcc = accOverride ?? selectedAcc;
      if (!targetAcc) return;
      abortRef.current?.abort();
      const ac = new AbortController();
      abortRef.current = ac;
      const mySeq = ++reqSeqRef.current;
      setLoading(true);
      setError(null);
      try {
        const [allocRes, feeRes] = await Promise.all([
          allocationsApi.get(targetAcc, ac.signal),
          strategiesApi.listFeeSchedules(ac.signal),
        ]);
        if (ac.signal.aborted || reqSeqRef.current !== mySeq) return;
        setData(allocRes);
        setFeeSchedules(feeRes.items);
      } catch (err) {
        if (ac.signal.aborted || reqSeqRef.current !== mySeq) return;
        setData(null);
        setError(formatStrategyError(err));
      } finally {
        if (reqSeqRef.current === mySeq) {
          setLoading(false);
        }
      }
    },
    [selectedAcc],
  );

  // N4: clear previous account's data immediately on account switch & abort stale requests!
  const handleSelectAcc = useCallback((nextAcc: string) => {
    abortRef.current?.abort();
    setData(null);
    setError(null);
    setDialog(null);
    setSelectedAcc(nextAcc);
  }, []);

  useEffect(() => {
    void refresh(selectedAcc);
    return () => {
      abortRef.current?.abort();
    };
  }, [selectedAcc, refresh]);

  return (
    <>
      <AllocationsView
        accounts={stockAccounts}
        selectedAcc={selectedAcc}
        onSelectAcc={handleSelectAcc}
        data={data}
        feeSchedules={feeSchedules}
        safeMode={safeMode}
        loading={loading}
        error={error}
        onRefresh={() => void refresh()}
        onOpenAction={(kind, preset) => setDialog({ kind, preset })}
      />
      {dialog && selectedAcc && (
        <AllocActionDialog
          accountId={selectedAcc}
          kind={dialog.kind}
          alloc={data}
          feeSchedules={feeSchedules}
          preset={dialog.preset}
          onClose={() => setDialog(null)}
          onDone={() => void refresh()}
        />
      )}
    </>
  );
}
