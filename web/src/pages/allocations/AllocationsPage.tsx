/* 共享账户分账页面（alloc §8.1–§8.2, B10）。 */

import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";

import { allocationsApi, type AccountAllocationsResp, type AllocFreezeView } from "../../api/allocations";
import { strategiesApi, type FeeScheduleView } from "../../api/strategies";
import { fmtE4, fmtInt, inferE4Dp } from "../../lib/format";
import { useShell } from "../../shell/context";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";

import { formatStrategyError, formatStrategyLabel } from "../strategies/helpers";
import { AllocActionDialog, type AllocDialogKind } from "./AllocationDialogs";
import {
  bpToPctLabel,
  computePositionMarketValueE4,
  creditBizLabel,
  creditBlockReasonLabel,
  creditContractStateLabel,
  creditFlowModeLabel,
  creditStageLabel,
  fmtE4OrPending,
  formatEpochUs,
  maintRatioLabel,
  maintRatioTone,
  resolveCreditThresholds,
  summarizeUnassignedPositions,
  sumPositiveOwnerCashE4,
} from "./helpers";

export interface AllocActionPreset {
  sid?: string;
  symbol?: string;
  reason?: AllocFreezeView["reason"];
  creditReason?: string;
  creditScopeKey?: string;
  orderUid?: number;
}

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
  onOpenAction: (kind: AllocDialogKind, preset?: AllocActionPreset) => void;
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
  const activeOwners = data ? data.owners.filter((o) => o.state === "ACTIVE") : [];
  const ownerNameBySid = new Map((data?.owners ?? []).map((o) => [o.owner, o.display_name ?? null]));
  const credit = data?.credit ?? null;
  const isCreditAcc = data !== null && data.account_type === "CREDIT";
  const isNonStock = data !== null && data.account_type !== undefined && data.account_type !== "STOCK";
  const creditThresholds = credit ? resolveCreditThresholds(credit, data?.config ?? null) : null;
  const unsettledCreditOrders = credit?.unsettled_orders ?? [];
  const showTestModeBanner = Boolean(credit && (credit.has_test_evidence || credit.test_mode));
  const positiveClaimsCashE4 = data ? sumPositiveOwnerCashE4(data.owners) : 0;
  const unassignedPos = data?.unassigned?.positions ?? [];
  const unassignedPosSummary = summarizeUnassignedPositions(unassignedPos);
  const unassignedPxDp = inferE4Dp(
    unassignedPos.map((p) => p.last_px_e4),
    2,
  );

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
          {data.state === "DISABLED" && !isNonStock && (
            <Button size="sm" variant="primary" disabled={safeMode} onClick={() => onOpenAction("enable")}>
              启用共享分账
            </Button>
          )}
          {data.state === "DISABLED" && isCreditAcc && (
            <Button size="sm" variant="primary" disabled={safeMode} onClick={() => onOpenAction("credit_enable")}>
              启用两融共享分账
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
              <Button
                size="sm"
                disabled={safeMode || activeOwners.length === 0}
                onClick={() => onOpenAction("batch_target")}
              >
                批量设置目标金额
              </Button>
              <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("adjust")}>
                人工调整 (ADJUST)
              </Button>
              <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("corp_action")}>
                公司行为
              </Button>
              {credit ? (
                <>
                  <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("credit_caps")}>
                    更新能力证据
                  </Button>
                  <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("credit_debt_owner")}>
                    切换债务主
                  </Button>
                  <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("credit_fact")}>
                    补录信用事实
                  </Button>
                  <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("credit_settle_order")}>
                    信用单核销
                  </Button>
                </>
              ) : (
                <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("settle_order")}>
                  未决核销
                </Button>
              )}
              <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("add_owner")}>
                + 添加成员
              </Button>
              <Button
                size="sm"
                variant="danger"
                disabled={safeMode}
                onClick={() => onOpenAction(credit ? "credit_disable" : "disable")}
              >
                {credit ? "停用两融共享" : "停用共享分账"}
              </Button>
            </>
          )}
        </div>
      )}

      {data && data.state === "DISABLED" && isNonStock && !isCreditAcc && (
        <div className="banner banner-warn">
          当前账户类型为 {data.account_type}，暂不支持在页面启用共享分账。
        </div>
      )}

      {/* 两融共享概览与阻断清单（仅 CREDIT 账户显示，STOCK 保持 100% 不变） */}
      {data && credit && creditThresholds && (
        <>
          {showTestModeBanner && (
            <div className="banner banner-danger">
              <strong>受限测试凭证模式生效中（TEST）：</strong>
              测试项：{(credit.test_evidence_fields ?? []).join(", ") || "存在测试假设"}；
              最大融资额度 {fmtE4OrPending(credit.test_mode?.max_fin_limit_e4)} 元 · 单笔上限{" "}
              {fmtE4OrPending(credit.test_mode?.max_order_notional_e4)} 元 · 到期时间{" "}
              {formatEpochUs(credit.test_mode?.expires_us)}（到期自动阻断，请尽快补齐券商核验凭证）。
            </div>
          )}

          <div className="panel">
            <div className="panel-head">
              <span className="title">两融融资共享概览</span>
              <Tag tone={creditStageLabel(credit.stage, credit.ready).tone}>
                {creditStageLabel(credit.stage, credit.ready).label}
              </Tag>
            </div>
            <div className="panel-body">
              <div className="b10-alloc-tiles">
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">券商当前可融（元）</span>
                  <strong className="b10-alloc-tile-val mono">
                    {fmtE4OrPending(credit.account.fin_quota_available_e4)}
                  </strong>
                  <span className="b10-alloc-tile-sub">未分配融资额度 {fmtE4OrPending(credit.unassigned.u_limit_e4)}</span>
                </div>
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">可用保证金（元）</span>
                  <strong className="b10-alloc-tile-val mono">
                    {fmtE4OrPending(credit.account.available_margin_e4)}
                  </strong>
                  <span className="b10-alloc-tile-sub">
                    能力版本 v{credit.caps_version} · 流水模式 {creditFlowModeLabel(credit.flow_mode)}
                  </span>
                </div>
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">账户维持担保比例</span>
                  <strong className="b10-alloc-tile-val mono">
                    {bpToPctLabel(credit.account.maintenance_ratio_bp)}
                  </strong>
                  <span className="b10-alloc-tile-sub">
                    <Tag
                      tone={maintRatioTone(
                        credit.account.maintenance_ratio_bp,
                        creditThresholds.block_bp,
                        creditThresholds.warn_bp,
                      )}
                    >
                      {maintRatioLabel(credit.account.maintenance_ratio_bp, creditThresholds)}
                    </Tag>{" "}
                    <span className="muted mono">
                      （紧 {bpToPctLabel(creditThresholds.emergency_bp)} / 阻 {bpToPctLabel(creditThresholds.block_bp)} / 警{" "}
                      {bpToPctLabel(creditThresholds.warn_bp)}）
                    </span>
                  </span>
                </div>
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">风险版本 / 单飞锁 / 融资债务主</span>
                  <strong className="b10-alloc-tile-val mono">
                    风险版本 v{credit.risk_rev} ·{" "}
                    {credit.lock === null
                      ? "锁空闲"
                      : credit.lock.kind === "ORDER"
                        ? `订单锁 #${credit.lock.holder_order_uid ?? "-"}`
                        : "管理锁"}
                  </strong>
                  <span className="b10-alloc-tile-sub mono">
                    融资债务主：
                    {credit.debt_owner
                      ? formatStrategyLabel(credit.debt_owner, ownerNameBySid.get(credit.debt_owner))
                      : "未指定"}
                  </span>
                </div>
              </div>
              <div className="b10-hint mono">
                快照键：{credit.snapshot_key ?? "待核实"} · 流水水位截止：{formatEpochUs(credit.flow_wm?.cutoff_us)}
              </div>
            </div>
          </div>

          {credit.blocks.length > 0 && (
            <div className="panel">
              <div className="panel-head">
                <span className="title">两融阻断清单 ({credit.blocks.length}) — 按原因显式 CAS 解除</span>
              </div>
              <div className="panel-body">
                <table className="b10-table">
                  <thead>
                    <tr>
                      <th>阻断原因</th>
                      <th>严重级</th>
                      <th>作用范围</th>
                      <th>受限业务</th>
                      <th>操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {credit.blocks.map((b, i) => (
                      <tr key={`${b.reason}-${b.scope_key}-${i}`}>
                        <td>
                          <Tag tone={b.severity === "MANUAL" ? "danger" : "warn"}>
                            {creditBlockReasonLabel(b.reason)}
                          </Tag>
                        </td>
                        <td>{b.severity === "MANUAL" ? "人工解除" : "暂态阻断"}</td>
                        <td className="mono">{b.scope_key === "*" ? "全账户 (*)" : b.scope_key}</td>
                        <td className="mono">{b.blocked_ops.join(", ")}</td>
                        <td>
                          <Button
                            size="sm"
                            disabled={safeMode}
                            onClick={() =>
                              onOpenAction("credit_unblock", {
                                creditReason: b.reason,
                                creditScopeKey: b.scope_key,
                              })
                            }
                          >
                            解除阻断
                          </Button>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}
        </>
      )}

      {/* 隔离负账缺口区（严禁抵消正向认领！） */}
      {data && data.deficits.length > 0 && (
        <div className="banner banner-danger">
          <strong>负账缺口（独立隔离，不抵消正向认领）：</strong>
          <ul className="b10-list">
            {data.deficits.map((d, i) => (
              <li key={i} className="mono">
                {formatStrategyLabel(d.owner, ownerNameBySid.get(d.owner))} ·{" "}
                {d.kind === "cash"
                  ? `现金缺口 ${fmtE4(d.value ?? 0)}`
                  : `${d.symbol} total=${fmtInt(d.total_qty)} sellable=${fmtInt(d.sellable_qty)}`}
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

      {/* 推导出的未归属余量（置顶展示，快照缺失时显式告警） */}
      {data && data.unassigned && (
        <div className="panel">
          <div className="panel-head">
            <span className="title">未归属余量（手工持仓 / 新入金，策略不可动用）</span>
          </div>
          <div className="panel-body">
            <div className="b10-alloc-tiles">
              <div className="b10-alloc-tile">
                <span className="b10-alloc-tile-label">未归属空闲资金（元）</span>
                <strong className="b10-alloc-tile-val mono">{fmtE4(data.unassigned.cash_e4)}</strong>
                <span className="b10-alloc-tile-sub">可手工动用 / 银证转出上限</span>
              </div>
              <div className="b10-alloc-tile">
                <span className="b10-alloc-tile-label">成员正权益现金合计（元）</span>
                <strong className="b10-alloc-tile-val mono">{fmtE4(positiveClaimsCashE4)}</strong>
                <span className="b10-alloc-tile-sub mono">
                  {data.unassigned.cash_e4 !== null
                    ? `账户现金守恒合计 ${fmtE4(positiveClaimsCashE4 + data.unassigned.cash_e4)} 元`
                    : "仅计正向认领 Σ max(0, cash)"}
                </span>
              </div>
              <div className="b10-alloc-tile">
                <span className="b10-alloc-tile-label">未归属持仓</span>
                <strong className="b10-alloc-tile-val mono">{unassignedPosSummary.count} 只</strong>
                <span className="b10-alloc-tile-sub">策略不可动用</span>
              </div>
              <div className="b10-alloc-tile">
                <span className="b10-alloc-tile-label">参考总市值（元）</span>
                <strong className="b10-alloc-tile-val mono">
                  {unassignedPosSummary.totalMarketValueE4 !== null
                    ? fmtE4(unassignedPosSummary.totalMarketValueE4)
                    : "—"}
                </strong>
                <span className="b10-alloc-tile-sub">
                  {unassignedPosSummary.count === 0 ? (
                    "无持仓"
                  ) : unassignedPosSummary.pricedCount === 0 ? (
                    <>
                      <span>缺失行情不计入</span>
                      <Tag tone="warn">stale</Tag>
                    </>
                  ) : unassignedPosSummary.missingPriceCount > 0 ? (
                    <>
                      <span>缺失行情 {unassignedPosSummary.missingPriceCount} 只不计入</span>
                      {unassignedPosSummary.anyStale && <Tag tone="warn">stale</Tag>}
                    </>
                  ) : unassignedPosSummary.anyStale ? (
                    <>
                      <span>含滞后行情</span>
                      <Tag tone="warn">stale</Tag>
                    </>
                  ) : (
                    "按最新价估算"
                  )}
                </span>
              </div>
            </div>

            <div className="b10-hint warn">
              手工买入或银证转出超过未归属空闲资金（{fmtE4(data.unassigned.cash_e4)} 元）会触发 DRIFT 冻结，拦截全部策略新买单。
            </div>

            {unassignedPos.length > 0 ? (
              <div className="b10-table-scroll">
                <table className="b10-table b10-table-sticky">
                  <thead>
                    <tr>
                      <th>股票代码</th>
                      <th className="b10-num">总持仓（股）</th>
                      <th className="b10-num">可卖（股）</th>
                      <th className="b10-num">今日锁定（股）</th>
                      <th className="b10-num">最新价（元）</th>
                      <th className="b10-num">参考市值（元）</th>
                    </tr>
                  </thead>
                  <tbody>
                    {unassignedPos.map((p) => {
                      const mvE4 = computePositionMarketValueE4(p.total_qty, p.last_px_e4);
                      const isMissingOrStale = p.last_px_e4 === null || p.pnl_stale;
                      return (
                        <tr key={p.symbol}>
                          <td className="mono">{p.symbol}</td>
                          <td className="mono b10-num">{fmtInt(p.total_qty)}</td>
                          <td className="mono b10-num">{fmtInt(p.sellable_qty)}</td>
                          <td className="mono b10-num">{fmtInt(p.locked_qty)}</td>
                          <td className="mono b10-num">
                            {p.last_px_e4 !== null ? fmtE4(p.last_px_e4, unassignedPxDp) : "—"}
                            {isMissingOrStale && (
                              <>
                                {" "}
                                <Tag tone="warn">stale</Tag>
                              </>
                            )}
                          </td>
                          <td className="mono b10-num">{mvE4 !== null ? fmtE4(mvE4, 2) : "—"}</td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            ) : (
              <div className="b10-hint">无未归属持仓</div>
            )}
          </div>
        </div>
      )}

      {data && data.enabled && data.unassigned === null && (
        <div className="panel">
          <div className="panel-head">
            <span className="title">未归属余量（等待券商完整快照）</span>
          </div>
          <div className="panel-body">
            <div className="b10-alloc-summary mono">
              <span>
                Σ 成员现金：<strong>{fmtE4(positiveClaimsCashE4)}</strong> 元
              </span>
              <span className="muted">未归属余量 (U_cash)：--</span>
            </div>
            <div className="banner banner-warn">
              尚未获取到该账户的完整资产与持仓快照（需同时具备资产快照与持仓快照），暂无法计算账户剩余空闲金额与可划拨上限。请确认大 QMT Agent 已连接并点击「全量对账」或「刷新」。
            </div>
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
                  {credit && (
                    <>
                      <th className="b10-num">已分融资额度（元）</th>
                      <th className="b10-num">融资本金（元）</th>
                      <th className="b10-num">应付利息（元）</th>
                      <th className="b10-num">其他费用（元）</th>
                      <th className="b10-num">待核还款（元）</th>
                      <th className="b10-num">保证金覆盖（元）</th>
                    </>
                  )}
                  <th>持仓明细 (total / sellable / today_buy / reserved / cost / 浮盈)</th>
                  <th>成员管理</th>
                </tr>
              </thead>
              <tbody>
                {data.owners.map((o) => {
                  const oc = credit ? credit.owners[o.owner] : undefined;
                  return (
                    <tr key={o.owner}>
                      <td className="mono">
                        <strong>{formatStrategyLabel(o.owner, o.display_name)}</strong>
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
                      {credit && (
                        <>
                          <td className="mono b10-num">{fmtE4OrPending(oc?.fin_limit_e4)}</td>
                          <td className="mono b10-num">{fmtE4OrPending(oc?.principal_debt_e4)}</td>
                          <td className="mono b10-num">{fmtE4OrPending(oc?.interest_e4)}</td>
                          <td className="mono b10-num">{fmtE4OrPending(oc?.fee_e4)}</td>
                          <td className="mono b10-num">{fmtE4OrPending(oc?.pending_net_e4)}</td>
                          <td className="mono b10-num">{fmtE4OrPending(oc?.cover_e4)}</td>
                        </>
                      )}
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
                  );
                })}
                {data.owners.length === 0 && (
                  <tr>
                    <td colSpan={credit ? 12 : 6} className="muted">
                      暂无共享成员
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {/* 两融合约台账（仅 CREDIT 账户显示） */}
      {data && credit && (
        <div className="panel">
          <div className="panel-head">
            <span className="title">融资合约台账 ({credit.contracts.length})</span>
          </div>
          <div className="panel-body">
            {credit.contracts.length > 0 ? (
              <div className="b10-table-scroll">
                <table className="b10-table b10-table-sticky">
                  <thead>
                    <tr>
                      <th>合约编号</th>
                      <th>归属策略</th>
                      <th>股票代码</th>
                      <th className="b10-num">剩余本金（元）</th>
                      <th className="b10-num">应付利息（元）</th>
                      <th className="b10-num">其他费用（元）</th>
                      <th>到期日</th>
                      <th>状态</th>
                    </tr>
                  </thead>
                  <tbody>
                    {credit.contracts.map((c) => {
                      const st = creditContractStateLabel(c.state);
                      return (
                        <tr key={c.contract_key}>
                          <td className="mono">{c.contract_key}</td>
                          <td className="mono">
                            {c.owner ? formatStrategyLabel(c.owner, ownerNameBySid.get(c.owner)) : "未归属外部合约"}
                          </td>
                          <td className="mono">{c.symbol}</td>
                          <td className="mono b10-num">{fmtE4(c.principal_e4)}</td>
                          <td className="mono b10-num">{fmtE4(c.interest_e4)}</td>
                          <td className="mono b10-num">{fmtE4(c.fee_e4)}</td>
                          <td className="mono">{c.due_day ?? "待核实"}</td>
                          <td>
                            <Tag tone={st.tone}>{st.label}</Tag>
                          </td>
                        </tr>
                      );
                    })}
                  </tbody>
                </table>
              </div>
            ) : (
              <div className="b10-hint">暂无未结清融资合约</div>
            )}
          </div>
        </div>
      )}

      {/* 未决信用单列表（仅 CREDIT 账户显示；支持直达补录事实与人工核销） */}
      {data && credit && (
        <div className="panel">
          <div className="panel-head">
            <span className="title">未决信用单 ({unsettledCreditOrders.length})</span>
          </div>
          <div className="panel-body">
            {unsettledCreditOrders.length > 0 ? (
              <div className="b10-table-scroll">
                <table className="b10-table b10-table-sticky">
                  <thead>
                    <tr>
                      <th>订单号</th>
                      <th>归属策略</th>
                      <th>股票代码</th>
                      <th>业务类型</th>
                      <th>状态 / 阶段</th>
                      <th className="b10-num">成交 / 委托</th>
                      <th className="b10-num">已证融资 / 扣款（元）</th>
                      <th className="b10-num">未证明数量</th>
                      <th>操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {unsettledCreditOrders.map((o) => (
                      <tr key={o.order_uid}>
                        <td className="mono">#{o.order_uid}</td>
                        <td className="mono">
                          {formatStrategyLabel(o.strategy_id, ownerNameBySid.get(o.strategy_id))}
                        </td>
                        <td className="mono">{o.symbol || "—"}</td>
                        <td>{creditBizLabel(o.biz)}</td>
                        <td className="mono">
                          <Tag tone="warn">{o.credit_phase}</Tag> {o.state}
                        </td>
                        <td className="mono b10-num">
                          {o.biz === "DIRECT_REPAY"
                            ? `${fmtE4OrPending(o.amount_e4)} 元`
                            : `${fmtInt(o.filled_qty)} / ${fmtInt(o.qty)}`}
                        </td>
                        <td className="mono b10-num">
                          {fmtE4(o.proved_financed_e4)} / {fmtE4(o.proved_debit_e4)}
                        </td>
                        <td className="mono b10-num">{fmtInt(o.unproven_qty)}</td>
                        <td>
                          <div className="b10-actions">
                            <Button
                              size="sm"
                              disabled={safeMode}
                              onClick={() => onOpenAction("credit_fact", { orderUid: o.order_uid })}
                            >
                              补录事实
                            </Button>
                            <Button
                              size="sm"
                              disabled={safeMode}
                              onClick={() => onOpenAction("credit_settle_order", { orderUid: o.order_uid })}
                            >
                              人工核销
                            </Button>
                          </div>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            ) : (
              <div className="b10-hint">暂无未决信用单</div>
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
    preset?: AllocActionPreset;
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
