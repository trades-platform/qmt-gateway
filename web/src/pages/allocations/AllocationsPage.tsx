/* 共享账户分账页面（统一支持普通股票与两融信用账户，纯告警监控，无全局冻结）。 */

import { useCallback, useEffect, useRef, useState, type ReactNode } from "react";

import { allocationsApi, type AccountAllocationsResp, type AccountFeesResp } from "../../api/allocations";
import { strategiesApi, type StrategySummaryView } from "../../api/strategies";
import { fmtE4, fmtE4Exact, fmtInt, inferE4Dp } from "../../lib/format";
import { useShell } from "../../shell/context";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";

import { formatStrategyError, formatStrategyLabel } from "../strategies/helpers";
import { AccountFeesDialog } from "./AccountFeesDialog";
import { AllocActionDialog, type AllocDialogKind } from "./AllocationDialogs";
import { RetireOwnerDialog } from "./ExitDialogs";
import {
  bpToPctLabel,
  computePositionMarketValueE4,
  deviationAlertLabel,
  fmtE4OrPending,
  maintRatioLabel,
  maintRatioTone,
  resolveCreditThresholds,
  summarizeUnassignedPositions,
  sumPositiveOwnerCashE4,
} from "./helpers";

export interface AllocActionPreset {
  sid?: string;
  symbol?: string;
}

export interface AllocationsViewProps {
  accounts: string[];
  selectedAcc: string;
  onSelectAcc: (acc: string) => void;
  data: AccountAllocationsResp | null;
  accountFees?: AccountFeesResp | null;
  feesError?: string | null;
  safeMode: boolean;
  loading: boolean;
  error: string | null;
  onRefresh: () => void;
  onOpenAction: (kind: AllocDialogKind, preset?: AllocActionPreset) => void;
  onRetire: (sid: string) => void;
  onOpenFees?: () => void;
}

function accountStateLabel(state: AccountAllocationsResp["state"]): string {
  if (state === "ACTIVE") return "已启用";
  if (state === "ENABLING") return "启用中";
  if (state === "DISABLING") return "停用中";
  return "未启用";
}

export function AllocationsView({
  accounts,
  selectedAcc,
  onSelectAcc,
  data,
  accountFees = null,
  feesError = null,
  safeMode,
  loading,
  error,
  onRefresh,
  onOpenAction,
  onRetire,
  onOpenFees,
}: AllocationsViewProps): ReactNode {
  const activeOwners = data ? data.owners.filter((o) => o.state === "ACTIVE") : [];
  const ownerNameBySid = new Map((data?.owners ?? []).map((o) => [o.owner, o.display_name ?? null]));
  const credit = data?.credit ?? null;
  const creditThresholds = credit ? resolveCreditThresholds(credit, data?.config ?? null) : null;
  const positiveClaimsCashE4 = data ? sumPositiveOwnerCashE4(data.owners) : 0;
  const unassignedPos = data?.unassigned?.positions ?? [];
  const unassignedPosSummary = summarizeUnassignedPositions(unassignedPos);
  const unassignedPxDp = inferE4Dp(
    unassignedPos.map((p) => p.last_px_e4),
    2,
  );
  const [unassignedPosExpanded, setUnassignedPosExpanded] = useState(true);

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
              {accountStateLabel(data.state)}
            </Tag>
            {data.account_type && (
              <Tag tone="default">{data.account_type === "CREDIT" ? "两融账户" : "普通股票账户"}</Tag>
            )}
            {data.account_day && <span className="muted mono">账日 {data.account_day}</span>}
          </>
        )}
        {feesError ? (
          <Tag tone="warn">费率读取失败</Tag>
        ) : accountFees ? (
          accountFees.configured && accountFees.source === "OPERATOR" ? (
            <span className="muted mono">费率 v{accountFees.rev}</span>
          ) : (
            <>
              {accountFees.configured && <span className="muted mono">费率 v{accountFees.rev}</span>}
              <Tag tone="warn">默认费率 · 待核对</Tag>
            </>
          )
        ) : null}
        <span className="spacer" />
        <Button size="sm" disabled={safeMode || !selectedAcc} onClick={() => onOpenFees?.()}>
          账户费率
        </Button>
        <Button size="sm" disabled={safeMode || !selectedAcc} onClick={() => onOpenAction("reconcile")}>
          全量对账
        </Button>
        <Button size="sm" onClick={onRefresh} disabled={loading}>
          {loading ? <Spinner /> : "刷新"}
        </Button>
      </div>

      {safeMode && <div className="banner banner-danger">当前处于安全保护模式，分账写操作已禁用。</div>}
      {error && <div className="banner banner-danger">{error}</div>}
      {data && data.enabled && accountFees && accountFees.source !== "OPERATOR" && (
        <div className="banner banner-warn">
          <span>
            {accountFees.source === "LEGACY"
              ? "当前使用旧版统一费率，基金和债券也按股票收税费，请按券商协议核对。"
              : "当前使用默认费率，请按券商协议核对。"}
          </span>{" "}
          <Button size="sm" disabled={safeMode} onClick={() => onOpenFees?.()}>
            核对账户费率
          </Button>
        </div>
      )}

      {data && (
        <div className="b10-actions">
          {data.state === "DISABLED" && (
            <Button size="sm" variant="primary" disabled={safeMode} onClick={() => onOpenAction("enable")}>
              启用共享分账
            </Button>
          )}
          {data.state === "ENABLING" && (
            <Button size="sm" variant="danger" disabled={safeMode} onClick={() => onOpenAction("cancel_enable")}>
              取消启用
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
                人工调整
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
              <Button size="sm" disabled={safeMode} onClick={() => onOpenAction("update_config")}>
                分账设置
              </Button>
              <Button size="sm" variant="danger" disabled={safeMode} onClick={() => onOpenAction("disable")}>
                停用共享分账
              </Button>
            </>
          )}
        </div>
      )}

      {/* 两融账户级只读监控总览与偏差告警（仅两融账户显示，绝不冻结其他策略） */}
      {data && credit && creditThresholds && (
        <>
          {credit.deviation_alerts.length > 0 && (
            <div className="panel">
              <div className="panel-head">
                <span className="title">偏差与风险告警 ({credit.deviation_alerts.length}) — 仅提醒，不冻结其他策略</span>
              </div>
              <div className="panel-body">
                {credit.deviation_alerts.map((al, i) => (
                  <div
                    key={`${al.code}-${i}`}
                    className={
                      al.code === "ALLOC_MAINT_BELOW_R_MIN" ? "banner banner-danger" : "banner banner-warn"
                    }
                  >
                    {deviationAlertLabel(al)}
                  </div>
                ))}
              </div>
            </div>
          )}

          <div className="panel">
            <div className="panel-head">
              <span className="title">两融账户总览（账户级只读监控，与策略账本独立）</span>
              <Tag tone={credit.ready ? "ok" : "warn"}>{credit.ready ? "快照已同步" : "等待券商快照"}</Tag>
            </div>
            <div className="panel-body">
              <div className="b10-alloc-tiles">
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">账户总资产 / 总负债（元）</span>
                  <strong className="b10-alloc-tile-val mono">
                    {fmtE4OrPending(credit.account.total_asset_e4)} / {fmtE4OrPending(credit.account.total_debt_e4)}
                  </strong>
                  <span className="b10-alloc-tile-sub mono">
                    券商可用资金 {fmtE4OrPending(credit.account.available_cash_e4)} 元
                  </span>
                </div>
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">维持担保比例</span>
                  <strong className="b10-alloc-tile-val mono">
                    {bpToPctLabel(credit.account.maintenance_ratio_bp)}
                  </strong>
                  <span className="b10-alloc-tile-sub">
                    <Tag
                      tone={maintRatioTone(
                        credit.account.maintenance_ratio_bp,
                        creditThresholds.r_min_bp,
                        creditThresholds.warn_bp,
                      )}
                    >
                      {maintRatioLabel(credit.account.maintenance_ratio_bp, creditThresholds)}
                    </Tag>{" "}
                    <span className="muted mono">
                      （下限 {bpToPctLabel(creditThresholds.r_min_bp)} / 预警 {bpToPctLabel(creditThresholds.warn_bp)} · 柜台{" "}
                      {bpToPctLabel(credit.account.broker_maintenance_ratio_bp)}）
                    </span>
                  </span>
                </div>
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">剩余可融 / 担保比可新增融资（元）</span>
                  <strong className="b10-alloc-tile-val mono">
                    {fmtE4OrPending(credit.account.fin_quota_available_e4)} /{" "}
                    {fmtE4OrPending(credit.account.delta_l_max_e4)}
                  </strong>
                  <span className="b10-alloc-tile-sub mono">
                    当前可分配合计容量 {fmtE4OrPending(credit.account.capacity_e4)} 元
                  </span>
                </div>
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">券商未结清合约（笔 / 本金 / 利息）</span>
                  <strong className="b10-alloc-tile-val mono">
                    {credit.account.fin_compact_count} 笔 · {fmtE4OrPending(credit.account.fin_principal_sum_e4)} 元
                  </strong>
                  <span className="b10-alloc-tile-sub mono">
                    利息合计 {fmtE4OrPending(credit.account.fin_interest_sum_e4)} 元 · 策略逻辑负债合计{" "}
                    {fmtE4OrPending(credit.account.sum_strategy_fin_debt_e4)} 元 ·{" "}
                    {credit.account.has_slo ? "存在融券" : "无融券"}
                  </span>
                </div>
              </div>

              {credit.compacts.length > 0 && (
                <details>
                  <summary className="b10-hint">
                    查看券商存量融资合约明细（共 {credit.compacts.length} 笔，其中临近/已到期{" "}
                    {credit.due_soon_compacts.length} 笔 — 仅账户级展示，不计入策略账本）
                  </summary>
                  <div className="b10-table-scroll">
                    <table className="b10-table b10-table-sticky">
                      <thead>
                        <tr>
                          <th>合约编号</th>
                          <th>股票代码</th>
                          <th className="b10-num">剩余本金（元）</th>
                          <th className="b10-num">应付利息（元）</th>
                          <th>开仓日</th>
                          <th>到期日</th>
                          <th>状态</th>
                        </tr>
                      </thead>
                      <tbody>
                        {credit.compacts.map((c, idx) => (
                          <tr key={`${c.compact_id}-${idx}`}>
                            <td className="mono">{c.compact_id || "—"}</td>
                            <td className="mono">{c.symbol || "—"}</td>
                            <td className="mono b10-num">{fmtE4OrPending(c.principal_e4)}</td>
                            <td className="mono b10-num">{fmtE4OrPending(c.interest_e4)}</td>
                            <td className="mono">{c.open_date ?? "待核实"}</td>
                            <td className="mono">{c.due_date ?? "待核实"}</td>
                            <td>
                              {c.overdue ? (
                                <Tag tone="danger">已逾期</Tag>
                              ) : c.due_soon ? (
                                <Tag tone="warn">临近到期</Tag>
                              ) : (
                                <Tag tone="ok">正常</Tag>
                              )}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  </div>
                </details>
              )}
            </div>
          </div>
        </>
      )}

      {/* 负账缺口告警区（仅提示，不冻结其他策略） */}
      {data && data.deficits.length > 0 && (
        <div className="banner banner-danger">
          <strong>负账缺口提示（独立隔离，不抵消正向认领，不影响其他策略）：</strong>
          <ul className="b10-list">
            {data.deficits.map((d, i) => (
              <li key={i} className="mono">
                {formatStrategyLabel(d.owner, ownerNameBySid.get(d.owner))} ·{" "}
                {d.kind === "cash"
                  ? `资金缺口 ${fmtE4(d.value ?? 0)}`
                  : `${d.symbol} 总持仓 ${fmtInt(d.total_qty)} / 可卖 ${fmtInt(d.sellable_qty)}`}
              </li>
            ))}
          </ul>
        </div>
      )}

      {/* 推导出的未归属余量 */}
      {data && data.unassigned && (
        <div className="panel">
          <div className="panel-head">
            <span className="title">未归属余量（手工持仓 / 新入金，策略不可动用）</span>
          </div>
          <div className="panel-body">
            <div className="b10-alloc-tiles">
              {data.account_type === "CREDIT" ? (
                <>
                  <div className="b10-alloc-tile">
                    <span className="b10-alloc-tile-label">剩余可分配额度（元）</span>
                    <strong className="b10-alloc-tile-val mono">{fmtE4OrPending(data.unassigned.cash_e4)}</strong>
                    <span className="b10-alloc-tile-sub">含可融资额度，不能银证转出</span>
                  </div>
                  <div className="b10-alloc-tile">
                    <span className="b10-alloc-tile-label">实际现金（元）</span>
                    <strong className="b10-alloc-tile-val mono">
                      {fmtE4OrPending(credit?.account.available_cash_e4)}
                    </strong>
                    <span className="b10-alloc-tile-sub">银证转出参考，以券商可取金额为准</span>
                  </div>
                </>
              ) : (
                <div className="b10-alloc-tile">
                  <span className="b10-alloc-tile-label">未归属空闲资金（元）</span>
                  <strong className="b10-alloc-tile-val mono">{fmtE4(data.unassigned.cash_e4)}</strong>
                  <span className="b10-alloc-tile-sub">可手工动用 / 银证转出参考</span>
                </div>
              )}
              <div className="b10-alloc-tile">
                <span className="b10-alloc-tile-label">
                  {data.account_type === "CREDIT" ? "成员正份额合计（元）" : "成员正权益现金合计（元）"}
                </span>
                <strong className="b10-alloc-tile-val mono">{fmtE4(positiveClaimsCashE4)}</strong>
                <span className="b10-alloc-tile-sub mono">
                  {data.account_type === "CREDIT"
                    ? `账户可分配容量 ${fmtE4OrPending(credit?.account.capacity_e4)} 元`
                    : data.unassigned.cash_e4 !== null
                      ? `账户现金守恒合计 ${fmtE4(positiveClaimsCashE4 + data.unassigned.cash_e4)} 元`
                      : "仅计正向认领"}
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
                      <Tag tone="warn">滞后</Tag>
                    </>
                  ) : unassignedPosSummary.missingPriceCount > 0 ? (
                    <>
                      <span>缺失行情 {unassignedPosSummary.missingPriceCount} 只不计入</span>
                      {unassignedPosSummary.anyStale && <Tag tone="warn">滞后</Tag>}
                    </>
                  ) : unassignedPosSummary.anyStale ? (
                    <>
                      <span>含滞后行情</span>
                      <Tag tone="warn">滞后</Tag>
                    </>
                  ) : (
                    "按最新价估算"
                  )}
                </span>
              </div>
            </div>

            <div className="b10-hint">
              手工买卖或资金变动如造成账户资金与策略账本存在偏差，系统仅在页面发出提示告警，不会冻结任何策略。
            </div>

            {unassignedPos.length > 0 ? (
              <>
                <div className="b10-inline-actions" style={{ justifyContent: "space-between", marginBottom: 8 }}>
                  <span className="muted">未归属持仓明细（{unassignedPos.length} 只）</span>
                  <Button
                    size="sm"
                    aria-expanded={unassignedPosExpanded}
                    onClick={() => setUnassignedPosExpanded((v) => !v)}
                  >
                    {unassignedPosExpanded ? "收起持仓" : "展开持仓"}
                  </Button>
                </div>
                {unassignedPosExpanded && (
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
                                    <Tag tone="warn">滞后</Tag>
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
                )}
              </>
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
                成员现金合计：<strong>{fmtE4(positiveClaimsCashE4)}</strong> 元
              </span>
              <span className="muted">未归属余量：--</span>
            </div>
            <div className="banner banner-warn">
              尚未获取到该账户的完整资产与持仓快照，暂无法计算账户剩余空闲金额与可划拨上限。请确认交易端已连接并点击「全量对账」或「刷新」。
            </div>
          </div>
        </div>
      )}

      {/* 成员资金、融资负债、持仓与浮盈表 */}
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
                  <th>{credit ? "购买力预算（总额 / 占用 / 可用）" : "资金（总额 / 占用 / 可用）"}</th>
                  {credit && <th className="b10-num">策略融资负债（元）</th>}
                  <th>参考浮盈</th>
                  <th>持仓明细（总股数 / 可卖 / 今买 / 占用 / 成本 / 浮盈）</th>
                  <th>成员管理</th>
                </tr>
              </thead>
              <tbody>
                {data.owners.map((o) => (
                  <tr key={o.owner}>
                    <td className="mono">
                      <strong>{formatStrategyLabel(o.owner, o.display_name)}</strong>
                    </td>
                    <td>
                      <Tag tone={o.state === "ACTIVE" ? "ok" : "unknown"}>
                        {o.state === "ACTIVE" ? "运行中" : "已退役"}
                      </Tag>
                      {o.trade_suspended && <Tag tone="warn">已暂停</Tag>}
                    </td>
                    <td className="mono">
                      {fmtE4Exact(o.cash_e4)} / {fmtE4Exact(o.reserved_cash_e4)} /{" "}
                      <strong>{fmtE4Exact(o.free_cash_e4)}</strong>
                    </td>
                    {credit && (
                      <td className="mono b10-num">
                        {fmtE4OrPending(o.fin_debt_e4 ?? credit.owners[o.owner]?.fin_debt_e4 ?? 0)}
                      </td>
                    )}
                    <td className="mono">
                      {fmtE4(o.unrealized_pnl_e4)}{" "}
                      {o.pnl_stale && <Tag tone="warn">滞后</Tag>}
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
                              {p.pnl_stale && <Tag tone="warn">滞后</Tag>}
                            </div>
                          );
                        })
                      )}
                    </td>
                    <td>
                      <div className="b10-actions">
                        {o.state === "ACTIVE" ? (
                          <Button size="sm" disabled={safeMode} onClick={() => onRetire(o.owner)}>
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
                    <td colSpan={credit ? 7 : 6} className="muted">
                      暂无共享成员
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
}

export function AllocationsPage(): ReactNode {
  const { accounts, accountId, health } = useShell();
  const safeMode = Boolean(health?.safe_mode);
  const allAccounts = accounts.map((a) => a.account_id);
  const [selectedAcc, setSelectedAcc] = useState<string>(accountId ?? allAccounts[0] ?? "");
  const [data, setData] = useState<AccountAllocationsResp | null>(null);
  const [accountFees, setAccountFees] = useState<AccountFeesResp | null>(null);
  const [feesError, setFeesError] = useState<string | null>(null);
  const [strategies, setStrategies] = useState<StrategySummaryView[]>([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [activeModal, setActiveModal] = useState<
    | { type: "action"; kind: AllocDialogKind; preset?: AllocActionPreset }
    | { type: "retire"; sid: string }
    | { type: "fees" }
    | null
  >(null);

  const abortRef = useRef<AbortController | null>(null);
  const reqSeqRef = useRef(0);

  useEffect(() => {
    if (!selectedAcc && allAccounts.length > 0) {
      setSelectedAcc(allAccounts[0]!);
    }
  }, [selectedAcc, allAccounts]);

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
      setFeesError(null);
      try {
        const [allocRes, feesOutcome, stratRes] = await Promise.all([
          allocationsApi.get(targetAcc, ac.signal),
          allocationsApi
            .getFees(targetAcc, ac.signal)
            .then((v) => ({ ok: true as const, data: v }))
            .catch((e: unknown) => ({ ok: false as const, err: e })),
          strategiesApi.list(ac.signal).catch(() => ({ items: [] as StrategySummaryView[] })),
        ]);
        if (ac.signal.aborted || reqSeqRef.current !== mySeq) return;
        setData(allocRes);
        if (feesOutcome.ok) {
          setAccountFees(feesOutcome.data);
          setFeesError(null);
        } else {
          setAccountFees(null);
          setFeesError(formatStrategyError(feesOutcome.err));
        }
        setStrategies(stratRes.items);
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

  const handleSelectAcc = useCallback((nextAcc: string) => {
    abortRef.current?.abort();
    setData(null);
    setAccountFees(null);
    setFeesError(null);
    setError(null);
    setActiveModal(null);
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
        accounts={allAccounts}
        selectedAcc={selectedAcc}
        onSelectAcc={handleSelectAcc}
        data={data}
        accountFees={accountFees}
        feesError={feesError}
        safeMode={safeMode}
        loading={loading}
        error={error}
        onRefresh={() => void refresh()}
        onOpenAction={(kind, preset) => setActiveModal({ type: "action", kind, preset })}
        onRetire={(sid) => setActiveModal({ type: "retire", sid })}
        onOpenFees={() => setActiveModal({ type: "fees" })}
      />
      {activeModal?.type === "action" && (
        <AllocActionDialog
          accountId={selectedAcc}
          kind={activeModal.kind}
          alloc={data}
          strategies={strategies}
          preset={activeModal.preset}
          onClose={() => setActiveModal(null)}
          onDone={() => void refresh()}
        />
      )}
      {activeModal?.type === "retire" && (
        <RetireOwnerDialog
          accountId={selectedAcc}
          sid={activeModal.sid}
          onClose={() => setActiveModal(null)}
          onDone={() => void refresh()}
        />
      )}
      {activeModal?.type === "fees" && selectedAcc && (
        <AccountFeesDialog
          accountId={selectedAcc}
          fees={accountFees}
          feesError={feesError}
          allocEnabled={Boolean(data?.enabled)}
          onClose={() => setActiveModal(null)}
          onDone={() => void refresh()}
        />
      )}
    </>
  );
}
