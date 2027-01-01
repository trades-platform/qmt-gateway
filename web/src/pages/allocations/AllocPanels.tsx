/* 分账页除成员台账外的三个页签：两融监控、未归属余量、账务与设置。 */

import type { ReactNode } from "react";

import type { AccountAllocationsResp, AccountFeesResp, CreditCompactView, FeeTierView } from "../../api/allocations";
import { fmtDate8, fmtE4, fmtInt, inferE4Dp } from "../../lib/format";
import { Button } from "../../ui/Button";
import { SymbolLabel } from "../../ui/SymbolLabel";
import { Tag } from "../../ui/Tag";

import type { AllocDialogKind } from "./AllocationDialogs";
import { heldUnassigned, sortedAlerts } from "./allocTabs";
import {
  bpToPctLabel,
  computePositionMarketValueE4,
  deviationAlertLabel,
  e4ToYuanInput,
  fmtE4OrPending,
  maintRatioTone,
  ppmToWanLabel,
  resolveCreditThresholds,
  summarizeUnassignedPositions,
  sumPositiveOwnerCashE4,
} from "./helpers";

function Section({ title, extra, children }: { title?: string; extra?: ReactNode; children: ReactNode }): ReactNode {
  return (
    <section className="tab-section">
      {title && (
        <div className="tab-section-head">
          <h3>{title}</h3>
          {extra}
        </div>
      )}
      {children}
    </section>
  );
}

const Term = ({
  label,
  value,
  tone,
  aside,
}: {
  label: string;
  value: string;
  tone?: "warn";
  aside?: boolean;
}): ReactNode => (
  <div data-tone={tone} className={aside ? "aside" : undefined}>
    <dt>{label}</dt>
    <dd className="mono">{value}</dd>
  </div>
);

export function UnassignedPanel({ data }: { data: AccountAllocationsResp }): ReactNode {
  // 按账户类型判断：两融数据缺失时也不能把可融额度说成可转出的现金
  const credit = data.account_type === "CREDIT";
  const acct = data.credit?.account ?? null;
  const claims = sumPositiveOwnerCashE4(data.owners);
  const free = data.unassigned?.cash_e4 ?? null;
  const held = heldUnassigned(data);
  const sum = summarizeUnassignedPositions(held);
  const dp = inferE4Dp(held.map((p) => p.last_px_e4));
  const floorOnly = credit && free !== null && acct?.capacity_e4 == null;
  const over = free !== null && free < 0;
  const pending = data.unassigned === null;
  const mv = sum.totalMarketValueE4;
  const note = over
    ? `${credit ? "成员额度超出可分配容量" : "成员资金超出账户现金"}，请调减后再划拨。`
    : floorOnly
      ? "融资额度未知，剩余可分配暂按现有资金计算，以券商为准。"
      : credit
        ? "剩余可分配含可融资额度，不能银证转出。可转出金额以券商为准。"
        : "未归属部分策略不可动用，可手工交易或银证转出。";
  return (
    <>
      <Section>
        <dl className="equation">
          <Term
            label={credit ? "可分配容量（元）" : "账户现金（元）"}
            value={credit ? fmtE4OrPending(acct?.capacity_e4 ?? null) : free === null ? "待快照" : fmtE4(claims + free)}
          />
          <span aria-hidden="true">=</span>
          <Term label={credit ? "成员额度" : "成员资金"} value={fmtE4(claims)} />
          <span aria-hidden="true">+</span>
          <Term
            label={floorOnly ? "剩余可分配" : credit ? "剩余可分配（含可融）" : "未归属资金"}
            value={pending ? "待快照" : fmtE4OrPending(free)}
            tone={over ? "warn" : undefined}
          />
          {credit && <Term aside label="可用现金" value={fmtE4OrPending(acct?.available_cash_e4 ?? null)} />}
        </dl>
        <div className={over ? "tab-note warn-text" : "tab-note"}>{note}成员欠款不计入，在台账中单独标出。</div>
      </Section>
      <Section
        title={`未归属持仓${pending ? "" : ` ${held.length} 只`}`}
        extra={
          mv !== null && (
            <span className="muted">
              市值 <span className="mono">{fmtE4(mv)}</span> 元
            </span>
          )
        }
      >
        {held.length === 0 ? (
          <div className="muted">{pending ? "等待券商快照。" : "没有未归属持仓。"}</div>
        ) : (
          <div className="tab-scroll">
            <table className="b10-table">
              <thead>
                <tr>
                  <th scope="col" className="sym-col">
                    标的
                  </th>
                  {["持仓", "可卖", "锁定", "现价（元）", "市值（元）"].map((h) => (
                    <th key={h} scope="col" className="b10-num">
                      {h}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {held.map((p) => {
                  const v = computePositionMarketValueE4(p.total_qty, p.last_px_e4);
                  return (
                    <tr key={p.symbol}>
                      <td className="sym-col">
                        <SymbolLabel symbol={p.symbol} />
                      </td>
                      <td className={`b10-num mono${p.total_qty < 0 ? " warn-text" : ""}`}>{fmtInt(p.total_qty)}</td>
                      <td className="b10-num mono">{fmtInt(p.sellable_qty)}</td>
                      <td className="b10-num mono">{fmtInt(p.locked_qty)}</td>
                      <td className={`b10-num mono${p.pnl_stale ? " muted" : ""}`}>
                        {p.last_px_e4 === null
                          ? "缺行情"
                          : `${fmtE4(p.last_px_e4, dp)}${p.pnl_stale ? "（滞后）" : ""}`}
                      </td>
                      <td className="b10-num mono">{v === null ? "—" : fmtE4(v)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        )}
        {held.some((p) => p.total_qty < 0) && (
          <div className="tab-note warn-text">有标的的成员持仓超过账户实际持仓，请对账后调整。</div>
        )}
        {held.some((p) => p.total_qty >= 0 && p.last_px_e4 === null) && (
          <div className="tab-note">缺行情的标的未计入市值。</div>
        )}
      </Section>
    </>
  );
}

interface Fact {
  k: string;
  v: string;
  tone?: "danger" | "warn";
}

function Facts({ groups }: { groups: { title: string; items: Fact[] }[] }): ReactNode {
  return (
    <div className="facts">
      {groups.map((g) => (
        <div key={g.title}>
          <h3>{g.title}</h3>
          <dl>
            {g.items.map((f) => (
              <div key={f.k}>
                <dt>{f.k}</dt>
                <dd className="mono" data-tone={f.tone}>
                  {f.v}
                </dd>
              </div>
            ))}
          </dl>
        </div>
      ))}
    </div>
  );
}

/** 逾期、临近到期的排在前面，其余按到期日。 */
function byUrgency(a: CreditCompactView, b: CreditCompactView): number {
  const rank = (c: CreditCompactView): number => (c.overdue ? 0 : c.due_soon ? 1 : 2);
  return rank(a) - rank(b) || (a.due_date ?? "9").localeCompare(b.due_date ?? "9");
}

export function CreditPanel({ data }: { data: AccountAllocationsResp }): ReactNode {
  const credit = data.credit;
  if (!credit) {
    return (
      <Section>
        <div className="muted">等待券商两融快照。</div>
      </Section>
    );
  }
  const a = credit.account;
  const t = resolveCreditThresholds(credit, data.config ?? null);
  const tone = maintRatioTone(a.maintenance_ratio_bp, t.r_min_bp, t.warn_bp);
  // 第一条已显示在页签上方
  const alerts = sortedAlerts(data).slice(1);
  const due = credit.due_soon_compacts.length;
  return (
    <>
      {alerts.length > 0 && (
        <Section title={`其他提醒 ${alerts.length} 条`}>
          <ul className="tab-alerts">
            {alerts.map((al, i) => (
              <li key={`${al.code}-${i}`}>{deviationAlertLabel(al)}</li>
            ))}
          </ul>
        </Section>
      )}
      <Section>
        <Facts
          groups={[
            {
              title: "担保",
              items: [
                {
                  k: "维持担保比",
                  v: bpToPctLabel(a.maintenance_ratio_bp),
                  tone: tone === "danger" || tone === "warn" ? tone : undefined,
                },
                { k: "下限", v: bpToPctLabel(t.r_min_bp) },
                { k: "预警", v: bpToPctLabel(t.warn_bp) },
                { k: "券商报告值", v: bpToPctLabel(a.broker_maintenance_ratio_bp) },
              ],
            },
            {
              title: "资产与负债（元）",
              items: [
                { k: "总资产", v: fmtE4OrPending(a.total_asset_e4) },
                { k: "总负债", v: fmtE4OrPending(a.total_debt_e4) },
                { k: "可用现金", v: fmtE4OrPending(a.available_cash_e4) },
                { k: "融券负债", v: a.has_slo ? "有" : "无" },
              ],
            },
            {
              title: "可融资（元）",
              items: [
                { k: "券商剩余额度", v: fmtE4OrPending(a.fin_quota_available_e4) },
                { k: "担保比允许新增", v: fmtE4OrPending(a.delta_l_max_e4) },
                { k: "可分配容量", v: fmtE4OrPending(a.capacity_e4) },
              ],
            },
            {
              title: "已融资（元）",
              items: [
                { k: "合约本金", v: fmtE4OrPending(a.fin_principal_sum_e4) },
                { k: "合约利息", v: fmtE4OrPending(a.fin_interest_sum_e4) },
                { k: "其中成员负债", v: fmtE4OrPending(a.sum_strategy_fin_debt_e4) },
              ],
            },
          ]}
        />
      </Section>
      <Section
        title={`融资合约 ${a.fin_compact_count} 笔`}
        extra={due > 0 && <Tag tone="warn">{due} 笔临近或已到期</Tag>}
      >
        {credit.compacts.length === 0 ? (
          <div className="muted">{a.fin_compact_count > 0 ? "明细等待同步。" : "没有未结清的合约。"}</div>
        ) : (
          <div className="tab-scroll">
            <table className="b10-table">
              <thead>
                <tr>
                  <th scope="col">合约编号</th>
                  <th scope="col" className="sym-col">
                    标的
                  </th>
                  <th scope="col" className="b10-num">
                    剩余本金（元）
                  </th>
                  <th scope="col" className="b10-num">
                    利息（元）
                  </th>
                  <th scope="col">开仓日</th>
                  <th scope="col">到期日</th>
                  <th scope="col">状态</th>
                </tr>
              </thead>
              <tbody>
                {[...credit.compacts].sort(byUrgency).map((c, i) => (
                  <tr key={`${c.compact_id}-${i}`}>
                    <td className="mono">{c.compact_id || "—"}</td>
                    <td className="sym-col">{c.symbol ? <SymbolLabel symbol={c.symbol} /> : "—"}</td>
                    <td className="b10-num mono">{fmtE4OrPending(c.principal_e4)}</td>
                    <td className="b10-num mono">{fmtE4OrPending(c.interest_e4)}</td>
                    <td className="mono">{c.open_date ? fmtDate8(c.open_date) : "待核实"}</td>
                    <td className="mono">{c.due_date ? fmtDate8(c.due_date) : "待核实"}</td>
                    <td>
                      {c.overdue ? (
                        <Tag tone="danger">已逾期</Tag>
                      ) : c.due_soon ? (
                        <Tag tone="warn">临近到期</Tag>
                      ) : (
                        <span className="muted">正常</span>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        <div className="tab-note">合约来自券商，只在账户层面展示，不计入成员账本。</div>
      </Section>
    </>
  );
}

const TASKS: { kind: AllocDialogKind; label: string; desc: string }[] = [
  { kind: "settle_order", label: "未决核销", desc: "成交结果一直未确认的委托，按核实后的数量和金额登记。" },
  { kind: "corp_action", label: "公司行为", desc: "把送转股和现金分红，按登记日持仓分给各成员。" },
  { kind: "adjust", label: "人工调整", desc: "直接修改成员账本，须填写原因。" },
];

export function SettingsPanel({
  data,
  fees,
  feesError,
  safeMode,
  onAction,
  onFees,
}: {
  data: AccountAllocationsResp;
  fees: AccountFeesResp | null;
  feesError: string | null;
  safeMode: boolean;
  onAction: (kind: AllocDialogKind) => void;
  onFees: () => void;
}): ReactNode {
  const credit = data.account_type === "CREDIT";
  const t = resolveCreditThresholds(data.credit ?? null, data.config ?? null);
  const checked = fees?.source === "OPERATOR";
  const tiers: [string, FeeTierView][] = fees
    ? [
        ["股票", fees.tiers.stock],
        ["基金", fees.tiers.fund],
        ["债券", fees.tiers.bond],
      ]
    : [];
  return (
    <div className="settings-tab">
      <Section title="账务处理">
        {TASKS.map((x) => (
          <div key={x.kind} className="task-row">
            <strong>{x.label}</strong>
            <span>{x.desc}</span>
            <Button size="sm" disabled={safeMode} aria-label={x.label} onClick={() => onAction(x.kind)}>
              办理
            </Button>
          </div>
        ))}
      </Section>
      <Section
        title="账户费率"
        extra={
          <>
            {fees && <span className="muted">v{fees.rev}</span>}
            {feesError ? (
              <Tag tone="warn">读取失败</Tag>
            ) : (
              fees &&
              !checked && (
                <Tag tone="warn">{fees.source === "LEGACY" ? "旧版统一费率，待核对" : "默认费率，待核对"}</Tag>
              )
            )}
            <Button size="sm" disabled={safeMode} onClick={onFees}>
              {checked ? "修改费率" : "核对费率"}
            </Button>
          </>
        }
      >
        {fees?.source === "LEGACY" && (
          <div className="tab-note warn-text">旧版统一费率下，基金和债券也按股票收税费，请按券商协议核对。</div>
        )}
        {tiers.length > 0 ? (
          <div className="tab-scroll">
            <table className="b10-table fee-table">
              <thead>
                <tr>
                  <th scope="col">品种</th>
                  {["佣金", "最低佣金（元）", "印花税", "过户费"].map((h) => (
                    <th key={h} scope="col" className="b10-num">
                      {h}
                    </th>
                  ))}
                </tr>
              </thead>
              <tbody>
                {tiers.map(([name, f]) => (
                  <tr key={name}>
                    <td>{name}</td>
                    <td className="b10-num">{ppmToWanLabel(f.commission_ppm)}</td>
                    <td className="b10-num">{e4ToYuanInput(f.min_commission_e4)}</td>
                    <td className="b10-num">{ppmToWanLabel(f.stamp_duty_ppm)}</td>
                    <td className="b10-num">{ppmToWanLabel(f.transfer_fee_ppm)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        ) : (
          <div className="muted">{feesError ?? "正在读取费率。"}</div>
        )}
      </Section>
      <Section
        title="分账规则"
        extra={
          <Button size="sm" disabled={safeMode} onClick={() => onAction("update_config")}>
            修改规则
          </Button>
        }
      >
        <dl className="facts-inline">
          {[
            ["防自成交", data.config?.self_trade === "reject_any" ? "禁止任何反向委托" : "仅禁止可能成交的反向委托"],
            ...(credit
              ? [
                  ["最低担保比", bpToPctLabel(t.r_min_bp)],
                  ["预警担保比", bpToPctLabel(t.warn_bp)],
                  ["合约到期提醒", `提前 ${t.due_warn_days} 天`],
                ]
              : []),
          ].map(([k, v]) => (
            <div key={k}>
              <dt>{k}</dt>
              <dd>{v}</dd>
            </div>
          ))}
        </dl>
      </Section>
      <Section
        title="停用共享分账"
        extra={
          <Button size="sm" variant="danger" disabled={safeMode} onClick={() => onAction("disable")}>
            停用
          </Button>
        }
      >
        <div className="muted">成员账本会清零，券商账户里的资金、持仓和融资合约不受影响。</div>
      </Section>
    </div>
  );
}
