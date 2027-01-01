/* 分账页的页签：显示哪些、各带什么读数。纯函数。 */

import type {
  AccountAllocationsResp,
  AccountFeesResp,
  AllocUnassignedPosView,
  CreditDeviationAlertView,
} from "../../api/allocations";
import { fmtE4 } from "../../lib/format";
import type { PageTab } from "../../ui/PageTabs";

import { bpToPctLabel, maintRatioTone, resolveCreditThresholds } from "./helpers";
import { memberIssues, toMembers } from "./memberLedgerData";

export type AllocTab = "credit" | "unassigned" | "members" | "settings";

/** 已全部分给策略的标的也会以全零行返回。 */
export function heldUnassigned(data: AccountAllocationsResp): AllocUnassignedPosView[] {
  return (data.unassigned?.positions ?? []).filter(
    (p) => p.total_qty !== 0 || p.sellable_qty !== 0 || p.locked_qty !== 0,
  );
}

/** 已知告警，从重到轻。 */
const SEVERITY = [
  "ALLOC_MAINT_BELOW_R_MIN",
  "ALLOC_CREDIT_BUDGET_EXCEEDED",
  "ALLOC_CREDIT_CAPACITY_UNKNOWN",
  "ALLOC_DEBT_DRIFT_WARN",
  "ALLOC_MAINT_WARN",
  "ALLOC_COMPACT_DUE_SOON",
  "ALLOC_SLO_PRESENT",
];

/** 页签上方只显示第一条：暂停买入始终最前，其次是还不认识的代码，都不能被折叠。 */
export function sortedAlerts(data: AccountAllocationsResp): CreditDeviationAlertView[] {
  const rank = (a: CreditDeviationAlertView): number => {
    const idx = SEVERITY.indexOf(a.code);
    return idx === 0 ? 0 : idx < 0 ? 1 : idx + 1;
  };
  return [...(data.credit?.deviation_alerts ?? [])].sort((a, b) => rank(a) - rank(b));
}

/** 费率没有经过核对的原因；已核对或还没读到时返回 null。 */
function feesHint(fees: AccountFeesResp | null, feesError: string | null): string | null {
  if (feesError) return `费率读取失败：${feesError}`;
  if (!fees || fees.source === "OPERATOR") return null;
  return fees.source === "LEGACY"
    ? "当前使用旧版统一费率，基金和债券也按股票收税费，请按券商协议核对。"
    : "当前使用默认费率，请按券商协议核对。";
}

function creditTab(data: AccountAllocationsResp): PageTab<AllocTab> {
  const tab = { id: "credit", label: "两融监控" } as const;
  const credit = data.credit;
  if (!credit) return { ...tab, note: "等待快照", tone: "warn" };
  const maint = credit.account.maintenance_ratio_bp;
  const t = resolveCreditThresholds(credit, data.config ?? null);
  const level = maintRatioTone(maint, t.r_min_bp, t.warn_bp);
  const unsettled = level !== "ok" || credit.deviation_alerts.length > 0 || !credit.ready;
  return {
    ...tab,
    note: maint === null ? "担保比待核实" : `担保比 ${bpToPctLabel(maint)}`,
    tone: level === "danger" ? "danger" : unsettled ? "warn" : undefined,
  };
}

function unassignedTab(data: AccountAllocationsResp): PageTab<AllocTab> {
  const tab = { id: "unassigned", label: "未归属余量" } as const;
  if (data.unassigned === null) return { ...tab, note: "待快照", tone: "warn" };
  const free = data.unassigned.cash_e4;
  const short = (free !== null && free < 0) || heldUnassigned(data).some((p) => p.total_qty < 0);
  const prefix = data.account_type === "CREDIT" ? "可分配 " : "";
  return {
    ...tab,
    note: prefix + (free === null ? "待核实" : `${fmtE4(free)} 元`),
    tone: short ? "warn" : undefined,
  };
}

function membersTab(data: AccountAllocationsResp): PageTab<AllocTab> {
  const issues = toMembers(data).filter((o) => memberIssues(o).length > 0).length;
  const active = data.owners.filter((o) => o.state === "ACTIVE").length;
  return {
    id: "members",
    label: "成员台账",
    note: issues > 0 ? `${issues} 个需处理` : `${active} 个成员`,
    tone: issues > 0 ? "danger" : undefined,
  };
}

/** 先看账户安全和可动用余量，再看成员；第一个页签就是默认页签。 */
export function allocTabs(
  data: AccountAllocationsResp,
  fees: AccountFeesResp | null,
  feesError: string | null,
): PageTab<AllocTab>[] {
  const hint = feesHint(fees, feesError);
  return [
    ...(data.account_type === "CREDIT" ? [creditTab(data)] : []),
    unassignedTab(data),
    membersTab(data),
    {
      id: "settings",
      label: "账务与设置",
      note: feesError ? "费率读取失败" : hint ? "费率待核对" : fees ? `费率 v${fees.rev}` : undefined,
      title: hint ?? undefined,
      tone: hint ? "warn" : undefined,
    },
  ];
}
