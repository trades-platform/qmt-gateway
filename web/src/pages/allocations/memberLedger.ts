/* 共享成员台账：筛选与需处理判定。纯函数，不影响账户合计的口径。 */

import type { AccountAllocationsResp, AllocOwnerView, AllocPositionView } from "../../api/allocations";

export type MemberScope = "current" | "retired" | "all";
export type MemberQuick = "" | "held" | "debt" | "issue";
export type MemberIssue = "negative_cash" | "bad_position" | "unknown_debt" | "residual";

/** 已解析融资负债的成员；`debt_e4` 为 null 表示两融负债待核实，不能当作 0。 */
export interface Member extends AllocOwnerView {
  debt_e4: number | null;
}

export function toMembers(data: AccountAllocationsResp): Member[] {
  const fallback = data.account_type === "CREDIT" ? null : 0;
  return data.owners.map((o) => ({
    ...o,
    debt_e4: o.fin_debt_e4 ?? data.credit?.owners[o.owner]?.fin_debt_e4 ?? fallback,
  }));
}

export interface MemberFilter {
  scope: MemberScope;
  quick: MemberQuick;
  query: string;
}

export interface MemberMeta {
  /** 各范围的成员数，不受其他条件影响 */
  scope: Record<MemberScope, number>;
  /** 应用除快捷筛选外的全部条件后，各快捷筛选的成员数 */
  quick: Record<MemberQuick, number>;
  /** 当前没有显示出来的需处理成员数 */
  hiddenIssues: number;
}

export const DEFAULT_MEMBER_FILTER: MemberFilter = { scope: "current", quick: "", query: "" };

/** 账本会保留已清仓的全零行，不显示；只剩成本的行仍是残余，要显示。 */
export function ledgerPositions(o: AllocOwnerView): AllocPositionView[] {
  return o.positions.filter(
    (p) => p.total_qty !== 0 || p.sellable_qty !== 0 || p.cost_e4 !== 0 || p.reserved_sell_qty !== 0,
  );
}

export function memberIssues(o: Member): MemberIssue[] {
  const rows = ledgerPositions(o);
  const out: MemberIssue[] = [];
  if (o.cash_e4 < 0 || o.free_cash_e4 < 0 || o.reserved_cash_e4 < 0) out.push("negative_cash");
  if (
    rows.some((p) => p.total_qty < 0 || p.sellable_qty < 0 || p.sellable_qty > p.total_qty || p.reserved_sell_qty < 0)
  ) {
    out.push("bad_position");
  }
  if (o.debt_e4 === null) out.push("unknown_debt");
  if (o.state === "RETIRED" && (o.cash_e4 !== 0 || o.reserved_cash_e4 !== 0 || o.debt_e4 !== 0 || rows.length > 0)) {
    out.push("residual");
  }
  return out;
}

/** 当前 = 有效成员，加上退役后仍有余额的成员：后者不能因为退役就看不见。 */
function inScope(o: Member, scope: MemberScope): boolean {
  if (scope === "all") return true;
  if (scope === "retired") return o.state === "RETIRED";
  return o.state !== "RETIRED" || memberIssues(o).length > 0;
}

export function matchesQuick(o: Member, quick: MemberQuick): boolean {
  if (quick === "held") return ledgerPositions(o).some((p) => p.total_qty !== 0);
  if (quick === "debt") return o.debt_e4 !== null && o.debt_e4 !== 0;
  return quick === "" || memberIssues(o).length > 0;
}

function words(query: string): string[] {
  return query.toLowerCase().split(/\s+/).filter(Boolean);
}

export function symbolMatches(symbol: string, query: string): boolean {
  return words(query).some((w) => symbol.toLowerCase().includes(w));
}

function matchesExceptQuick(o: Member, f: MemberFilter): boolean {
  const text = [o.owner, o.display_name ?? "", ...ledgerPositions(o).map((p) => p.symbol)].join("\n").toLowerCase();
  return inScope(o, f.scope) && words(f.query).every((w) => text.includes(w));
}

/** 需处理的在前，正常退役的在后，其余保持原顺序。 */
export function filterMembers(owners: readonly Member[], f: MemberFilter): Member[] {
  const rank = (o: Member): number => (memberIssues(o).length > 0 ? 0 : o.state === "RETIRED" ? 2 : 1);
  return owners.filter((o) => matchesExceptQuick(o, f) && matchesQuick(o, f.quick)).sort((a, b) => rank(a) - rank(b));
}

/** 范围是视图，不算筛选条件。 */
export function hasMemberFilter(f: MemberFilter): boolean {
  return f.query.trim() !== "" || f.quick !== "";
}

export function memberMeta(owners: readonly Member[], shown: readonly Member[], f: MemberFilter): MemberMeta {
  const pool = owners.filter((o) => matchesExceptQuick(o, f));
  const quick = (q: MemberQuick): number => pool.filter((o) => matchesQuick(o, q)).length;
  const scope = (s: MemberScope): number => owners.filter((o) => inScope(o, s)).length;
  const visible = new Set(shown.map((o) => o.owner));
  return {
    scope: { current: scope("current"), retired: scope("retired"), all: owners.length },
    quick: { "": pool.length, held: quick("held"), debt: quick("debt"), issue: quick("issue") },
    hiddenIssues: owners.filter((o) => memberIssues(o).length > 0 && !visible.has(o.owner)).length,
  };
}
