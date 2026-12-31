/* 新建策略弹窗的联动规则：ID/名称建议、未分配持仓带入、双向挂单与账户自成交设置的冲突。 */

import type { AccountAllocationsResp } from "../../api/allocations";
import type { StrategyEntrySchema } from "../../api/strategies";

import { unwrapFieldSchema, type ResolvedParamsSchema } from "./helpers";
import { checkSymbol } from "./symbolInput";

export interface IdentitySuggestion {
  sid: string;
  displayName: string;
}

const NO_SUGGESTION: IdentitySuggestion = { sid: "", displayName: "" };
const MAX_PREFIX = 40;

/**
 * 单代码策略建议 `grid_600519_SH`；代码列表或多个代码字段建议 `rotation_01`，因为 ID 不能修改而列表会变。
 * 单代码尚未填好时不建议。ID 比较不区分大小写，与网关一致。
 */
export function suggestIdentity(
  entry: string,
  schema: ResolvedParamsSchema,
  params: Record<string, unknown>,
  existingSids: readonly string[],
): IdentitySuggestion {
  const module = entry.split(":", 1)[0]!.split(".").pop() ?? "";
  if (!module) return NO_SUGGESTION;
  // 网关要求字母开头，并保留 wb_ 与 wk_ 前缀
  const prefix = (/^[A-Za-z]/.test(module) && !/^w[bk]_/i.test(module) ? module : `s_${module}`).slice(0, MAX_PREFIX);
  const taken = new Set(existingSids.map((s) => s.toLowerCase()));
  const isFree = (sid: string): boolean => !taken.has(sid.toLowerCase());

  const symbolFields = Object.entries(schema.properties).flatMap(([key, spec]) => {
    const widget = unwrapFieldSchema(spec, schema.defs).base["x-qgw-widget"];
    return widget === "symbol" || widget === "symbol-list" ? [{ key, widget }] : [];
  });
  const only = symbolFields.length === 1 ? symbolFields[0]! : null;
  const single = only?.widget === "symbol" ? params[only.key] : null;
  if (typeof single === "string") {
    const check = checkSymbol(single);
    if (check.kind !== "ok") return NO_SUGGESTION;
    const base = `${prefix}_${check.symbol.replace(".", "_")}`;
    let sid = base;
    for (let n = 2; !isFree(sid); n += 1) sid = `${base}_${n}`;
    return { sid, displayName: `${prefix} ${check.symbol}` };
  }

  let n = 1;
  const numbered = (): string => `${prefix}_${String(n).padStart(2, "0")}`;
  while (!isFree(numbered())) n += 1;
  return {
    sid: numbered(),
    displayName: symbolFields.length > 0 ? `${prefix} 组合 ${String(n).padStart(2, "0")}` : "",
  };
}

export interface HeldSymbol {
  symbol: string;
  holdings: { account_id: string; total_qty: number; sellable_qty: number }[];
}

/** 所选共享账户中尚未分配给任何策略的持仓，按代码合并。 */
export function unassignedHoldings(
  accounts: readonly string[],
  allocByAcc: Readonly<Record<string, AccountAllocationsResp>>,
): HeldSymbol[] {
  const bySymbol = new Map<string, HeldSymbol>();
  for (const acc of accounts) {
    const info = allocByAcc[acc];
    if (info?.state !== "ACTIVE") continue;
    for (const p of info.unassigned?.positions ?? []) {
      if (p.total_qty <= 0 || checkSymbol(p.symbol).kind !== "ok") continue;
      const held = bySymbol.get(p.symbol) ?? { symbol: p.symbol, holdings: [] };
      held.holdings.push({
        account_id: acc,
        total_qty: p.total_qty,
        sellable_qty: Math.min(Math.max(p.sellable_qty, 0), p.total_qty),
      });
      bySymbol.set(p.symbol, held);
    }
  }
  return [...bySymbol.values()].sort((a, b) => a.symbol.localeCompare(b.symbol));
}

export interface HoldingRow {
  symbol: string;
  qty: string;
  sellableQty: string;
}

/** 账户中可带入的策略代码持仓；已有行的代码不再带入，没有持仓的代码不产生空行。 */
export function holdingsToBringIn(
  account: string,
  symbols: readonly string[],
  held: readonly HeldSymbol[],
  rows: readonly HoldingRow[],
): HoldingRow[] {
  const listed = new Set(
    rows.flatMap((r) => {
      const c = checkSymbol(r.symbol);
      return c.kind === "ok" || c.kind === "suggest" ? [c.symbol] : [];
    }),
  );
  return symbols.flatMap((symbol) => {
    const h = held.find((x) => x.symbol === symbol)?.holdings.find((x) => x.account_id === account);
    if (!h || listed.has(symbol)) return [];
    return [{ symbol, qty: String(h.total_qty), sellableQty: String(h.sellable_qty) }];
  });
}

/** 策略会同时挂买卖单，但账户禁止任何反向委托：这些账户上策略的委托会被拒绝。 */
export function selfTradeConflicts(
  entry: StrategyEntrySchema | undefined,
  accounts: readonly string[],
  allocByAcc: Readonly<Record<string, AccountAllocationsResp>>,
): string[] {
  if (!entry?.two_sided_orders) return [];
  return accounts.filter((acc) => {
    const info = allocByAcc[acc];
    return info?.enabled === true && info.config?.self_trade === "reject_any";
  });
}
