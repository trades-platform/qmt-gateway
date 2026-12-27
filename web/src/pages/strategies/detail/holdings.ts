/* 单个策略在一个共享账户内的资金汇总。金额全程为 e4 整数。 */

import type { AllocOwnerView, AllocPositionView } from "../../../api/allocations";
import { computePositionMarketValueE4 } from "../../allocations/helpers";

/** 账本会保留已清仓的行，不算持仓。 */
export function heldPositions(owner: AllocOwnerView): AllocPositionView[] {
  return owner.positions
    .filter((p) => p.total_qty !== 0 || p.sellable_qty !== 0)
    .sort((a, b) => a.symbol.localeCompare(b.symbol));
}

/** 每股成本；`cost_e4` 是该持仓的总成本。 */
export function unitCostE4(p: AllocPositionView): number | null {
  return p.total_qty > 0 ? Math.round(p.cost_e4 / p.total_qty) : null;
}

export interface FundsSummary {
  /** 任一持仓无价时为 null，不给残缺的合计；权益与仓位同理 */
  market_value_e4: number | null;
  /** 现金（两融为买入额度）+ 持仓市值；融资买入时额度已扣过本金，因此不再减负债 */
  equity_e4: number | null;
  position_bp: number | null;
  /** 缺行情或数量异常、算不出市值的标的 */
  missing: string[];
  stale: boolean;
}

export function summarizeFunds(owner: AllocOwnerView): FundsSummary {
  const held = heldPositions(owner);
  const values = held.map((p) => computePositionMarketValueE4(p.total_qty, p.last_px_e4));
  const missing = held.filter((_, i) => values[i] === null).map((p) => p.symbol);
  const safe = (v: number): number | null => (Number.isSafeInteger(v) ? v : null);
  const mv = missing.length > 0 ? null : safe(values.reduce<number>((a, v) => a + (v ?? 0), 0));
  const equity = mv === null ? null : safe(owner.cash_e4 + mv);
  return {
    market_value_e4: mv,
    equity_e4: equity,
    position_bp: mv !== null && equity !== null && equity > 0 ? Number((BigInt(mv) * 10_000n) / BigInt(equity)) : null,
    missing,
    stale: held.some((p) => p.pnl_stale),
  };
}
