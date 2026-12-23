/* 共享账户分账前端纯函数辅助：元↔e4 精确字符串转换、正向认领守恒汇总、成员下拉项、批量目标划拨计划。 */

import type { AllocOwnerView, AllocUnassignedPosView } from "../../api/allocations";
import type { FeeScheduleView } from "../../api/strategies";
import { fmtE4 } from "../../lib/format";
import { formatStrategyLabel } from "../strategies/helpers";

export const UNASSIGNED_OWNER = "UNASSIGNED";
export const UNASSIGNED_OPTION_LABEL = "未归属余量（手工/新入金）";
export const CREDIT_PENDING_LABEL = "待核实";

/** 维保基点（bp，10000 = 100.00%）→ 中文百分比文案；未知或非安全整数返回「待核实」（纯整数运算，无浮点误差）。 */
export function bpToPctLabel(bp: number | null | undefined): string {
  if (bp === null || bp === undefined || !Number.isSafeInteger(bp)) {
    return CREDIT_PENDING_LABEL;
  }
  const neg = bp < 0;
  const a = Math.abs(bp);
  const intPart = Math.trunc(a / 100);
  const fracPart = String(a % 100).padStart(2, "0");
  return `${neg ? "-" : ""}${intPart}.${fracPart}%`;
}

/** e4 金额格式化，null/undefined/非安全整数返回「待核实」（严禁强转 0）。 */
export function fmtE4OrPending(v: number | null | undefined, dp = 2): string {
  if (v === null || v === undefined || !Number.isSafeInteger(v)) {
    return CREDIT_PENDING_LABEL;
  }
  return fmtE4(v, dp);
}

/** 四线维持担保比例色阶（< blockBp 危险红，< warnBp 预警黄，>= warnBp 正常绿，未知灰）。 */
export function maintRatioTone(
  bp: number | null | undefined,
  blockBp = 15000,
  warnBp = 16000,
): "ok" | "warn" | "danger" | "unknown" {
  if (bp === null || bp === undefined || !Number.isSafeInteger(bp)) {
    return "unknown";
  }
  if (bp < blockBp) return "danger";
  if (bp < warnBp) return "warn";
  return "ok";
}

const CREDIT_BLOCK_REASON_ZH: Record<string, string> = {
  CREDIT_STALE: "信用快照陈旧或字段溢出",
  DEBT_DRIFT: "负债合约漂移",
  QUOTA_DRIFT: "融资额度漂移",
  MAINT_WARN: "维持担保比例预警",
  MAINT_BLOCK: "维持担保比例低于阻断线",
  MAINT_EMERGENCY: "维持担保比例跌破紧急线",
  SLO_PRESENT: "检测到融券业务/负债",
  EXTERNAL_ACTIVITY: "检测到外部信用活动",
  FLOW_GAP: "资金流水水位缺口",
  REPAY_CONFLICT: "还款待核冲突",
  CONTRACT_DISPUTED: "融资合约结清争议",
  DUE_SOON: "融资合约临近到期",
  NO_REPAY_EXIT: "缺少可用还款出口（禁止融资买入）",
  FORCED_LIQUIDATION: "疑似券商强制平仓",
  RESTORE_PENDING: "备份恢复待核对",
  MANUAL: "人工手动阻断",
};

export function creditBlockReasonLabel(reason: string): string {
  return CREDIT_BLOCK_REASON_ZH[reason] ? `${CREDIT_BLOCK_REASON_ZH[reason]}（${reason}）` : reason;
}

export function creditStageLabel(stage: "S0" | "S1" | null, ready: boolean): {
  label: string;
  tone: "ok" | "warn" | "default";
} {
  if (stage === "S1") {
    return ready ? { label: "S1 单主体 · 已就绪", tone: "ok" } : { label: "S1 单主体 · 待核实", tone: "warn" };
  }
  if (stage === "S0") {
    return { label: "S0 影子观察", tone: "warn" };
  }
  return { label: "默认关闭", tone: "default" };
}

export function creditContractStateLabel(state: string): {
  label: string;
  tone: "ok" | "warn" | "danger" | "default";
} {
  if (state === "OPEN") return { label: "未结清", tone: "warn" };
  if (state === "CLOSED") return { label: "已结清", tone: "ok" };
  if (state === "DISPUTED") return { label: "争议待核", tone: "danger" };
  return { label: state, tone: "default" };
}

const E4 = 10000;
const E4_BIG = 10000n;
const MAX_SAFE_BIG = BigInt(Number.MAX_SAFE_INTEGER);

/**
 * 金额字符串（元）→ e4 整数，纯字符串/BigInt 解析，严禁浮点乘法。
 * 仅接受非负十进制数且最多 4 位小数；拒绝负数、科学计数法、NaN 与超 Number.MAX_SAFE_INTEGER 溢出。
 */
export function yuanToE4(input: string): number | null {
  const t = input.trim();
  const m = /^(\d+)(?:\.(\d{1,4}))?$/.exec(t);
  if (!m) return null;
  const intBig = BigInt(m[1]!);
  const fracBig = m[2] ? BigInt(m[2].padEnd(4, "0")) : 0n;
  const total = intBig * E4_BIG + fracBig;
  if (total > MAX_SAFE_BIG) return null;
  return Number(total);
}

/** 带符号金额字符串（元，正增负减）→ 有符号 e4 整数，纯字符串/BigInt 解析，拒绝科学计数法/>4 位小数/溢出。 */
export function signedYuanToE4(input: string): number | null {
  const t = input.trim();
  const m = /^([+-]?)(\d+)(?:\.(\d{1,4}))?$/.exec(t);
  if (!m) return null;
  const intBig = BigInt(m[2]!);
  const fracBig = m[3] ? BigInt(m[3].padEnd(4, "0")) : 0n;
  const absTotal = intBig * E4_BIG + fracBig;
  if (absTotal > MAX_SAFE_BIG) return null;
  if (absTotal === 0n) return 0;
  return m[1] === "-" ? -Number(absTotal) : Number(absTotal);
}

/**
 * 万分之几字符串 → ppm 整数（1 万分之1 = 100 ppm，0.01 万分之1 = 1 ppm），纯字符串/BigInt 解析。
 * 仅接受非负十进制数且最多 2 位小数；拒绝负数、科学计数法、NaN、>2 位小数与溢出。
 */
export function wanToPpm(input: string): number | null {
  const t = input.trim();
  const m = /^(\d+)(?:\.(\d{1,2}))?$/.exec(t);
  if (!m) return null;
  const intBig = BigInt(m[1]!);
  const fracBig = m[2] ? BigInt(m[2].padEnd(2, "0")) : 0n;
  const total = intBig * 100n + fracBig;
  if (total > MAX_SAFE_BIG) return null;
  return Number(total);
}

/** ppm 整数 → 人类可读中文费率标签（250→"万2.5"，10→"万0.1"，500→"万5"，0→"0"）。 */
export function ppmToWanLabel(ppm: number): string {
  if (!Number.isSafeInteger(ppm) || ppm < 0) return String(ppm);
  if (ppm === 0) return "0";
  const intPart = Math.trunc(ppm / 100);
  const frac = ppm % 100;
  if (frac === 0) return `万${intPart}`;
  const fracStr = String(frac).padStart(2, "0").replace(/0+$/, "");
  return `万${intPart}.${fracStr}`;
}

/** 格式化费率模板下拉展示文案，如 `v1（佣金 万2.5 / 最低 5元 / 印花税 万5 / 过户费 万0.1）`。 */
export function formatFeeScheduleOption(fs: FeeScheduleView): string {
  return `v${fs.fee_ver}（佣金 ${ppmToWanLabel(fs.params.commission_ppm)} / 最低 ${e4ToYuanInput(fs.params.min_commission_e4)}元 / 印花税 ${ppmToWanLabel(fs.params.stamp_duty_ppm)} / 过户费 ${ppmToWanLabel(fs.params.transfer_fee_ppm)}）`;
}

/** e4 安全整数 → 可编辑元字符串（纯整数运算，去尾零）。 */
export function e4ToYuanInput(v: number): string {
  if (!Number.isSafeInteger(v)) return "";
  const neg = v < 0;
  const a = Math.abs(v);
  const intPart = Math.trunc(a / E4);
  const frac = a % E4;
  if (frac === 0) return (neg ? "-" : "") + String(intPart);
  const fracStr = String(frac).padStart(4, "0").replace(/0+$/, "");
  return `${neg ? "-" : ""}${intPart}.${fracStr}`;
}

/** 持仓划拨：每股成本价 (e4) × 划拨总股数 → 后端总成本 cost_e4（溢出返回 null）。 */
export function computeTotalCostE4(unitCostE4: number, totalQty: number): number | null {
  if (!Number.isSafeInteger(unitCostE4) || unitCostE4 < 0) return null;
  if (!Number.isSafeInteger(totalQty) || totalQty <= 0) return null;
  const prod = BigInt(unitCostE4) * BigInt(totalQty);
  if (prod > MAX_SAFE_BIG) return null;
  return Number(prod);
}

/** 持仓参考市值：total_qty × last_px_e4（纯 BigInt 精确整数运算，缺失行情或溢出返回 null）。 */
export function computePositionMarketValueE4(totalQty: number, lastPxE4: number | null): number | null {
  if (lastPxE4 === null || !Number.isSafeInteger(lastPxE4) || lastPxE4 < 0) return null;
  if (!Number.isSafeInteger(totalQty) || totalQty < 0) return null;
  const prod = BigInt(totalQty) * BigInt(lastPxE4);
  if (prod > MAX_SAFE_BIG) return null;
  return Number(prod);
}

export interface UnassignedPositionsSummary {
  count: number;
  pricedCount: number;
  missingPriceCount: number;
  anyStale: boolean;
  totalMarketValueE4: number | null;
}

/** 汇总未归属持仓只数、参考总市值（缺失行情标的不计入，纯 BigInt 求和）与滞后标记。 */
export function summarizeUnassignedPositions(
  positions: readonly AllocUnassignedPosView[],
): UnassignedPositionsSummary {
  let pricedCount = 0;
  let missingPriceCount = 0;
  let anyStale = false;
  let totalBig = 0n;
  let overflow = false;

  for (const p of positions) {
    if (p.pnl_stale) anyStale = true;
    const mv = computePositionMarketValueE4(p.total_qty, p.last_px_e4);
    if (mv === null) {
      missingPriceCount += 1;
    } else {
      pricedCount += 1;
      totalBig += BigInt(mv);
      if (totalBig > MAX_SAFE_BIG) overflow = true;
    }
  }

  return {
    count: positions.length,
    pricedCount,
    missingPriceCount,
    anyStale,
    totalMarketValueE4: pricedCount > 0 && !overflow ? Number(totalBig) : null,
  };
}

/** 正向认领现金汇总 `Σ max(0, owner.cash_e4)`：与后端 UNASSIGNED 推导严格对齐，绝不扣除负账成员。 */
export function sumPositiveOwnerCashE4(owners: readonly AllocOwnerView[]): number {
  let sum = 0;
  for (const o of owners) {
    if (o.cash_e4 > 0) sum += o.cash_e4;
  }
  return sum;
}

export interface OwnerSelectOption {
  value: string;
  label: string;
}

/** 构造划拨弹窗的转出方 / 转入方下拉项（含 UNASSIGNED 及当前账户全部成员，兜底保留已有值）。 */
export function buildOwnerSelectOptions(
  owners: readonly AllocOwnerView[],
  fallbackValues: readonly string[] = [],
): OwnerSelectOption[] {
  const out: OwnerSelectOption[] = [{ value: UNASSIGNED_OWNER, label: UNASSIGNED_OPTION_LABEL }];
  const seen = new Set<string>([UNASSIGNED_OWNER]);
  for (const o of owners) {
    if (seen.has(o.owner)) continue;
    seen.add(o.owner);
    const base = formatStrategyLabel(o.owner, o.display_name);
    out.push({
      value: o.owner,
      label: o.state === "RETIRED" ? `${base}（已退役）` : base,
    });
  }
  for (const v of fallbackValues) {
    const trimmed = v.trim();
    if (!trimmed || seen.has(trimmed)) continue;
    seen.add(trimmed);
    out.push({ value: trimmed, label: trimmed });
  }
  return out;
}

export type BatchRowKind = "skip" | "draw" | "clawback" | "invalid";

export interface BatchTargetRowPlan {
  owner: string;
  displayName: string | null;
  currentCashE4: number;
  freeCashE4: number;
  targetE4: number | null;
  deltaE4: number;
  kind: BatchRowKind;
  fromOwner: string | null;
  toOwner: string | null;
  amountE4: number;
  error: string | null;
}

export interface BatchTargetTransferItem {
  owner: string;
  fromOwner: string;
  toOwner: string;
  amountE4: number;
  deltaE4: number;
}

export interface BatchTargetPlan {
  rows: BatchTargetRowPlan[];
  orderedTransfers: BatchTargetTransferItem[];
  totalDrawE4: number;
  totalClawbackE4: number;
  netDrawE4: number;
  hasRowError: boolean;
  exceedsUnassigned: boolean;
  canExecute: boolean;
}

/**
 * 计算「批量设置目标金额」计划（仅针对 ACTIVE 成员）：
 * - 留空 = 不变（skip）；`0` = 全部划回 UNASSIGNED；
 * - 划回金额超过 `free_cash_e4`（挂单占用不可划回）直接标记行错误；
 * - 净划出 `netDrawE4 = totalDrawE4 - totalClawbackE4` 超过 `U_cash` 阻断执行；
 * - 执行顺序固定为「先全部划回 UNASSIGNED，再从 UNASSIGNED 划出」，避免净额合法却因顺序超上限。
 */
export function computeBatchTargetPlan(
  owners: readonly AllocOwnerView[],
  targets: Readonly<Record<string, string>>,
  unassignedCashE4: number | null,
): BatchTargetPlan {
  const rows: BatchTargetRowPlan[] = [];
  const clawbacks: BatchTargetTransferItem[] = [];
  const draws: BatchTargetTransferItem[] = [];
  let totalDrawE4 = 0;
  let totalClawbackE4 = 0;
  let hasRowError = false;

  for (const o of owners) {
    if (o.state !== "ACTIVE") continue;
    const dn = o.display_name ?? null;
    const raw = (targets[o.owner] ?? "").trim();
    if (raw === "") {
      rows.push({
        owner: o.owner,
        displayName: dn,
        currentCashE4: o.cash_e4,
        freeCashE4: o.free_cash_e4,
        targetE4: null,
        deltaE4: 0,
        kind: "skip",
        fromOwner: null,
        toOwner: null,
        amountE4: 0,
        error: null,
      });
      continue;
    }

    const targetE4 = yuanToE4(raw);
    if (targetE4 === null) {
      hasRowError = true;
      rows.push({
        owner: o.owner,
        displayName: dn,
        currentCashE4: o.cash_e4,
        freeCashE4: o.free_cash_e4,
        targetE4: null,
        deltaE4: 0,
        kind: "invalid",
        fromOwner: null,
        toOwner: null,
        amountE4: 0,
        error: "金额格式非法（需为非负数且最多 4 位小数）",
      });
      continue;
    }

    const deltaE4 = targetE4 - o.cash_e4;
    if (deltaE4 === 0) {
      rows.push({
        owner: o.owner,
        displayName: dn,
        currentCashE4: o.cash_e4,
        freeCashE4: o.free_cash_e4,
        targetE4,
        deltaE4: 0,
        kind: "skip",
        fromOwner: null,
        toOwner: null,
        amountE4: 0,
        error: null,
      });
      continue;
    }

    if (deltaE4 > 0) {
      totalDrawE4 += deltaE4;
      const item: BatchTargetTransferItem = {
        owner: o.owner,
        fromOwner: UNASSIGNED_OWNER,
        toOwner: o.owner,
        amountE4: deltaE4,
        deltaE4,
      };
      draws.push(item);
      rows.push({
        owner: o.owner,
        displayName: dn,
        currentCashE4: o.cash_e4,
        freeCashE4: o.free_cash_e4,
        targetE4,
        deltaE4,
        kind: "draw",
        fromOwner: UNASSIGNED_OWNER,
        toOwner: o.owner,
        amountE4: deltaE4,
        error: null,
      });
    } else {
      const clawbackE4 = -deltaE4;
      const maxClawback = Math.max(0, o.free_cash_e4);
      const err =
        clawbackE4 > maxClawback
          ? `划回金额超过可用现金（可用 ${e4ToYuanInput(maxClawback)} 元，挂单占用不可划回）`
          : null;
      if (err) hasRowError = true;
      totalClawbackE4 += clawbackE4;
      if (!err) {
        clawbacks.push({
          owner: o.owner,
          fromOwner: o.owner,
          toOwner: UNASSIGNED_OWNER,
          amountE4: clawbackE4,
          deltaE4,
        });
      }
      rows.push({
        owner: o.owner,
        displayName: dn,
        currentCashE4: o.cash_e4,
        freeCashE4: o.free_cash_e4,
        targetE4,
        deltaE4,
        kind: "clawback",
        fromOwner: o.owner,
        toOwner: UNASSIGNED_OWNER,
        amountE4: clawbackE4,
        error: err,
      });
    }
  }

  const netDrawE4 = totalDrawE4 - totalClawbackE4;
  const exceedsUnassigned = netDrawE4 > 0 && (unassignedCashE4 === null || netDrawE4 > unassignedCashE4);
  const orderedTransfers = [...clawbacks, ...draws];
  const canExecute = !hasRowError && !exceedsUnassigned && orderedTransfers.length > 0;

  return {
    rows,
    orderedTransfers,
    totalDrawE4,
    totalClawbackE4,
    netDrawE4,
    hasRowError,
    exceedsUnassigned,
    canExecute,
  };
}

export interface BatchRowExecResult {
  status: "succeeded" | "failed";
  error?: string;
}

/**
 * 顺序非原子执行批量划拨：
 * - 仅执行尚未成功的行（绝不重发 `status === "succeeded"` 的行）；
 * - 每次尝试生成独立 `request_id`；
 * - 单行失败保留已成功结果并记录失败原因，供操作员重试失败行。
 */
export async function executeBatchTransfers(
  transfers: readonly BatchTargetTransferItem[],
  prevResults: Readonly<Record<string, BatchRowExecResult>>,
  opts: {
    makeRequestId: (owner: string) => string;
    submitOne: (item: BatchTargetTransferItem, requestId: string) => Promise<unknown>;
    formatError: (err: unknown) => string;
  },
): Promise<{
  results: Record<string, BatchRowExecResult>;
  attempted: number;
  succeededNow: number;
  failedOwners: string[];
}> {
  const next: Record<string, BatchRowExecResult> = { ...prevResults };
  let attempted = 0;
  let succeededNow = 0;
  const failedOwners: string[] = [];

  for (const item of transfers) {
    if (next[item.owner]?.status === "succeeded") continue;
    attempted += 1;
    const reqId = opts.makeRequestId(item.owner);
    try {
      await opts.submitOne(item, reqId);
      next[item.owner] = { status: "succeeded" };
      succeededNow += 1;
    } catch (err) {
      next[item.owner] = { status: "failed", error: opts.formatError(err) };
      failedOwners.push(item.owner);
    }
  }

  return { results: next, attempted, succeededNow, failedOwners };
}
