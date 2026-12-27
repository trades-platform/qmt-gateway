/* 共享账户分账前端纯函数辅助：元↔e4 精确转换、担保比解析、预检与告警文案、正向认领汇总、批量划拨计划。 */

import type {
  AccountFeeTiersInput,
  AccountFeeTiersView,
  AllocCreditSummaryView,
  AllocOwnerView,
  AllocPrecheckResp,
  AllocUnassignedPosView,
  CreditDeviationAlertView,
  CreditThresholdsView,
  FeeTierParamsInput,
} from "../../api/allocations";
import { fmtE4 } from "../../lib/format";
import { formatStrategyLabel } from "../strategies/helpers";

export const UNASSIGNED_OWNER = "UNASSIGNED";
export const UNASSIGNED_OPTION_LABEL = "未归属余量（手工/新入金）";
export const CREDIT_PENDING_LABEL = "待核实";

export const DEFAULT_CREDIT_THRESHOLDS: CreditThresholdsView = {
  r_min_bp: 15000,
  warn_bp: 16000,
  due_warn_days: 7,
};

/** 从两融摘要（或账户配置）解析维持担保比例与到期提醒阈值，缺失时回退默认值。 */
export function resolveCreditThresholds(
  credit?: Pick<AllocCreditSummaryView, "thresholds"> | null,
  config?: Record<string, unknown> | null,
): CreditThresholdsView {
  const src =
    credit?.thresholds ??
    (config && typeof config.credit === "object" && config.credit !== null
      ? (config.credit as Partial<CreditThresholdsView>)
      : null);
  if (!src) return DEFAULT_CREDIT_THRESHOLDS;
  const pick = (v: unknown, fb: number): number =>
    typeof v === "number" && Number.isSafeInteger(v) ? v : fb;
  return {
    r_min_bp: pick(src.r_min_bp, DEFAULT_CREDIT_THRESHOLDS.r_min_bp),
    warn_bp: pick(src.warn_bp, DEFAULT_CREDIT_THRESHOLDS.warn_bp),
    due_warn_days: pick(src.due_warn_days, DEFAULT_CREDIT_THRESHOLDS.due_warn_days),
  };
}

/** 维持担保比例基点（10000 = 100.00%）→ 中文百分比文案；未知或越界返回「待核实」（纯整数运算）。 */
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

/** 百分比字符串（如 "150" 或 "155.5"）→ 基点整数（15000 / 15550），纯字符串解析，拒绝非法值。 */
export function pctToBp(input: string): number | null {
  const t = input.trim();
  const m = /^(\d+)(?:\.(\d{1,2}))?$/.exec(t);
  if (!m) return null;
  const intBig = BigInt(m[1]!);
  const fracBig = m[2] ? BigInt(m[2].padEnd(2, "0")) : 0n;
  const total = intBig * 100n + fracBig;
  if (total > MAX_SAFE_BIG) return null;
  return Number(total);
}

/** 基点整数 → 可编辑百分比字符串（15000 -> "150"，15550 -> "155.5"）。 */
export function bpToPctInput(bp: number): string {
  if (!Number.isSafeInteger(bp)) return "";
  const intPart = Math.trunc(bp / 100);
  const frac = Math.abs(bp % 100);
  if (frac === 0) return String(intPart);
  return `${intPart}.${String(frac).padStart(2, "0").replace(/0+$/, "")}`;
}

/** e4 金额格式化，null/undefined/非安全整数返回「待核实」（严禁强转 0）。 */
export function fmtE4OrPending(v: number | null | undefined, dp = 2): string {
  if (v === null || v === undefined || !Number.isSafeInteger(v)) {
    return CREDIT_PENDING_LABEL;
  }
  return fmtE4(v, dp);
}

/** 维持担保比例色阶（< rMinBp 危险红，< warnBp 预警黄，>= warnBp 正常绿，未知灰）。 */
export function maintRatioTone(
  bp: number | null | undefined,
  rMinBp = DEFAULT_CREDIT_THRESHOLDS.r_min_bp,
  warnBp = DEFAULT_CREDIT_THRESHOLDS.warn_bp,
): "ok" | "warn" | "danger" | "unknown" {
  if (bp === null || bp === undefined || !Number.isSafeInteger(bp)) {
    return "unknown";
  }
  if (bp < rMinBp) return "danger";
  if (bp < warnBp) return "warn";
  return "ok";
}

/** 维持担保比例中文状态文案（按账户配置 r_min_bp / warn_bp 判定）。 */
export function maintRatioLabel(
  bp: number | null | undefined,
  thresholds: Pick<CreditThresholdsView, "r_min_bp" | "warn_bp"> = DEFAULT_CREDIT_THRESHOLDS,
): string {
  if (bp === null || bp === undefined || !Number.isSafeInteger(bp)) {
    return CREDIT_PENDING_LABEL;
  }
  if (bp < thresholds.r_min_bp) return "低于最低担保比（暂停买入）";
  if (bp < thresholds.warn_bp) return "预警区间";
  return "正常";
}

/** 预检项代码 → 纯中文名称。 */
export function precheckItemLabel(code: string): string {
  if (code === "CASH_SUFFICIENT") return "可用资金校验";
  if (code === "CASH_UNKNOWN") return "券商可用资金";
  if (code === "CREDIT_CAPACITY") return "可分配资金容量（可用现金 + 担保比可新增融资）";
  if (code === "CREDIT_ASSET_UNKNOWN") return "两融账户资产与负债";
  if (code.startsWith("HOLDING_TOTAL:")) return `持仓总量校验（${code.slice("HOLDING_TOTAL:".length)}）`;
  if (code.startsWith("HOLDING_SELLABLE:")) return `可卖股数校验（${code.slice("HOLDING_SELLABLE:".length)}）`;
  return code;
}

/** 预检告警代码 → 纯中文提示。 */
export function precheckWarningLabel(
  code: string,
  precheck?: Pick<AllocPrecheckResp, "external_open_orders"> | null,
): string {
  if (code === "SLO_PRESENT") return "账户当前存在融券负债（仅作提醒；共享分账仅支持融资与担保品交易，融券类委托将被拒绝）";
  if (code === "FIN_QUOTA_UNKNOWN") return "券商未返回剩余可融额度，可新增融资金额已按 0 保守计算";
  if (code === "MAINT_BELOW_R_MIN") return "账户当前维持担保比例已低于所设最低值，启用后将暂停买入、继续放行卖出与还款";
  if (code === "FEE_DEFAULTED") return "该账户尚未核对费率，启用后将按系统默认分档费率记账，建议先核对账户费率";
  if (code === "EXTERNAL_OPEN_ORDERS") {
    const info = precheck?.external_open_orders;
    if (info?.message) return info.message;
    if (info && info.count > 0) {
      const symPart = info.symbols.length > 0 ? `（如 ${info.symbols.slice(0, 5).join("、")}）` : "";
      return `当前存在 ${info.count} 笔外部手动未成交委托${symPart}，不会阻止启用，但请注意勿与策略同标的反向成交`;
    }
    return "当前存在外部手动未成交委托，不会阻止启用，但请注意勿与策略同标的反向成交";
  }
  return code;
}

/** 运行时偏差/风险告警 → 纯中文说明（仅提示，不冻结策略）。 */
export function deviationAlertLabel(a: CreditDeviationAlertView): string {
  if (a.code === "ALLOC_SLO_PRESENT") return "检测到账户存在融券负债（仅提示，共享策略不参与融券交易）";
  if (a.code === "ALLOC_DEBT_DRIFT_WARN") {
    return `策略逻辑融资负债合计（${fmtE4OrPending(a.strategy_fin_debt_e4)} 元）高于券商当前融资负债（${fmtE4OrPending(a.broker_fin_debt_e4)} 元），请按需通过人工调整校准`;
  }
  if (a.code === "ALLOC_MAINT_BELOW_R_MIN") {
    return `账户维持担保比例（${bpToPctLabel(a.maint_bp)}）低于最低担保比（${bpToPctLabel(a.r_min_bp)}），已暂停新买单与融资买入，卖出与还款正常放行`;
  }
  if (a.code === "ALLOC_MAINT_WARN") {
    return `账户维持担保比例（${bpToPctLabel(a.maint_bp)}）已进入预警区间（低于 ${bpToPctLabel(a.warn_bp)}），请注意补仓或降低负债`;
  }
  if (a.code === "ALLOC_CREDIT_BUDGET_EXCEEDED") {
    const inflight = a.inflight_buy_e4 ? `，在途买单 ${fmtE4OrPending(a.inflight_buy_e4)} 元` : "";
    return `策略份额合计（${fmtE4OrPending(a.claims_e4)} 元）超过账户可分配容量（${fmtE4OrPending(a.actual_e4)} 元${inflight}），差额 ${fmtE4OrPending(a.gap_e4)} 元。请调减策略份额，或还款、补充担保品`;
  }
  if (a.code === "ALLOC_CREDIT_CAPACITY_UNKNOWN") {
    return `券商未返回完整的资产、负债或可融资额度，暂时无法核对策略份额合计（${fmtE4OrPending(a.claims_e4)} 元）。请检查交易端信用账户查询并执行全量对账`;
  }
  if (a.code === "ALLOC_COMPACT_DUE_SOON") {
    return `账户内有 ${a.count ?? 0} 笔券商存量融资合约临近或已过到期日，请在券商端及时展期或还款`;
  }
  return a.code;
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

/** 带符号金额字符串（元，正增负减）→ 有符号 e4 整数，纯字符串/BigInt 解析。 */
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

/** 万分之几字符串 → ppm 整数（1 万分之1 = 100 ppm）。 */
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

/** ppm 整数 → 可编辑万分之字符串（250→"2.5"，10→"0.1"，500→"5"，0→"0"）。 */
export function ppmToWanInput(ppm: number): string {
  if (!Number.isSafeInteger(ppm) || ppm < 0) return "";
  const intPart = Math.trunc(ppm / 100);
  const frac = ppm % 100;
  if (frac === 0) return String(intPart);
  return `${intPart}.${String(frac).padStart(2, "0").replace(/0+$/, "")}`;
}

export interface FeeTierFormRow {
  commWan: string;
  minCommYuan: string;
  stampWan: string;
  xferWan: string;
}

export type FeeTierKey = "stock" | "fund" | "bond";
export type AccountFeeTiersForm = Record<FeeTierKey, FeeTierFormRow>;

const MAX_FEE_PPM = 100_000;

export function tiersViewToForm(tiers: AccountFeeTiersView): AccountFeeTiersForm {
  const toRow = (t: FeeTierParamsInput): FeeTierFormRow => ({
    commWan: ppmToWanInput(t.commission_ppm),
    minCommYuan: e4ToYuanInput(t.min_commission_e4),
    stampWan: ppmToWanInput(t.stamp_duty_ppm),
    xferWan: ppmToWanInput(t.transfer_fee_ppm),
  });
  return {
    stock: toRow(tiers.stock),
    fund: toRow(tiers.fund),
    bond: toRow(tiers.bond),
  };
}

export function parseAccountFeeTiersForm(
  form: AccountFeeTiersForm,
): { tiers: AccountFeeTiersInput | null; errors: Partial<Record<FeeTierKey, string>> } {
  const errors: Partial<Record<FeeTierKey, string>> = {};
  const parsed: Partial<Record<FeeTierKey, FeeTierParamsInput>> = {};
  for (const key of ["stock", "fund", "bond"] as const) {
    const row = form[key];
    const comm = wanToPpm(row.commWan);
    const minC = yuanToE4(row.minCommYuan);
    const stamp = wanToPpm(row.stampWan);
    const xfer = wanToPpm(row.xferWan);
    if (comm === null || comm > MAX_FEE_PPM) {
      errors[key] = "佣金须为 0 至 1000 之间的万分比（最多 2 位小数）";
    } else if (minC === null) {
      errors[key] = "最低佣金须为非负金额（元，最多 4 位小数）";
    } else if (stamp === null || stamp > MAX_FEE_PPM) {
      errors[key] = "印花税须为 0 至 1000 之间的万分比（最多 2 位小数）";
    } else if (xfer === null || xfer > MAX_FEE_PPM) {
      errors[key] = "过户费须为 0 至 1000 之间的万分比（最多 2 位小数）";
    } else {
      parsed[key] = {
        commission_ppm: comm,
        min_commission_e4: minC,
        stamp_duty_ppm: stamp,
        transfer_fee_ppm: xfer,
      };
    }
  }
  if (Object.keys(errors).length > 0) {
    return { tiers: null, errors };
  }
  return {
    tiers: {
      stock: parsed.stock!,
      fund: parsed.fund!,
      bond: parsed.bond!,
    },
    errors,
  };
}

export function formatFeeTierSummary(t: FeeTierParamsInput): string {
  return `佣金 ${ppmToWanLabel(t.commission_ppm)} / 最低 ${e4ToYuanInput(t.min_commission_e4)}元 / 印花 ${ppmToWanLabel(t.stamp_duty_ppm)} / 过户 ${ppmToWanLabel(t.transfer_fee_ppm)}`;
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

/** 汇总未归属持仓只数、参考总市值与滞后标记。 */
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

/** 正向认领现金汇总 `Σ max(0, owner.cash_e4)`。 */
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

/** 构造划拨弹窗的转出方 / 转入方下拉项。 */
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

/** 计算「批量设置目标金额」计划（仅针对活跃成员）。上限与后端划拨一致：普通账户为剩余现金，两融账户为剩余可分配额度。 */
export function computeBatchTargetPlan(
  owners: readonly AllocOwnerView[],
  targets: Readonly<Record<string, string>>,
  assignableE4: number | null,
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
  const exceedsUnassigned = netDrawE4 > 0 && (assignableE4 === null || netDrawE4 > assignableE4);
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

/** 顺序非原子执行批量划拨，重试时绝不重发已成功行。 */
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
