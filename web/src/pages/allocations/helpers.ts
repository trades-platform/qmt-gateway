/* 共享账户分账前端纯函数辅助：元↔e4 精确字符串转换、正向认领守恒汇总、成员下拉项、批量目标划拨计划。 */

import type {
  AllocCreditSummaryView,
  AllocOwnerView,
  AllocUnassignedPosView,
  CreditEvidenceClass,
  CreditPreflightSuggestedCap,
  CreditThresholdsView,
} from "../../api/allocations";
import type { FeeScheduleView } from "../../api/strategies";
import { fmtE4 } from "../../lib/format";
import { formatStrategyLabel } from "../strategies/helpers";

export const UNASSIGNED_OWNER = "UNASSIGNED";
export const UNASSIGNED_OPTION_LABEL = "未归属余量（手工/新入金）";
export const CREDIT_PENDING_LABEL = "待核实";

export const CREDIT_ENABLE_ACK_BROKER = "确认启用两融共享分账";
export const CREDIT_ENABLE_ACK_TEST = "确认以测试凭证启用两融共享分账";

export const DEFAULT_CREDIT_THRESHOLDS: CreditThresholdsView = {
  block_bp: 15000,
  emergency_bp: 13000,
  warn_bp: 16000,
  margin_bp_default: 10000,
  buffer_e4: 0,
  due_warn_days: 7,
};

/** 从后端两融摘要（或 config.credit）解析维持担保比例阈值（修复 C4b N1，缺失时安全回退默认四线）。 */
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
    block_bp: pick(src.block_bp, DEFAULT_CREDIT_THRESHOLDS.block_bp),
    emergency_bp: pick(src.emergency_bp, DEFAULT_CREDIT_THRESHOLDS.emergency_bp),
    warn_bp: pick(src.warn_bp, DEFAULT_CREDIT_THRESHOLDS.warn_bp),
    margin_bp_default: pick(src.margin_bp_default, DEFAULT_CREDIT_THRESHOLDS.margin_bp_default),
    buffer_e4: pick(src.buffer_e4, DEFAULT_CREDIT_THRESHOLDS.buffer_e4),
    due_warn_days: pick(src.due_warn_days, DEFAULT_CREDIT_THRESHOLDS.due_warn_days),
  };
}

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
  blockBp = DEFAULT_CREDIT_THRESHOLDS.block_bp,
  warnBp = DEFAULT_CREDIT_THRESHOLDS.warn_bp,
): "ok" | "warn" | "danger" | "unknown" {
  if (bp === null || bp === undefined || !Number.isSafeInteger(bp)) {
    return "unknown";
  }
  if (bp < blockBp) return "danger";
  if (bp < warnBp) return "warn";
  return "ok";
}

/** 四线维持担保比例中文状态文案（按配置 emergency_bp / block_bp / warn_bp 判定）。 */
export function maintRatioLabel(
  bp: number | null | undefined,
  thresholds: Pick<CreditThresholdsView, "emergency_bp" | "block_bp" | "warn_bp"> = DEFAULT_CREDIT_THRESHOLDS,
): string {
  if (bp === null || bp === undefined || !Number.isSafeInteger(bp)) {
    return CREDIT_PENDING_LABEL;
  }
  if (bp < thresholds.emergency_bp) return "跌破紧急线";
  if (bp < thresholds.block_bp) return "低于阻断线";
  if (bp < thresholds.warn_bp) return "预警区间";
  return "正常";
}

/** 微秒时间戳 → 可读本地时间文案，空值或非法值返回「待核实」。 */
export function formatEpochUs(us: number | null | undefined): string {
  if (us === null || us === undefined || !Number.isFinite(us) || us <= 0) {
    return CREDIT_PENDING_LABEL;
  }
  const d = new Date(Math.trunc(us / 1000));
  if (Number.isNaN(d.getTime())) return CREDIT_PENDING_LABEL;
  const pad = (n: number): string => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

const CREDIT_PREFLIGHT_BLOCKER_ZH: Record<string, string> = {
  AGENT_OFFLINE: "交易端（Agent）未在线",
  SNAPSHOT_NOT_VALID: "未获取到有效两融夹读快照（请先执行全量对账）",
  SLO_PRESENT: "账户存在融券负债或非融资合约（当前仅支持融资业务）",
  ADOPT_UNIDENTIFIABLE: "存在缺少合约编号或本息字段异常的存量合约，无法安全承接",
  ACCOUNT_NOT_IDLE: "账户存在在途委托或未证明成交数量",
  ALREADY_ACTIVE: "账户已启用共享分账",
  ALREADY_ENABLING: "账户正处于启用过渡状态",
  ALREADY_DISABLING: "账户正处于停用过渡状态",
};

export function creditPreflightBlockerLabel(code: string): string {
  return CREDIT_PREFLIGHT_BLOCKER_ZH[code] ? `${CREDIT_PREFLIGHT_BLOCKER_ZH[code]}（${code}）` : code;
}

const CREDIT_SNAPSHOT_REASON_ZH: Record<string, string> = {
  missing_sandwich_digest: "尚未完成夹读对账，请先点击「立即全量对账」",
  sandwich_digest_mismatch: "夹读前后资金或合约发生变化，请稍后重试全量对账",
  FLOW_GAP: "尚未采集到连续资金流水水位，请先执行全量对账",
  flow_cutoff_missing: "缺少资金流水截止水位，请先执行全量对账",
  asset_missing: "尚未获取到柜台两融资产快照",
  asset_placeholder: "柜台资产快照尚未就绪（占位数据）",
  positions_missing: "尚未获取到柜台持仓快照",
  debts_missing: "尚未获取到柜台未结清合约快照",
  debts_degraded: "柜台未结清合约查询降级或异常",
  debts_source_invalid: "柜台合约来源不满足 get_unclosed_compacts 要求",
  Q5_debt_identity_mismatch: "柜台总负债与未结清合约本息合计不一致",
  Q1_maint_ratio_unit_suspect: "维持担保比例量纲疑似异常，请核对配置",
  SLO_DEBT_PRESENT: "检测到融券负债，不支持两融共享启用",
};

export function creditSnapshotReasonLabel(reason: string): string {
  return CREDIT_SNAPSHOT_REASON_ZH[reason] ? `${CREDIT_SNAPSHOT_REASON_ZH[reason]}（${reason}）` : reason;
}

const CREDIT_BIZ_ZH: Record<string, string> = {
  MARGIN_BUY: "融资买入 (27)",
  SELL_TO_REPAY: "卖券还款 (31)",
  DIRECT_REPAY: "直接还款 (32)",
  COLLATERAL_BUY: "担保品买入 (33)",
  COLLATERAL_SELL: "担保品卖出 (34)",
};

export function creditBizLabel(biz: string): string {
  return CREDIT_BIZ_ZH[biz] ?? biz;
}

export function creditFlowModeLabel(mode: string | null | undefined): string {
  if (mode === "snapshot_diff") return "夹读快照差分 (snapshot_diff)";
  if (mode === "broker_flow") return "券商实时流水 (broker_flow)";
  return mode ? mode : CREDIT_PENDING_LABEL;
}

export function creditSnapshotStatusLabel(status: string): string {
  if (status === "VALID") return "有效 (VALID)";
  if (status === "RETRY") return "待重试 (RETRY)";
  if (status === "BLOCK") return "阻断 (BLOCK)";
  return status;
}

const MAX_TEST_MODE_MS = 7 * 86_400_000;
const CLOCK_SKEW_MARGIN_MS = 60_000;

/** 计算测试模式到期时间（微秒），7 天上限预留 60 秒时钟偏移余量避免服务端边界拒绝。 */
export function computeTestModeExpiresUs(days: number, nowMs = Date.now()): number | null {
  if (!Number.isInteger(days) || days < 1 || days > 7) return null;
  const deltaMs = Math.min(days * 86_400_000, MAX_TEST_MODE_MS - CLOCK_SKEW_MARGIN_MS);
  return (nowMs + deltaMs) * 1000;
}

const CREDIT_CAP_SOURCE_ZH: Record<string, string> = {
  AUTO: "自动读取",
  RULE: "架构规则",
  DEFAULT_CONSERVATIVE: "保守默认",
  OPERATOR: "人工核验",
};

export function creditCapSourceLabel(src: string): string {
  return CREDIT_CAP_SOURCE_ZH[src] ?? src;
}

export interface CreditCapMeta {
  field: string;
  vc: string;
  label: string;
  kind: "select" | "bool" | "number" | "int" | "text";
  requiredForS1: boolean;
  options?: ReadonlyArray<{ value: string; label: string }>;
  hint: string;
}

export const CREDIT_CAP_META: readonly CreditCapMeta[] = [
  {
    field: "cash_formula",
    vc: "VC-1",
    label: "自有资金口径",
    kind: "select",
    requiredForS1: true,
    options: [
      { value: "available", label: "仅可用资金（保守）" },
      { value: "available_plus_frozen", label: "可用资金 + 冻结资金" },
    ],
    hint: "实盘确认券商可用资金是否已扣减在途冻结。",
  },
  {
    field: "cash_flow_atomic",
    vc: "VC-1",
    label: "资金流水与资产原子一致",
    kind: "bool",
    requiredForS1: false,
    hint: "夹读快照差分模式下强制关闭（否）。",
  },
  {
    field: "asset_trade_atomic",
    vc: "VC-2",
    label: "成交与资产快照原子一致",
    kind: "bool",
    requiredForS1: false,
    hint: "保守关闭（否）时对已成交未落账部分做保守扣减。",
  },
  {
    field: "maint_scale_verified",
    vc: "VC-2",
    label: "维持担保比例量纲系数",
    kind: "number",
    requiredForS1: true,
    hint: "1.0 表示倍数值（如 2.50 = 250%），0.01 表示百分数（如 250）。",
  },
  {
    field: "maint_zero_debt_sentinel_bp",
    vc: "VC-2",
    label: "零负债维保哨兵值（基点，可选）",
    kind: "int",
    requiredForS1: false,
    hint: "零负债时柜台返回的哨兵值（如无留空）。",
  },
  {
    field: "margin_ratio_source",
    vc: "VC-3",
    label: "保证金比例来源（可选）",
    kind: "text",
    requiredForS1: false,
    hint: "填 broker 或核验口径，未核验时按 100% 保证金保守拦截 27。",
  },
  {
    field: "debt_includes_interest",
    vc: "VC-4",
    label: "券商总负债口径是否含利息",
    kind: "bool",
    requiredForS1: true,
    hint: "须核对柜台 total_debt 与未结清合约本息合计一致。",
  },
  {
    field: "auto_repay_34",
    vc: "VC-5",
    label: "担保品卖出 (34) 自动抵债行为（可选）",
    kind: "select",
    requiredForS1: false,
    options: [
      { value: "", label: "未核验（暂不放行 34）" },
      { value: "NEVER", label: "从不自动抵债（放行 34）" },
      { value: "ALWAYS", label: "总是自动抵债（拦截 34）" },
      { value: "CONDITIONAL", label: "条件自动抵债（拦截 34）" },
    ],
    hint: "仅确认 NEVER 后才允许普通担保品卖出（34）。",
  },
  {
    field: "contract_link_key",
    vc: "VC-6a",
    label: "合约归因关联键",
    kind: "text",
    requiredForS1: true,
    hint: "默认 single_flight（单飞锁确定性归因）。",
  },
  {
    field: "repay_cash_encoding",
    vc: "VC-7",
    label: "直接还款 (32) 金额编码方式",
    kind: "text",
    requiredForS1: true,
    hint: "须与下单配置 orders.direct_repay_encoding 一致。",
  },
  {
    field: "fee_mode",
    vc: "VC-8",
    label: "融资买入费用归属（可选）",
    kind: "select",
    requiredForS1: false,
    options: [
      { value: "", label: "未核验" },
      { value: "CASH", label: "自有现金扣费 (CASH)" },
      { value: "FINANCED", label: "计入融资本金 (FINANCED)" },
    ],
    hint: "核实融资买入佣金/规费是从自有资金扣除还是计入负债。",
  },
  {
    field: "repay_sell_order",
    vc: "VC-9",
    label: "卖券还款 (31) 冲减顺序（可选）",
    kind: "text",
    requiredForS1: false,
    hint: "例如 FIFO；若已核验 VC-7 则此项可留空。",
  },
  {
    field: "flow_mode",
    vc: "VC-10",
    label: "流水监测模式",
    kind: "select",
    requiredForS1: true,
    options: [
      { value: "snapshot_diff", label: "夹读快照差分 (snapshot_diff)" },
      { value: "broker_flow", label: "券商实时流水 (broker_flow)" },
    ],
    hint: "生产默认采用夹读快照差分模式。",
  },
  {
    field: "flow_retention_days",
    vc: "VC-10",
    label: "对账流水保留天数",
    kind: "int",
    requiredForS1: true,
    hint: "必须为正整数（默认 30 天）。",
  },
  {
    field: "external_identify",
    vc: "VC-11",
    label: "支持识别外部挂撤单",
    kind: "bool",
    requiredForS1: true,
    hint: "启用后可按备注前缀识别非本网关外部委托。",
  },
  {
    field: "exclusive_broker_entry",
    vc: "VC-11",
    label: "独占交易入口声明",
    kind: "bool",
    requiredForS1: true,
    hint: "声明该账户仅通过本网关交易，不在券商客户端手工操作。",
  },
  {
    field: "recovery_retention_days",
    vc: "VC-12",
    label: "故障恢复补核窗口天数",
    kind: "int",
    requiredForS1: true,
    hint: "必须为正整数（默认 30 天）。",
  },
];

export interface CreditCapDraftRow {
  field: string;
  valueStr: string;
  evidenceClass: CreditEvidenceClass;
  evidenceKey: string;
  validUntilDate: string; // YYYY-MM-DD（留空表示不设单独到期日；TEST 项自动对齐 test_mode.expires_us）
}

function capValueToStr(val: unknown): string {
  if (val === null || val === undefined) return "";
  if (typeof val === "boolean") return val ? "true" : "false";
  return String(val);
}

/** 从预检 suggested_caps 或现有 caps_json 构造向导/编辑器的初始能力凭证草稿。 */
export function initCreditCapDrafts(opts: {
  suggested?: Record<string, CreditPreflightSuggestedCap> | null;
  existingCaps?: Record<string, unknown> | null;
  defaultEvidenceKey?: string;
}): Record<string, CreditCapDraftRow> {
  const out: Record<string, CreditCapDraftRow> = {};
  const fallbackKey = opts.defaultEvidenceKey ?? "broker-check-01";
  for (const meta of CREDIT_CAP_META) {
    const ex = opts.existingCaps?.[meta.field];
    if (ex && typeof ex === "object" && "value" in ex) {
      const rec = ex as Record<string, unknown>;
      const vu = typeof rec.valid_until === "number" && rec.valid_until > 0
        ? new Date(Math.trunc(rec.valid_until / 1000)).toISOString().slice(0, 10)
        : "";
      out[meta.field] = {
        field: meta.field,
        valueStr: capValueToStr(rec.value),
        evidenceClass: rec.evidence_class === "TEST" ? "TEST" : "BROKER",
        evidenceKey: typeof rec.evidence_key === "string" ? rec.evidence_key : fallbackKey,
        validUntilDate: vu,
      };
      continue;
    }
    const sug = opts.suggested?.[meta.field];
    const vStr = sug ? capValueToStr(sug.value) : "";
    out[meta.field] = {
      field: meta.field,
      valueStr: vStr,
      evidenceClass: "BROKER",
      evidenceKey: vStr !== "" ? fallbackKey : "",
      validUntilDate: "",
    };
  }
  return out;
}

export interface BuiltCreditCapsResult {
  caps: Record<string, unknown>;
  hasTestEvidence: boolean;
  testFields: string[];
  errors: string[];
}

/** 将能力草稿序列化为后端可接受的 caps 对象（用于 POST /credit/enable 或 PUT /credit/caps，绝不写入 credit_enabled）。 */
export function buildCreditCapsPayload(
  drafts: Readonly<Record<string, CreditCapDraftRow>>,
  opts: { testExpiresUs?: number | null } = {},
): BuiltCreditCapsResult {
  const caps: Record<string, unknown> = {};
  const testFields: string[] = [];
  const errors: string[] = [];

  for (const meta of CREDIT_CAP_META) {
    const row = drafts[meta.field];
    if (!row) continue;
    const raw = row.valueStr.trim();
    if (raw === "") {
      if (meta.requiredForS1) {
        errors.push(`${meta.vc} ${meta.label} 为 S1 必填项`);
      }
      continue;
    }

    let parsed: unknown = raw;
    if (meta.kind === "bool") {
      if (raw !== "true" && raw !== "false") {
        errors.push(`${meta.vc} ${meta.label} 必须为 是/否`);
        continue;
      }
      parsed = raw === "true";
    } else if (meta.kind === "int") {
      if (!/^-?\d+$/.test(raw)) {
        errors.push(`${meta.vc} ${meta.label} 必须为整数`);
        continue;
      }
      parsed = Number.parseInt(raw, 10);
    } else if (meta.kind === "number") {
      const n = Number(raw);
      if (!Number.isFinite(n) || n <= 0) {
        errors.push(`${meta.vc} ${meta.label} 必须为正数`);
        continue;
      }
      parsed = n;
    }

    const evKey = row.evidenceKey.trim();
    if (!evKey) {
      errors.push(`${meta.vc} ${meta.label} 缺少凭证编号 (evidence_key)`);
      continue;
    }

    let validUntil: number | null = null;
    if (row.validUntilDate.trim()) {
      const tsMs = Date.parse(`${row.validUntilDate.trim()}T23:59:59Z`);
      if (Number.isNaN(tsMs)) {
        errors.push(`${meta.vc} ${meta.label} 有效期格式非法`);
        continue;
      }
      validUntil = tsMs * 1000;
    }

    if (row.evidenceClass === "TEST") {
      testFields.push(meta.field);
      const exp = opts.testExpiresUs ?? null;
      if (exp !== null && exp > 0) {
        validUntil = validUntil !== null ? Math.min(validUntil, exp) : exp;
      }
    }

    caps[meta.field] = {
      value: parsed,
      evidence_key: evKey,
      evidence_class: row.evidenceClass,
      valid_until: validUntil,
    };
  }

  const flowVal = (caps.flow_mode as { value?: unknown } | undefined)?.value;
  const atomicVal = (caps.cash_flow_atomic as { value?: unknown } | undefined)?.value;
  if (flowVal === "snapshot_diff" && atomicVal === true) {
    errors.push("夹读快照差分模式 (snapshot_diff) 下，资金流水原子一致必须为「否」");
  }
  const flowDays = (caps.flow_retention_days as { value?: unknown } | undefined)?.value;
  if (typeof flowDays === "number" && flowDays <= 0) {
    errors.push("VC-10 对账流水保留天数必须为正整数");
  }
  const recDays = (caps.recovery_retention_days as { value?: unknown } | undefined)?.value;
  if (typeof recDays === "number" && recDays <= 0) {
    errors.push("VC-12 故障恢复补核窗口天数必须为正整数");
  }
  const extId = (caps.external_identify as { value?: unknown } | undefined)?.value;
  const exclEntry = (caps.exclusive_broker_entry as { value?: unknown } | undefined)?.value;
  if (extId !== true || exclEntry !== true) {
    errors.push("VC-11 启用 S1 要求「支持识别外部挂撤单」与「独占交易入口声明」均为「是」");
  }

  return {
    caps,
    hasTestEvidence: testFields.length > 0,
    testFields,
    errors,
  };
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
