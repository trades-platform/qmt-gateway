/* 账户声明发现与映射审批纯逻辑与表单校验（Issue #40，T-121S 安全不变量 #1–#4）。 */

import { ApiHttpError } from "../api/client";
import type {
  AccountMappingView,
  AccountType,
  EffectiveDiscoveryStatus,
  LastRegisterState,
} from "../api/types";
import type { TagTone } from "../ui/Tag";

export const ACCOUNT_ID_RE = /^[a-z0-9_]{1,32}$/;
export const OPERATOR_RE = /^[A-Za-z0-9_.@-]{1,32}$/;
export const REPAY_SYMBOL_RE = /^[0-9A-Za-z._]{0,16}$/;
export const MAX_NOTE_LEN = 200;

const OPERATOR_STORAGE_KEY = "qgw.operator";

export function loadSavedOperator(): string {
  try {
    return sessionStorage.getItem(OPERATOR_STORAGE_KEY) ?? "";
  } catch {
    return "";
  }
}

export function saveOperator(operator: string): void {
  const trimmed = operator.trim();
  if (!trimmed) return;
  try {
    sessionStorage.setItem(OPERATOR_STORAGE_KEY, trimmed);
  } catch {
    /* ignore */
  }
}

export interface ApproveFormState {
  accountId: string;
  /** 不变量 #2：初始必为 null，严禁预填 Agent 声明值。 */
  accountType: AccountType | null;
  confirmAccountType: AccountType | null;
  ackTypeMismatch: boolean;
  directRepaySymbol: string;
  operator: string;
  note: string;
}

export function initialApproveForm(operator = ""): ApproveFormState {
  return {
    accountId: "",
    accountType: null,
    confirmAccountType: null,
    ackTypeMismatch: false,
    directRepaySymbol: "",
    operator,
    note: "",
  };
}

export function isTypeMismatch(
  selected: AccountType | null,
  reportedTypes: readonly string[],
): boolean {
  return selected !== null && reportedTypes.length > 0 && !reportedTypes.includes(selected);
}

export function validateApproveForm(
  form: ApproveFormState,
  reportedTypes: readonly string[],
): string[] {
  const errs: string[] = [];
  const aid = form.accountId.trim();
  if (!ACCOUNT_ID_RE.test(aid)) {
    errs.push("逻辑账户 ID 须匹配 ^[a-z0-9_]{1,32}$");
  }
  if (form.accountType === null) {
    errs.push("请手动选择账户类型（STOCK / CREDIT）");
  }
  if (form.confirmAccountType === null) {
    errs.push("请再次选择以双重确认账户类型");
  } else if (form.accountType !== null && form.accountType !== form.confirmAccountType) {
    errs.push("两次选择的账户类型不一致");
  }
  if (isTypeMismatch(form.accountType, reportedTypes) && !form.ackTypeMismatch) {
    errs.push("所选类型与 Agent 声明值不同，请勾选覆盖确认");
  }
  const repay = form.directRepaySymbol.trim();
  if (repay && form.accountType !== "CREDIT") {
    errs.push("仅 CREDIT 账户允许配置 direct_repay_symbol");
  } else if (!REPAY_SYMBOL_RE.test(repay)) {
    errs.push("direct_repay_symbol 格式非法（仅允许字母/数字/._，最多 16 字符）");
  }
  if (!OPERATOR_RE.test(form.operator.trim())) {
    errs.push("操作人须匹配 ^[A-Za-z0-9_.@-]{1,32}$");
  }
  if (form.note.trim().length > MAX_NOTE_LEN) {
    errs.push(`备注长度不得超过 ${MAX_NOTE_LEN} 字符`);
  }
  return errs;
}

export interface ModifyFormState {
  changeType: boolean;
  /** 仅当开启修改类型时由人工手动选择，严禁预填。 */
  accountType: AccountType | null;
  confirmAccountType: AccountType | null;
  ackTypeChange: boolean;
  directRepaySymbol: string;
  operator: string;
  note: string;
}

export function initialModifyForm(mapping: AccountMappingView, operator = ""): ModifyFormState {
  return {
    changeType: false,
    accountType: null,
    confirmAccountType: null,
    ackTypeChange: false,
    directRepaySymbol: mapping.direct_repay_symbol,
    operator,
    note: "",
  };
}

export function validateModifyForm(form: ModifyFormState, mapping: AccountMappingView): string[] {
  const errs: string[] = [];
  const effectiveType: AccountType = form.changeType && form.accountType ? form.accountType : mapping.account_type;
  const repay = form.directRepaySymbol.trim();
  const repayChanged = repay !== mapping.direct_repay_symbol;

  if (form.changeType) {
    if (mapping.effective) {
      errs.push("映射已生效进入 accounts 表，不可原地修改账户类型");
    }
    if (form.accountType === null) {
      errs.push("请手动选择新账户类型");
    }
    if (form.confirmAccountType === null) {
      errs.push("请再次选择以双重确认新账户类型");
    } else if (form.accountType !== null && form.accountType !== form.confirmAccountType) {
      errs.push("两次选择的账户类型不一致");
    }
    if (form.accountType !== null && form.accountType !== mapping.account_type && !form.ackTypeChange) {
      errs.push("变更账户类型须勾选风险确认");
    }
  } else if (!repayChanged) {
    errs.push("未做任何字段修改");
  }

  if (repay && effectiveType !== "CREDIT") {
    errs.push("仅 CREDIT 账户允许配置 direct_repay_symbol");
  } else if (!REPAY_SYMBOL_RE.test(repay)) {
    errs.push("direct_repay_symbol 格式非法");
  }

  if (!OPERATOR_RE.test(form.operator.trim())) {
    errs.push("操作人须匹配 ^[A-Za-z0-9_.@-]{1,32}$");
  }
  if (form.note.trim().length > MAX_NOTE_LEN) {
    errs.push(`备注长度不得超过 ${MAX_NOTE_LEN} 字符`);
  }
  return errs;
}

export function suggestAccountId(
  provider: string,
  accountType: AccountType,
  brokerAccountId: string,
): string {
  const prov = provider.toLowerCase().replace(/[^a-z0-9_]/g, "");
  const tail = brokerAccountId.replace(/[^a-zA-Z0-9]/g, "").slice(-4).toLowerCase() || "01";
  const raw = `${prov || "acct"}_${accountType.toLowerCase()}_${tail}`;
  return raw.slice(0, 32);
}

export function effectiveStatusMeta(status: EffectiveDiscoveryStatus): { label: string; tone: TagTone } {
  switch (status) {
    case "PENDING":
      return { label: "待映射", tone: "warn" };
    case "IGNORED":
      return { label: "已忽略", tone: "default" };
    case "CONFIGURED":
      return { label: "已在 YAML 配置", tone: "ok" };
    case "APPROVED_PENDING_RESTART":
      return { label: "已审批·待重启生效", tone: "accent" };
    case "APPROVED_ACTIVE":
      return { label: "已审批·已生效", tone: "ok" };
  }
}

export function lastRegisterMeta(
  state: LastRegisterState,
  missing: number,
  unexpected: number,
): { label: string; tone: TagTone } {
  switch (state) {
    case "ACCEPTED":
      return { label: "已对齐（注册通过）", tone: "ok" };
    case "REJECTED_ACCOUNT_MISMATCH":
      return { label: `集合不匹配被拒（多报 ${unexpected} / 少报 ${missing}）`, tone: "warn" };
    case "NONE":
      return { label: "尚未注册", tone: "default" };
  }
}

export function formatTsUs(tsUs: number | null | undefined): string {
  if (tsUs === null || tsUs === undefined || tsUs <= 0) return "--";
  const d = new Date(Math.trunc(tsUs / 1000));
  if (Number.isNaN(d.getTime())) return "--";
  const pad = (n: number): string => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

export interface FormattedConflictError {
  message: string;
  code: string;
  reason?: string;
  historicalAccountId?: string;
  historicalAgentId?: string;
  refs?: string[];
}

export function formatApiConflictError(err: unknown): FormattedConflictError {
  if (!(err instanceof ApiHttpError)) {
    return {
      code: "E_INTERNAL",
      message: err instanceof Error ? err.message : "请求失败",
    };
  }
  const data = (err.data && typeof err.data === "object" ? err.data : {}) as Record<string, unknown>;
  const reason = typeof data.reason === "string" ? data.reason : undefined;

  if (err.code === "E_SAFE_MODE") {
    return {
      code: err.code,
      reason,
      message: "网关数据库当前处于 SAFE_MODE（只读保护），已拒绝全部写入与审批操作。",
    };
  }
  if (err.code === "E_CONFLICT") {
    switch (reason) {
      case "stale_version":
        return { code: err.code, reason, message: "数据版本已变更（可能被其他操作人修改），请刷新后重试。" };
      case "not_pending":
        return { code: err.code, reason, message: "当前记录状态已变化，无法执行该操作，请刷新列表。" };
      case "already_mapped":
        return { code: err.code, reason, message: "该 Agent 下的此资金账号已被映射，不可重复审批。" };
      case "account_id_taken":
        return { code: err.code, reason, message: "逻辑账户 ID 已被占用，请更换其他 ID。" };
      case "physical_taken": {
        const otherAcc = typeof data.account_id === "string" ? data.account_id : "?";
        const otherAg = typeof data.agent_id === "string" ? data.agent_id : "?";
        return {
          code: err.code,
          reason,
          message: `同券商物理账户已被 ${otherAg} 的逻辑账户 ${otherAcc} 占用（禁止跨 Agent 重复映射）。`,
        };
      }
      case "account_id_history_conflict":
        return {
          code: err.code,
          reason,
          message: "该逻辑账户 ID 在 accounts 历史表中绑定了不同的四元组，请换用新 ID。",
        };
      case "physical_history_conflict": {
        const histId = typeof data.historical_account_id === "string" ? data.historical_account_id : "";
        const histAg = typeof data.historical_agent_id === "string" ? data.historical_agent_id : "";
        return {
          code: err.code,
          reason,
          historicalAccountId: histId || undefined,
          historicalAgentId: histAg || undefined,
          message: `该物理账户在历史台账中已绑定逻辑账户 ${histId || "（未知）"}（Agent: ${histAg || "?"}），为保持台账连续性必须复用原逻辑账户 ID。`,
        };
      }
      case "config_owned":
        return { code: err.code, reason, message: "该账户由 gateway.yaml 静态管理，工作台只读不可修改。" };
      case "mapping_effective":
        return { code: err.code, reason, message: "该映射已激活进入 accounts 表，禁止原地修改账户类型。" };
      case "has_history":
        return { code: err.code, reason, message: "该账户已有历史委托或成交记录，禁止原地修改账户类型。" };
      case "open_orders":
        return { code: err.code, reason, message: "该账户尚有未终态委托，请先撤单或等待终态后再撤销映射。" };
      case "referenced_by_config": {
        const refs = Array.isArray(data.refs) ? data.refs.filter((x): x is string => typeof x === "string") : [];
        return {
          code: err.code,
          reason,
          refs,
          message: `该账户仍被 gateway.yaml 引用（${refs.join(", ") || "strategies/risk"}），请先清理 YAML 引用后再撤销。`,
        };
      }
    }
  }
  if (err.code === "E_INVALID_PARAM") {
    switch (reason) {
      case "type_confirmation_mismatch":
        return { code: err.code, reason, message: "两次确认的账户类型不一致，请重新核对。" };
      case "type_mismatch_unacknowledged":
        return { code: err.code, reason, message: "所选类型与 Agent 声明值不一致，须显式勾选确认。" };
      case "invalid_account_id":
        return { code: err.code, reason, message: "逻辑账户 ID 格式非法（须匹配 ^[a-z0-9_]{1,32}$）。" };
      case "invalid_operator":
        return { code: err.code, reason, message: "操作人标识非法（须匹配 ^[A-Za-z0-9_.@-]{1,32}$）。" };
      case "config_validation":
        return { code: err.code, reason, message: `候选配置校验失败：${err.message}` };
    }
  }
  return { code: err.code, reason, message: `${err.code}: ${err.message}` };
}
