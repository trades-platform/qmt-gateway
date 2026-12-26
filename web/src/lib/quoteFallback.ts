/* 备用行情（TickFlow）设置：表单换算与校验、请求体构造、错误分流与状态文案。界面用秒，接口用毫秒。 */

import { ApiHttpError } from "../api/client";
import type {
  FallbackStatus,
  TickflowConfig,
  TickflowSettings,
  TickflowTestReq,
  TickflowTestResult,
  TickflowUpdateReq,
} from "../api/systemSettings";
import type { QuoteFallbackHealth } from "../api/types";

export type NumericField = Exclude<keyof TickflowConfig, "enabled" | "base_url">;
export type FormField = NumericField | "base_url" | "api_key";

export interface NumericFieldSpec {
  key: NumericField;
  label: string;
  unit: "秒" | "个";
  min: number;
  max: number;
  hint: string;
}

export const NUMERIC_FIELDS: readonly NumericFieldSpec[] = [
  { key: "link_down_debounce_ms", label: "断线等待", unit: "秒", min: 1, max: 120, hint: "QMT 断线超过此时间才切换" },
  { key: "stall_timeout_ms", label: "停更判定", unit: "秒", min: 5, max: 300, hint: "连续竞价中多久没有新行情视为停更" },
  { key: "recover_stable_ms", label: "恢复稳定时间", unit: "秒", min: 5, max: 600, hint: "QMT 恢复后稳定多久再切回" },
  { key: "poll_interval_ms", label: "刷新间隔", unit: "秒", min: 1, max: 8, hint: "备用期间多久拉取一次行情" },
  { key: "request_timeout_ms", label: "请求超时", unit: "秒", min: 1, max: 15, hint: "单次请求最长等待时间" },
  { key: "batch_size", label: "单批标的数", unit: "个", min: 1, max: 200, hint: "每次请求的标的数量上限" },
];

export interface TickflowForm {
  enabled: boolean;
  baseUrl: string;
  /** 新密钥；留空表示保留已存密钥。 */
  apiKey: string;
  clearKey: boolean;
  numbers: Record<NumericField, string>;
}

function scale(spec: NumericFieldSpec): number {
  return spec.unit === "秒" ? 1000 : 1;
}

export function settingsToForm(s: TickflowSettings): TickflowForm {
  const numbers = {} as Record<NumericField, string>;
  for (const f of NUMERIC_FIELDS) numbers[f.key] = String(s.config[f.key] / scale(f));
  return { enabled: s.config.enabled, baseUrl: s.config.base_url, apiKey: "", clearKey: false, numbers };
}

/** 规范化为 `https://host[:port]`；不合法返回 null。 */
export function normalizeOrigin(raw: string): string | null {
  const text = raw.trim();
  if (!/^https:\/\//i.test(text) || /[\s@?#%\\]/.test(text)) return null;
  try {
    const url = new URL(text);
    return url.pathname === "/" ? url.origin : null;
  } catch {
    return null;
  }
}

/** 已存密钥只能发往它录入时的服务地址；地址变化（或已存设置损坏）时须重新输入。 */
export function needsKeyReentry(form: TickflowForm, saved: TickflowSettings): boolean {
  if (!saved.has_api_key || form.clearKey || form.apiKey.trim() !== "") return false;
  const origin = normalizeOrigin(form.baseUrl);
  return !saved.config_valid || (origin !== null && origin !== normalizeOrigin(saved.config.base_url));
}

export interface ParsedForm {
  config: TickflowConfig | null;
  errors: Partial<Record<FormField, string>>;
}

export function parseForm(form: TickflowForm, saved: TickflowSettings): ParsedForm {
  const errors: ParsedForm["errors"] = {};
  const origin = normalizeOrigin(form.baseUrl);
  if (origin === null) errors.base_url = "请输入 https:// 开头的服务地址，不含路径和参数";

  const key = form.apiKey.trim();
  if (key !== "" && !/^[\x21-\x7e]{8,256}$/.test(key)) {
    errors.api_key = "API Key 应为 8–256 个英文字符，中间不能有空格";
  } else if (needsKeyReentry(form, saved)) {
    errors.api_key = "更换服务地址后需重新输入 API Key";
  } else if (form.enabled && key === "" && (!saved.has_api_key || form.clearKey)) {
    errors.api_key = "启用前请填写 API Key";
  }

  const values = {} as Record<NumericField, number>;
  for (const f of NUMERIC_FIELDS) {
    const text = form.numbers[f.key].trim();
    const value = Math.round(Number(text) * scale(f));
    const shape = f.unit === "秒" ? /^\d+(\.\d{1,3})?$/ : /^\d+$/;
    if (!shape.test(text) || value < f.min * scale(f) || value > f.max * scale(f)) {
      errors[f.key] = `请输入 ${f.min}–${f.max}`;
    }
    values[f.key] = value;
  }
  if (Object.keys(errors).length > 0 || origin === null) return { config: null, errors };
  return { config: { enabled: form.enabled, base_url: origin, ...values }, errors };
}

export function isDirty(form: TickflowForm, saved: TickflowSettings): boolean {
  return JSON.stringify(form) !== JSON.stringify(settingsToForm(saved));
}

export function buildUpdateReq(
  config: TickflowConfig,
  form: TickflowForm,
  saved: TickflowSettings,
  confirmDisableActive = false,
): TickflowUpdateReq {
  const key = form.apiKey.trim();
  return {
    expected_version: saved.version,
    config,
    ...(key !== "" ? { api_key: key } : form.clearKey ? { clear_api_key: true } : {}),
    ...(confirmDisableActive ? { confirm_disable_active: true } : {}),
  };
}

/** 测试连接用当前表单值；不满足条件时返回原因。 */
export function buildTestReq(form: TickflowForm, saved: TickflowSettings): TickflowTestReq | string {
  const { errors } = parseForm(form, saved);
  if (errors.base_url) return errors.base_url;
  if (errors.api_key) return errors.api_key;
  const key = form.apiKey.trim();
  if (key === "" && !saved.has_api_key) return "请先填写 API Key";
  if (errors.request_timeout_ms) return `请求超时：${errors.request_timeout_ms} 秒`;
  return {
    base_url: normalizeOrigin(form.baseUrl) ?? form.baseUrl,
    ...(key !== "" ? { api_key: key } : {}),
    request_timeout_ms: Math.round(Number(form.numbers.request_timeout_ms) * 1000),
  };
}

export type SaveFailure =
  | { kind: "confirm_disable" }
  | { kind: "stale" }
  | { kind: "field"; field: FormField; msg: string }
  | { kind: "other"; msg: string };

function errorData(err: ApiHttpError): Record<string, unknown> {
  return err.data !== null && typeof err.data === "object" ? (err.data as Record<string, unknown>) : {};
}

export function describeError(err: unknown): string {
  if (!(err instanceof ApiHttpError)) return "无法连接 Gateway，请检查网络后重试。";
  if (err.code === "E_SAFE_MODE") return "Gateway 处于安全模式（SAFE_MODE），暂时不能修改设置。请先排除数据库故障。";
  if (err.status === 429) return "操作过于频繁，请等待几秒后重试。";
  return `${err.message}（${err.code}）`;
}

export function classifySaveError(err: unknown): SaveFailure {
  if (err instanceof ApiHttpError) {
    const { reason, field } = errorData(err);
    if (err.status === 409 && reason === "standby_active") return { kind: "confirm_disable" };
    if (err.status === 409 && reason === "stale_version") return { kind: "stale" };
    if (err.status === 422) {
      if (reason === "api_key_reentry_required") {
        return { kind: "field", field: "api_key", msg: "更换服务地址后需重新输入 API Key" };
      }
      if (reason === "api_key_required") return { kind: "field", field: "api_key", msg: "启用前请填写 API Key" };
      if (field === "base_url" || field === "api_key" || NUMERIC_FIELDS.some((f) => f.key === field)) {
        return { kind: "field", field: field as FormField, msg: "服务端未接受该值，请检查后重试" };
      }
    }
  }
  return { kind: "other", msg: describeError(err) };
}

/* ---------- 状态与测试结果文案 ---------- */

export type StatusTone = "ok" | "warn" | "danger" | "muted";

const OFF_REASON: Record<string, string> = {
  disabled: "保存启用后，QMT 行情中断时会自动切换。",
  missing_api_key: "已启用，但缺少 API Key，不会切换。",
  invalid_settings: "已保存的设置无法读取，请重新填写并保存。",
  no_source_agents: "Gateway 未配置 QMT 行情源（quotes.source_agents），备用行情不会工作。",
};
const SWITCH_REASON: Record<string, string> = {
  link_down: "QMT 断线",
  feed_stalled: "QMT 行情停更",
  push_stalled: "QMT 行情推送中断",
};
const SOURCE_ERROR: Record<string, string> = {
  auth: "API Key 无效",
  permission: "套餐没有此权限",
  rate_limited: "请求过于频繁",
  bad_request: "请求未被接受",
  transient: "网络或服务异常",
  no_data: "没有返回该标的的行情",
};

export function sourceErrorText(kind: string | null): string {
  return kind === null ? "" : (SOURCE_ERROR[kind] ?? kind);
}

export function switchReasonText(reason: string | null): string {
  return reason === null ? "" : (SWITCH_REASON[reason] ?? reason);
}

export function describeStatus(s: FallbackStatus): { tone: StatusTone; label: string; detail: string } {
  switch (s.state) {
    case "OFF":
      return {
        tone: s.off_reason === "disabled" ? "muted" : "warn",
        label: "未启用",
        detail: OFF_REASON[s.off_reason ?? "disabled"] ?? "",
      };
    case "SUSPECT":
      return { tone: "warn", label: "正在确认", detail: "QMT 行情可能中断，确认后会自动切换。" };
    case "ACTIVE":
      return { tone: "warn", label: "备用行情", detail: "实盘下单已暂停，撤单不受影响。" };
    case "RECOVERING": {
      const secs = Math.ceil((s.recover_remaining_ms ?? 0) / 1000);
      return { tone: "warn", label: "正在恢复", detail: `QMT 已恢复，约 ${secs} 秒后切回。实盘下单仍暂停。` };
    }
    default:
      return s.primary_agent_id === null
        ? { tone: "muted", label: "QMT 未连接", detail: "非交易时段或 Gateway 刚启动时不会切换。" }
        : { tone: "ok", label: "主行情正常", detail: "备用行情待命，不产生请求。" };
  }
}

/** 顶栏提示；null 表示无需提示。 */
export function standbyNotice(fb: QuoteFallbackHealth): { tone: "warn" | "danger"; text: string } | null {
  if (!fb.trade_blocked) return null;
  if (fb.source_health === "auth_failed" || fb.source_health === "degraded") {
    return { tone: "danger", text: "QMT 与 TickFlow 行情均异常，实盘下单已暂停" };
  }
  if (fb.state === "RECOVERING") return { tone: "warn", text: "QMT 行情正在恢复，稳定后自动切回，实盘下单仍暂停" };
  return { tone: "warn", text: "当前使用 TickFlow 备用行情，实盘下单已暂停" };
}

/** 用「成交额 ÷ 最新价 ÷ 成交量」估算每单位成交量对应的股数：约 1 为股，约 100 为手。 */
export function inferVolumeUnit(
  amountE4: number | null,
  lastE4: number | null,
  volume: number | null,
): "股" | "手" | "无法判断" {
  if (!amountE4 || !lastE4 || !volume) return "无法判断";
  const shares = amountE4 / lastE4 / volume;
  if (shares > 0.7 && shares < 1.4) return "股";
  if (shares > 70 && shares < 140) return "手";
  return "无法判断";
}

export function describeTest(r: TickflowTestResult): { tone: "ok" | "warn" | "danger"; text: string } {
  if (!r.ok) return { tone: "danger", text: `连接失败：${sourceErrorText(r.quotes.error)}` };
  if (!r.depth.ok) {
    return { tone: "warn", text: `行情可用，五档不可用（${sourceErrorText(r.depth.error)}），备用期间只有最新价` };
  }
  return { tone: "ok", text: "连接成功，行情与五档均可用" };
}
