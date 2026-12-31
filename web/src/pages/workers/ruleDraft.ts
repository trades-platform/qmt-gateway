/* 触发规则的编辑草稿：定点与周期的内容都保留，提交时只取选中的方式。 */

import type { RuleDays, TaskSettings, TriggerRule } from "../../api/workers";

export const MAX_RULES = 8;
export const UNIT_SECONDS = { s: 1, m: 60, h: 3600 } as const;
export type IntervalUnit = keyof typeof UNIT_SECONDS;
export type DateMode = "any" | "weekdays" | "month_days";

export interface RuleDraft {
  key: number;
  kind: TriggerRule["kind"];
  times: string[];
  every: string;
  unit: IntervalUnit;
  windows: [string, string][];
  days: RuleDays;
  dateMode: DateMode;
  weekdays: number[];
  monthDays: number[];
}

let nextKey = 1;

export function newRule(): RuleDraft {
  return {
    key: nextKey++,
    kind: "times",
    times: [""],
    every: "5",
    unit: "m",
    windows: [],
    days: "all",
    dateMode: "any",
    weekdays: [],
    monthDays: [],
  };
}

export function draftOf(rule: TriggerRule): RuleDraft {
  if (rule.kind === "eod") return { ...newRule(), kind: "eod" };
  const base: RuleDraft = {
    ...newRule(),
    kind: rule.kind,
    days: rule.days,
    dateMode: rule.weekdays.length > 0 ? "weekdays" : rule.month_days.length > 0 ? "month_days" : "any",
    weekdays: rule.weekdays,
    monthDays: rule.month_days,
  };
  if (rule.kind === "times") return { ...base, times: [...rule.times] };
  const unit = (["h", "m", "s"] as const).find((u) => rule.every_s % UNIT_SECONDS[u] === 0)!;
  return { ...base, every: String(rule.every_s / UNIT_SECONDS[unit]), unit, windows: rule.windows.map(([a, b]) => [a, b]) };
}

/** 宽松输入归一为 HH:MM：`9:00`、`0900`、全角冒号；无法识别时原样返回，由网关给出错误。 */
export function normalizeTime(text: string): string {
  const t = text.trim().replace("：", ":");
  const m = /^(\d{1,2}):(\d{2})$/.exec(t) ?? /^(\d{2})(\d{2})$/.exec(t);
  return m ? `${m[1]!.padStart(2, "0")}:${m[2]}` : t;
}

export function ruleOf(d: RuleDraft): TriggerRule {
  if (d.kind === "eod") return { kind: "eod" };
  const dates = {
    days: d.days,
    weekdays: d.dateMode === "weekdays" ? d.weekdays : [],
    month_days: d.dateMode === "month_days" ? d.monthDays : [],
  };
  if (d.kind === "times") return { kind: "times", times: d.times.map(normalizeTime).filter(Boolean), ...dates };
  return {
    kind: "every",
    every_s: Math.round(Number(d.every) * UNIT_SECONDS[d.unit]) || 0,
    windows: d.windows.map(([a, b]) => [normalizeTime(a), normalizeTime(b)]),
    ...dates,
  };
}

/** 选了「每周」或「每月」却没有勾选日期时，网关会当作不限制，因此要在提交前拦住。 */
export function draftProblem(rules: readonly RuleDraft[]): string | null {
  for (const [i, d] of rules.entries()) {
    if (d.kind === "eod") continue;
    if ((d.dateMode === "weekdays" && d.weekdays.length === 0) || (d.dateMode === "month_days" && d.monthDays.length === 0)) {
      return `第 ${i + 1} 条规则：请至少选择一天，或改为不限日期`;
    }
  }
  return null;
}

export const NUMBER_FIELDS = [
  { key: "timeout_s", label: "执行超时（秒）", hint: "超时后取消；10 秒内仍不结束则重启服务。10～86400" },
  { key: "start_deadline_s", label: "启动截止时间（秒）", hint: "晚于计划时刻多久就不再执行，也用于补跑。60～86400" },
  { key: "max_attempts", label: "总尝试次数", hint: "1 表示不重试。大于 1 时，任务须可以安全地重复执行。1～5" },
  { key: "retry_interval_s", label: "重试间隔（秒）", hint: "失败后等待多久再试。1～86400" },
] as const satisfies readonly { key: keyof TaskSettings; label: string; hint: string }[];
export type NumberField = (typeof NUMBER_FIELDS)[number]["key"];

export interface TaskDraft {
  enabled: boolean;
  rules: RuleDraft[];
  numbers: Record<NumberField, string>;
  params: Record<string, unknown>;
}

export function taskDraftOf(enabled: boolean, s: TaskSettings): TaskDraft {
  return {
    enabled,
    rules: s.triggers.map(draftOf),
    numbers: {
      timeout_s: String(s.timeout_s),
      start_deadline_s: String(s.start_deadline_s),
      max_attempts: String(s.max_attempts),
      retry_interval_s: String(s.retry_interval_s),
    },
    params: s.params,
  };
}

export const isWholeNumber = (text: string): boolean => /^\d{1,9}$/.test(text.trim());

export function settingsOf(d: TaskDraft): TaskSettings {
  const n = (key: NumberField): number => Number(d.numbers[key]);
  return {
    triggers: d.rules.map(ruleOf),
    timeout_s: n("timeout_s"),
    start_deadline_s: n("start_deadline_s"),
    max_attempts: n("max_attempts"),
    retry_interval_s: n("retry_interval_s"),
    params: d.params,
  };
}
