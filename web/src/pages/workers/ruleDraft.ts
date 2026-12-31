/* 触发规则的编辑草稿：定点与周期的内容都保留，提交时只取选中的方式。 */

import type { RuleDays, TaskSettings, TriggerRule } from "../../api/workers";

export const MAX_RULES = 8;
export const UNIT_SECONDS = { s: 1, m: 60, h: 3600 } as const;
export type IntervalUnit = keyof typeof UNIT_SECONDS;
export type DateMode = "any" | "weekdays" | "month_days";

export type TimeWindow = [string, string];
const DEFAULT_TIME = "09:30";
const DEFAULT_WINDOW: TimeWindow = [DEFAULT_TIME, "15:00"];
const LAST_MINUTE = 23 * 60 + 59;

export interface RuleDraft {
  key: number;
  kind: TriggerRule["kind"];
  times: string[];
  every: string;
  unit: IntervalUnit;
  windows: TimeWindow[];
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
    times: [DEFAULT_TIME],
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

const two = (n: number): string => String(n).padStart(2, "0");
const clock = (minute: number): string => `${two(Math.floor(minute / 60))}:${two(minute % 60)}`;

export const HOURS: readonly string[] = Array.from({ length: 24 }, (_, i) => two(i));
export const MINUTES: readonly string[] = Array.from({ length: 60 }, (_, i) => two(i));

/** [时, 分]；无效的部分为空字符串。 */
export function splitTime(text: string): [string, string] {
  const [h = "", m = ""] = normalizeTime(text).split(":");
  return [HOURS.includes(h) ? h : "", MINUTES.includes(m) ? m : ""];
}

function minuteOf(text: string): number | null {
  const [h, m] = splitTime(text);
  return h && m ? Number(h) * 60 + Number(m) : null;
}

const latest = (texts: readonly string[]): number => Math.max(-1, ...texts.map((t) => minuteOf(t) ?? -1));

/** 新时刻的初始值：先用 09:30，之后取最晚时刻后的下一个半点或整点，跨过零点则从头找。 */
export function nextTime(times: readonly string[]): string {
  const used = times.map(normalizeTime);
  if (!used.includes(DEFAULT_TIME)) return DEFAULT_TIME;
  const start = Math.floor(latest(used) / 30) + 1;
  const slots = Array.from({ length: 48 }, (_, i) => clock(((start + i) % 48) * 30));
  return slots.find((t) => !used.includes(t)) ?? DEFAULT_TIME;
}

/** 新时段的初始值：接在最晚的时段之后，留出间隔，因为时段不能首尾相接。 */
export function nextWindow(windows: readonly TimeWindow[]): TimeWindow {
  const start = latest(windows.flat()) + 5;
  if (windows.length === 0 || start >= LAST_MINUTE) return [...DEFAULT_WINDOW];
  return [clock(start), clock(Math.min(start + 120, LAST_MINUTE))];
}

/** 加入时刻，排在第一个更晚的时刻之前；已有时不变。 */
export function addTime(times: readonly string[], time: string): string[] {
  if (times.some((t) => normalizeTime(t) === time)) return [...times];
  const at = times.findIndex((t) => (minuteOf(t) ?? -1) > minuteOf(time)!);
  return at < 0 ? [...times, time] : [...times.slice(0, at), time, ...times.slice(at)];
}

export function sameWindows(a: readonly TimeWindow[], b: readonly TimeWindow[]): boolean {
  const key = (ws: readonly TimeWindow[]): string => ws.map((w) => w.map(normalizeTime).join("-")).sort().join();
  return key(a) === key(b);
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
      return `规则 ${i + 1}：请至少选择一天`;
    }
  }
  return null;
}

/** `hint` 为取值范围，`tip` 为悬停说明 */
export const NUMBER_FIELDS = [
  { key: "timeout_s", label: "执行超时（秒）", hint: "10～86400", tip: "超时后取消；10 秒内仍不结束则重启服务" },
  { key: "start_deadline_s", label: "启动截止时间（秒）", hint: "60～86400", tip: "晚于计划时刻多久就不再执行，也用于补跑" },
  { key: "max_attempts", label: "尝试次数", hint: "1～5，1 为不重试", tip: "大于 1 时，任务须能安全地重复执行" },
  { key: "retry_interval_s", label: "重试间隔（秒）", hint: "1～86400", tip: "失败后等待多久再试" },
] as const satisfies readonly { key: keyof TaskSettings; label: string; hint: string; tip: string }[];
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
