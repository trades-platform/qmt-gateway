import type { AlertView } from "../api/types";

export type AlertTone = "danger" | "warn" | "muted";

/** CRITICAL 3 > ERROR 2 > WARNING/WARN 1 > 其他(INFO/DEBUG/未知) 0；大小写/空白不敏感。 */
export function alertRank(level: string): number {
  switch (level.trim().toUpperCase()) {
    case "CRITICAL":
      return 3;
    case "ERROR":
      return 2;
    case "WARNING":
    case "WARN":
      return 1;
    default:
      return 0;
  }
}

export function alertTone(level: string): AlertTone {
  const r = alertRank(level);
  return r >= 2 ? "danger" : r === 1 ? "warn" : "muted";
}

export function worstTone(alerts: readonly AlertView[]): AlertTone {
  let best = 0;
  for (const a of alerts) best = Math.max(best, alertRank(a.level));
  return best >= 2 ? "danger" : best === 1 ? "warn" : "muted";
}

/** 最严重者优先；同级取 ts_us 最大（最新）；同级同时间取先出现者。空 → null。 */
export function headlineAlert(alerts: readonly AlertView[]): AlertView | null {
  let head: AlertView | null = null;
  for (const a of alerts) {
    if (head === null) {
      head = a;
      continue;
    }
    const ra = alertRank(a.level);
    const rh = alertRank(head.level);
    if (ra > rh || (ra === rh && a.ts_us > head.ts_us)) head = a;
  }
  return head;
}

/** seenUs=null（从未查看）→ 全部未读；否则 ts_us > seenUs 为未读。保持输入顺序。 */
export function unseenAlerts(alerts: readonly AlertView[], seenUs: number | null): AlertView[] {
  return seenUs === null ? [...alerts] : alerts.filter((a) => a.ts_us > seenUs);
}

export function latestTsUs(alerts: readonly AlertView[]): number | null {
  let m: number | null = null;
  for (const a of alerts) if (m === null || a.ts_us > m) m = a.ts_us;
  return m;
}

/** 已读水位按网关实例（db_uuid）隔离：切换实例时旧实例的高水位不会泄漏。 */
export function seenStorageKey(dbUuid: string): string {
  return `qgw.alerts.seen_us.${dbUuid}`;
}

/** localStorage 原始值 → 水位；null/空白/非安全整数/≤0 → null。 */
export function parseSeen(raw: string | null): number | null {
  if (raw === null || raw.trim() === "") return null;
  const n = Number(raw);
  return Number.isSafeInteger(n) && n > 0 ? n : null;
}

/** 水位超前于网关当前时间（时钟回拨/残留异常值）→ 失效按 null 处理，避免新告警被永久静默。 */
export function effectiveSeen(seenUs: number | null, serverUs: number): number | null {
  return seenUs !== null && Number.isFinite(serverUs) && seenUs > serverUs ? null : seenUs;
}

/** 已读水位只增不减：推进到当前最新告警。 */
export function advanceSeen(alerts: readonly AlertView[], seenUs: number | null): number | null {
  const latest = latestTsUs(alerts);
  return latest !== null && (seenUs === null || latest > seenUs) ? latest : seenUs;
}

export interface AlertPanelState {
  open: boolean;
  /** 有效已读水位 */
  seenUs: number | null;
  /** 开窗时的水位：高于它的行标记为"本次新到" */
  openBaseline: number | null;
}

/** 开窗与关窗（按钮/Esc/外部点击）都把水位推进到当前最新：开窗期间轮询到达并已展示的告警关窗后不再计未读。 */
export function alertPanelReduce(
  st: AlertPanelState,
  action: "toggle" | "close",
  alerts: readonly AlertView[],
): AlertPanelState {
  if (st.open) return { open: false, seenUs: advanceSeen(alerts, st.seenUs), openBaseline: st.openBaseline };
  if (action === "close") return st;
  return { open: true, seenUs: advanceSeen(alerts, st.seenUs), openBaseline: st.seenUs };
}

/** 列表稳定 key（不含数组下标，顶部插入新告警时旧行不重挂载）；同 (ts_us, code) 重复时追加局部序号。 */
export function alertKeys(alerts: readonly AlertView[]): string[] {
  const dup = new Map<string, number>();
  return alerts.map((a) => {
    const base = `${a.ts_us}:${a.code}`;
    const n = dup.get(base) ?? 0;
    dup.set(base, n + 1);
    return n === 0 ? base : `${base}#${n}`;
  });
}

/** 后端仅回传最近 20 条：n ≥ cap 显示 "20+"。 */
export function alertCountLabel(n: number, cap = 20): string {
  return n >= cap ? `${cap}+` : String(n);
}

const CN_OFFSET_MS = 8 * 3600 * 1000;

/** 网关微秒时间戳 → 固定 +08:00 "MM-DD HH:MM:SS"（与浏览器时区无关）；非有限值/超出 Date 范围 → "--"。 */
export function fmtAlertTime(tsUs: number): string {
  if (!Number.isFinite(tsUs)) return "--";
  const d = new Date(Math.floor(tsUs / 1000) + CN_OFFSET_MS);
  if (Number.isNaN(d.getTime())) return "--";
  const p2 = (n: number): string => String(n).padStart(2, "0");
  return `${p2(d.getUTCMonth() + 1)}-${p2(d.getUTCDate())} ${p2(d.getUTCHours())}:${p2(d.getUTCMinutes())}:${p2(d.getUTCSeconds())}`;
}
