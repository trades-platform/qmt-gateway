/* 格式化（§7.7）：金额禁浮点，全部整数运算。null/undefined → "--"。 */

const E4 = 10000;

function groupThousands(intPart: number): string {
  return String(intPart).replace(/\B(?=(\d{3})+(?!\d))/g, ",");
}

/**
 * e4 定点 → 十进制字符串。`v` 必须为安全整数。
 * 整数部分千分位；小数取 |v % 10000| 补零 4 位后按整数运算四舍五入到 dp（含进位）。
 */
export function fmtE4(v: number | null | undefined, dp = 2): string {
  if (v === null || v === undefined) return "--";
  if (!Number.isSafeInteger(v)) throw new Error(`fmtE4: not a safe integer: ${v}`);
  const neg = v < 0;
  const a = Math.abs(v);
  let intPart = Math.trunc(a / E4);
  const frac = a % E4; // 0..9999
  const d = Math.max(0, Math.min(4, Math.trunc(dp)));
  let fracStr = "";
  if (d > 0) {
    const div = 10 ** (4 - d);
    let q = Math.trunc(frac / div);
    const r = frac % div;
    if (r * 2 >= div) q += 1;
    if (q >= 10 ** d) {
      intPart += 1;
      q = 0;
    }
    fracStr = "." + String(q).padStart(d, "0");
  } else if (frac * 2 >= E4) {
    intPart += 1;
  }
  return (neg ? "-" : "") + groupThousands(intPart) + fracStr;
}

/** e4 金额，不丢失零头：整分显示 2 位小数，否则显示 4 位。 */
export function fmtE4Exact(v: number | null | undefined): string {
  return fmtE4(v, v == null || v % 100 === 0 ? 2 : 4);
}

/** 最小变动价位 → 价格显示小数位：≥100(0.01)→2；10(0.001)→3；否则 4。 */
export function priceDp(tickE4: number | null | undefined): number {
  if (tickE4 === null || tickE4 === undefined) return 4;
  if (tickE4 >= 100) return 2;
  if (tickE4 === 10) return 3;
  return 4;
}

/** 万分比 → 百分比字符串（整数运算，2 位小数），如 23500 → "235.00%"。 */
export function fmtBp(bp: number | null | undefined): string {
  if (bp === null || bp === undefined) return "--";
  if (!Number.isSafeInteger(bp)) throw new Error(`fmtBp: not a safe integer: ${bp}`);
  const neg = bp < 0;
  const a = Math.abs(bp);
  return `${neg ? "-" : ""}${Math.trunc(a / 100)}.${String(a % 100).padStart(2, "0")}%`;
}

/** 百万分比 → 百分比字符串：整数运算四舍五入到 0.01%，整数部分千分位，如 12345 → "1.23%"。 */
export function fmtPpm(v: number | null | undefined): string {
  if (v === null || v === undefined) return "--";
  if (!Number.isSafeInteger(v)) throw new Error(`fmtPpm: not a safe integer: ${v}`);
  const a = Math.abs(v);
  const r = a % 100;
  const bp = (a - r) / 100 + (r >= 50 ? 1 : 0);
  const sign = v < 0 && bp > 0 ? "-" : "";
  return `${sign}${groupThousands(Math.trunc(bp / 100))}.${String(bp % 100).padStart(2, "0")}%`;
}

/** 微秒 → 毫秒字符串（3 位小数，不带单位），如 1234 → "1.234"。 */
export function fmtUs(us: number | null | undefined): string {
  if (us === null || us === undefined) return "--";
  if (!Number.isSafeInteger(us)) throw new Error(`fmtUs: not a safe integer: ${us}`);
  const neg = us < 0;
  const a = Math.abs(us);
  return `${neg ? "-" : ""}${Math.trunc(a / 1000)}.${String(a % 1000).padStart(3, "0")}`;
}

/**
 * 微秒 → 毫秒字符串（容忍浮点输入）：整数走 fmtUs；浮点（如直方图分箱边界）按 (us/1000).toFixed(3)。
 */
export function fmtUsFloat(us: number | null | undefined): string {
  if (us === null || us === undefined) return "--";
  if (Number.isSafeInteger(us)) return fmtUs(us);
  if (!Number.isFinite(us)) return "--";
  return (us / 1000).toFixed(3);
}

/** 普通整数千分位。 */
export function fmtInt(v: number | null | undefined): string {
  if (v === null || v === undefined) return "--";
  if (!Number.isSafeInteger(v)) return String(v);
  const neg = v < 0;
  return (neg ? "-" : "") + groupThousands(Math.abs(v));
}

const E8 = 100_000_000;

/**
 * e8 定点 → 十进制字符串（dr_e8 / gugai_e8 等），与 fmtE4 同构的纯整数运算。
 * dp 取值 0..8；整数部分千分位；按整数四舍五入（含进位）。`v` 必须为安全整数。
 */
export function fmtE8(v: number | null | undefined, dp = 6): string {
  if (v === null || v === undefined) return "--";
  if (!Number.isSafeInteger(v)) throw new Error(`fmtE8: not a safe integer: ${v}`);
  const neg = v < 0;
  const a = Math.abs(v);
  let intPart = Math.trunc(a / E8);
  const frac = a % E8;
  const d = Math.max(0, Math.min(8, Math.trunc(dp)));
  let fracStr = "";
  if (d > 0) {
    const div = 10 ** (8 - d);
    let q = Math.trunc(frac / div);
    const r = frac % div;
    if (r * 2 >= div) q += 1;
    if (q >= 10 ** d) {
      intPart += 1;
      q = 0;
    }
    fracStr = "." + String(q).padStart(d, "0");
  } else if (frac * 2 >= E8) {
    intPart += 1;
  }
  return (neg ? "-" : "") + groupThousands(intPart) + fracStr;
}

/** 带符号 e4：>0 前缀 "+"，<0 保留 "-"，0 无符号。 */
export function fmtSignedE4(v: number | null | undefined, dp = 2): string {
  if (v === null || v === undefined) return "--";
  const s = fmtE4(v, dp);
  return v > 0 ? `+${s}` : s;
}

/** 带符号万分比 → 百分比：>0 前缀 "+"，<0 保留 "-"，0 无符号。 */
export function fmtSignedBp(bp: number | null | undefined): string {
  if (bp === null || bp === undefined) return "--";
  const s = fmtBp(bp);
  return bp > 0 ? `+${s}` : s;
}

/**
 * 列级统一价格精度：任一 |v| % 10 ≠ 0 → 4；任一 |v| % 100 ≠ 0 → 3；否则 minDp。
 * 非安全整数 / null 跳过。保证股票（2 位）与 ETF（3 位）混排时小数点纵向对齐。
 */
export function inferE4Dp(values: Iterable<number | null | undefined>, minDp = 2): number {
  let dp = minDp;
  for (const v of values) {
    if (v === null || v === undefined || !Number.isSafeInteger(v)) continue;
    const a = Math.abs(v);
    if (a % 10 !== 0) return Math.max(minDp, 4);
    if (a % 100 !== 0) dp = Math.max(dp, 3);
  }
  return dp;
}

/* ---------- 固定 +08:00 北京时间（与浏览器时区无关，对齐 alerts.ts / KlineMini） ---------- */

const CN_OFFSET_MS = 28_800_000;
const WEEKDAY_ZH = ["周日", "周一", "周二", "周三", "周四", "周五", "周六"] as const;

export type EpochMode = "date" | "datetime_hm" | "datetime" | "datetime_ms" | "time" | "time_ms";

function p2(n: number): string {
  return String(n).padStart(2, "0");
}

function fmtCnMs(ms: number, mode: EpochMode): string {
  const d = new Date(ms + CN_OFFSET_MS);
  if (Number.isNaN(d.getTime())) return "--";
  const date = `${d.getUTCFullYear()}-${p2(d.getUTCMonth() + 1)}-${p2(d.getUTCDate())}`;
  const hm = `${p2(d.getUTCHours())}:${p2(d.getUTCMinutes())}`;
  const hms = `${hm}:${p2(d.getUTCSeconds())}`;
  const msStr = String(d.getUTCMilliseconds()).padStart(3, "0");
  switch (mode) {
    case "date":
      return date;
    case "datetime_hm":
      return `${date} ${hm}`;
    case "datetime":
      return `${date} ${hms}`;
    case "time":
      return hms;
    case "time_ms":
      return `${hms}.${msStr}`;
    default:
      return `${date} ${hms}.${msStr}`;
  }
}

/** epoch 毫秒 → 北京时间。null / 非有限 / ≤0（后端缺数据写 0）→ "--"，绝不输出 1970-01-01。 */
export function fmtEpochMs(ms: number | null | undefined, mode: EpochMode = "datetime_ms"): string {
  if (ms === null || ms === undefined || !Number.isFinite(ms) || ms <= 0) return "--";
  return fmtCnMs(Math.floor(ms), mode);
}

/** epoch 微秒 → 北京时间。null / 非有限 / ≤0 → "--"。 */
export function fmtEpochUs(us: number | null | undefined, mode: EpochMode = "datetime_ms"): string {
  if (us === null || us === undefined || !Number.isFinite(us) || us <= 0) return "--";
  return fmtCnMs(Math.floor(us / 1000), mode);
}

function digitsOf(s: string | number | null | undefined): string | null {
  if (s === null || s === undefined) return null;
  const t = typeof s === "number" ? (Number.isSafeInteger(s) && s >= 0 ? String(s) : "") : s.trim();
  return t;
}

/** "YYYYMMDD" → "YYYY-MM-DD"；空 → "--"；其他格式原样返回。 */
export function fmtDate8(s: string | number | null | undefined): string {
  const t = digitsOf(s);
  if (t === null || t === "") return "--";
  const m = /^(\d{4})(\d{2})(\d{2})$/.exec(t);
  return m ? `${m[1]}-${m[2]}-${m[3]}` : t;
}

/**
 * QMT 时间串 → "HH:MM:SS"：5/6 位数字（"93005"/"093005"）补零；
 * 8/9 位（HHMMSSmmm）→ "HH:MM:SS.mmm"；已含 ":" 或其他格式原样返回；空 → "--"。
 */
export function fmtTime6(s: string | number | null | undefined): string {
  const t = digitsOf(s);
  if (t === null || t === "") return "--";
  if (!/^\d+$/.test(t)) return t;
  if (t.length === 5 || t.length === 6) {
    const x = t.padStart(6, "0");
    return `${x.slice(0, 2)}:${x.slice(2, 4)}:${x.slice(4, 6)}`;
  }
  if (t.length === 8 || t.length === 9) {
    const x = t.padStart(9, "0");
    return `${x.slice(0, 2)}:${x.slice(2, 4)}:${x.slice(4, 6)}.${x.slice(6, 9)}`;
  }
  return t;
}

/** "YYYYMMDD" → 周日..周六（Date.UTC 计算，不依赖本地时区）；非法 → "--"。 */
export function weekdayFromDate8(s: string | number | null | undefined): string {
  const t = digitsOf(s);
  const m = t ? /^(\d{4})(\d{2})(\d{2})$/.exec(t) : null;
  if (!m) return "--";
  const y = Number(m[1]);
  const mo = Number(m[2]);
  const d = Number(m[3]);
  const dt = new Date(Date.UTC(y, mo - 1, d));
  if (dt.getUTCFullYear() !== y || dt.getUTCMonth() !== mo - 1 || dt.getUTCDate() !== d) return "--";
  return WEEKDAY_ZH[dt.getUTCDay()]!;
}

/* ---------- 数值键分类：显式白名单优先，未知 *_us / *_ms 键按量级兜底 ---------- */

/** 墙钟时刻（epoch µs）。 */
export const EPOCH_US_KEYS: ReadonlySet<string> = new Set([
  "obs_us", "recv_us", "boot_us", "last_cb_us", "started_us", "queued_us", "finished_us",
  "t_recv_us", "t_start_us", "t_done_us", "ts_us", "created_us", "updated_us", "ended_us",
  "t0_us", "at_us", "sent_us", "dispatched_us", "broker_ack_us", "terminal_us", "server_us",
  "received_us", "grace_deadline_us",
]);

/** 耗时 / 间隔（µs）。 */
export const DURATION_US_KEYS: ReadonlySet<string> = new Set([
  "latency_us", "boot_inline_unsub_us", "t_us", "dt_us", "rtt_us", "last_rtt_us", "p50_rtt_us",
  "wall_us", "min_us", "avg_us", "p50_us", "p90_us", "p95_us", "p99_us", "max_us", "stddev_us",
]);

/** 墙钟时刻（epoch ms）。 */
export const EPOCH_MS_KEYS: ReadonlySet<string> = new Set([
  "exch_ts_ms", "ex_ts_ms", "t_ms", "first_t_ms", "last_t_ms", "ts_ms",
]);

/** 耗时 / 间隔（ms）。 */
export const DURATION_MS_KEYS: ReadonlySet<string> = new Set([
  "age_ms", "quote_age_ms", "first_tick_ms", "cancel_delay_ms", "disp_busy_ms", "gil_lag_p99_ms",
  "pump_jitter_p99_ms", "hb_age_ms", "interval_ms",
]);

/** 2001-09-09 .. 2999 年范围内的 epoch µs / ms 量级窗口（未知键兜底）。 */
const EPOCH_US_MIN = 1e15;
const EPOCH_US_MAX = 3.25e16;
const EPOCH_MS_MIN = 1e12;
const EPOCH_MS_MAX = 3.25e13;

export function isEpochUsKey(key: string, v?: number | null): boolean {
  if (EPOCH_US_KEYS.has(key)) return true;
  if (DURATION_US_KEYS.has(key) || !key.endsWith("_us")) return false;
  return typeof v === "number" && v >= EPOCH_US_MIN && v < EPOCH_US_MAX;
}

export function isEpochMsKey(key: string, v?: number | null): boolean {
  if (EPOCH_MS_KEYS.has(key)) return true;
  if (DURATION_MS_KEYS.has(key) || !key.endsWith("_ms")) return false;
  return typeof v === "number" && v >= EPOCH_MS_MIN && v < EPOCH_MS_MAX;
}

export type NumKind = "e4" | "e8" | "bp" | "us-epoch" | "us-dur" | "ms-epoch" | "ms-dur" | "int";

export function classifyNumKey(key: string, v?: number | null): NumKind {
  if (key.endsWith("_e4")) return "e4";
  if (key.endsWith("_e8")) return "e8";
  if (key.endsWith("_bp")) return "bp";
  if (key.endsWith("_us")) return isEpochUsKey(key, v) ? "us-epoch" : "us-dur";
  if (key.endsWith("_ms")) return isEpochMsKey(key, v) ? "ms-epoch" : "ms-dur";
  return "int";
}

/** 金额类 *_e4 键 → 2 位；其余 *_e4（价格）→ 4 位。 */
const AMOUNT_HINT = /amount|asset|cash|value|debt|pnl|margin|quota|fee|balance|commission|withdrawable|interest/i;

export function e4DefaultDp(key: string): number {
  return AMOUNT_HINT.test(key) ? 2 : 4;
}

/**
 * 浮点展示：最多 dp 位小数并去尾零（仅用于无定点版本的原始浮点诊断字段）。
 * |v| ≥ 1e21（如 QMT 未初始化哨兵 DBL_MAX）toFixed 会返回科学计数法，直接走 toExponential，绝不进千分位。
 * 仅在存在小数点时去尾零（dp=0 时 "1000" 不得被截成 "1"）；舍入后为零的负数（"-0"）输出 "0"。
 */
export function fmtFloat(v: number | null | undefined, dp = 4): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return "--";
  if (Number.isSafeInteger(v)) return fmtInt(v);
  if (Math.abs(v) >= 1e21) return v.toExponential(Math.min(Math.max(0, Math.trunc(dp)), 6));
  const d = Math.max(0, Math.min(20, Math.trunc(dp)));
  const raw = v.toFixed(d);
  const s = d > 0 ? raw.replace(/(\.\d*?[1-9])0+$|\.0+$/, "$1") : raw;
  const [i = "0", f] = s.split(".");
  const intNum = Math.abs(Number(i));
  const neg = i.startsWith("-") && (intNum !== 0 || (f !== undefined && /[1-9]/.test(f)));
  const head = (neg ? "-" : "") + groupThousands(intNum);
  return f ? `${head}.${f}` : head;
}

/** 毫秒耗时：整数千分位，浮点保留 2 位；带 " ms" 单位。 */
export function fmtMsDur(v: number | null | undefined): string {
  if (v === null || v === undefined || !Number.isFinite(v)) return "--";
  return `${Number.isSafeInteger(v) ? fmtInt(v) : v.toFixed(2)} ms`;
}

/** 按键名语义格式化数值（未登记 schema 的扩展字段兜底使用）；非安全整数降级为原样数值，绝不抛错。 */
export function fmtByKey(key: string, v: number): string {
  if (!Number.isFinite(v)) return "--";
  const kind = classifyNumKey(key, v);
  switch (kind) {
    case "us-epoch":
      return fmtEpochUs(v);
    case "ms-epoch":
      return fmtEpochMs(v, "datetime");
    case "ms-dur":
      return fmtMsDur(v);
    default:
      break;
  }
  if (!Number.isSafeInteger(v)) return fmtFloat(v);
  switch (kind) {
    case "e4":
      return fmtE4(v, e4DefaultDp(key));
    case "e8":
      return fmtE8(v, 6);
    case "bp":
      return fmtBp(v);
    case "us-dur":
      return `${fmtUs(v)} ms`;
    default:
      return fmtInt(v);
  }
}

/** 涨跌语义着色：>0 up（红），<0 down（绿），0 / null 不着色。 */
export function signTone(v: number | null | undefined): "up" | "down" | undefined {
  if (v === null || v === undefined || !Number.isFinite(v) || v === 0) return undefined;
  return v > 0 ? "up" : "down";
}

/**
 * 价格输入（十进制字符串）→ e4 整数。字符串解析，不经过浮点乘法。
 * 非法输入 / 超过 4 位小数 → null。
 */
export function parseE4Input(s: string): number | null {
  const t = s.trim();
  const m = /^(-?)(\d+)(?:\.(\d{1,4}))?$/.exec(t);
  if (!m) return null;
  const intPart = Number(m[2]);
  if (!Number.isSafeInteger(intPart)) return null;
  const fracPart = m[3] ? Number(m[3].padEnd(4, "0")) : 0;
  const v = intPart * E4 + fracPart;
  if (!Number.isSafeInteger(v)) return null;
  return m[1] === "-" ? -v : v;
}

/** e4 → 输入框可编辑的十进制字符串（去尾零）。 */
export function e4ToInput(v: number | null | undefined): string {
  if (v === null || v === undefined) return "";
  const neg = v < 0;
  const a = Math.abs(v);
  const intPart = Math.trunc(a / E4);
  const frac = a % E4;
  if (frac === 0) return (neg ? "-" : "") + String(intPart);
  const fracStr = String(frac).padStart(4, "0").replace(/0+$/, "");
  return `${neg ? "-" : ""}${intPart}.${fracStr}`;
}
