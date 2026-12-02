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
