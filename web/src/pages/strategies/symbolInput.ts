/* 证券代码输入的纯函数：规范化、后缀建议、批量粘贴解析。 */

export const MAX_SYMBOL_LIST = 500;

const CANONICAL_RE = /^[0-9]{6}\.(SH|SZ)$/;
// 与网关 domain/symbols.py 的费率前缀表一致
const SH_PREFIXES = ["600", "601", "603", "605", "688", "689", "50", "51", "52", "53", "55", "56", "58", "110", "111", "113", "118", "132"];
const SZ_PREFIXES = ["000", "001", "002", "003", "300", "301", "302", "15", "16", "18", "120", "123", "127", "128"];
const BJ_PREFIXES = ["43", "83", "87", "88", "92"];

export type SymbolCheck =
  | { kind: "empty" }
  | { kind: "ok"; symbol: string }
  | { kind: "suggest"; symbol: string; message: string }
  | { kind: "invalid"; message: string };

/** 去空白、转大写，并把全角字符转为半角；不补后缀。 */
export function normalizeSymbolText(raw: string): string {
  return raw.normalize("NFKC").replace(/\s+/g, "").toUpperCase();
}

export function checkSymbol(raw: string): SymbolCheck {
  const text = normalizeSymbolText(raw);
  if (!text) return { kind: "empty" };
  if (CANONICAL_RE.test(text)) return { kind: "ok", symbol: text };
  const isBare = /^[0-9]{6}$/.test(text);
  if (/^[0-9]{6}\.BJ$/.test(text) || (isBare && BJ_PREFIXES.some((p) => text.startsWith(p)))) {
    return { kind: "invalid", message: "暂不支持北交所代码" };
  }
  if (!isBare) return { kind: "invalid", message: "代码格式不正确，应为 6 位数字加 .SH 或 .SZ，例如 600519.SH" };
  const suffix = SH_PREFIXES.some((p) => text.startsWith(p))
    ? "SH"
    : SZ_PREFIXES.some((p) => text.startsWith(p))
      ? "SZ"
      : null;
  if (suffix === null) return { kind: "invalid", message: "无法判断交易所，请补充 .SH 或 .SZ" };
  const symbol = `${text}.${suffix}`;
  const note = text === "000001" ? "（深市股票，不是上证指数）" : "";
  return { kind: "suggest", symbol, message: `缺少交易所后缀，请确认是否为 ${symbol}${note}` };
}

export interface SymbolPaste {
  /** 可加入的代码，保持粘贴顺序（含待确认后缀的） */
  additions: string[];
  /** `additions` 中需要用户确认后缀的 */
  suggested: { raw: string; symbol: string }[];
  duplicates: string[];
  invalid: string[];
}

export function splitSymbolText(text: string): string[] {
  return text.split(/[\s,，;；、|]+/).filter(Boolean);
}

export function parseSymbolPaste(text: string, existing: readonly string[]): SymbolPaste {
  const seen = new Set(existing);
  const out: SymbolPaste = { additions: [], suggested: [], duplicates: [], invalid: [] };
  for (const raw of splitSymbolText(text)) {
    const c = checkSymbol(raw);
    if (c.kind !== "ok" && c.kind !== "suggest") {
      out.invalid.push(raw);
    } else if (seen.has(c.symbol)) {
      out.duplicates.push(c.symbol);
    } else {
      seen.add(c.symbol);
      out.additions.push(c.symbol);
      if (c.kind === "suggest") out.suggested.push({ raw, symbol: c.symbol });
    }
  }
  return out;
}
