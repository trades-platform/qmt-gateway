/* 模式 1 点测结果 → 中文结构化视图模型（零 React/DOM 依赖，纯 Node 可测）。
 * ResultPane 仅负责把 ProbeVM 渲染为 KPI 条 / 子标签 / 工具栏 / DataTable / KvTable / K 线 / 五档。
 * 约定：每个中文表头与键值标签都携带 rawKey（悬停 title 溯源）；未登记的扩展字段以原始键名追加，绝不静默丢弃。 */

import type { GuardId, KBar, LoopView, ProbeId, ProbeResp, StageView } from "../api/types";
import {
  type EpochMode,
  fmtBp,
  fmtByKey,
  fmtDate8,
  fmtE4,
  fmtE8,
  fmtEpochMs,
  fmtEpochUs,
  fmtFloat,
  fmtInt,
  fmtMsDur,
  fmtSignedBp,
  fmtSignedE4,
  fmtTime6,
  fmtUs,
  fmtUsFloat,
  inferE4Dp,
  priceDp,
  signTone,
  weekdayFromDate8,
} from "./format";
import {
  ACCOUNT_TYPE,
  API_LAYER,
  CB_STATE,
  DEBT_KIND,
  DISPATCH_MODE,
  DOWNLOAD_STATE,
  type EnumHit,
  type EnumTable,
  enumZh,
  ETF_CASH_REPLACE_FLAG,
  EXCHANGE,
  GUARD_META,
  INSTRUMENT_CLASS,
  JOURNAL_STATE,
  KLINE_PERIOD,
  LOG_LEVEL,
  LOG_MODE,
  LOOP_BIZ_LABEL,
  LOOP_STAGE_META,
  LOOP_STATE_META,
  ORDER_STATE,
  QMT_COMPACT_RENEWAL_STATUS,
  QMT_OP_TYPE,
  QMT_ORDER_STATUS,
  QMT_PRICE_TYPE,
  QMT_STATUS_OPEN,
  RECON_RESULT,
  RECON_TRIGGER,
  RESIDENT_DRIVER,
  SIDE,
  type Tone,
} from "./qmtEnums";

export type { Tone } from "./qmtEnums";

/* ---------- 视图模型类型 ---------- */

export type Rec = Record<string, unknown>;

export interface Cell {
  text: string;
  tone?: Tone;
  /** 悬停说明（原始值 / 完整时间 / 说明文案） */
  title?: string;
  /** 渲染形态：默认文本；tag = 徽章；dot = 色点 + 文字 */
  as?: "tag" | "dot";
  /** 芯片组（caps / missing_api / 订阅标的等字符串数组） */
  chips?: Cell[];
  mono?: boolean;
  /** `text` 中有证券代码，显示时补名称；已有名称列的表格不要设置 */
  codes?: true;
}

export type SortDir = "asc" | "desc";
export type SortValue = number | string | null;

export interface SortState {
  key: string;
  dir: SortDir;
}

export interface ColSpec {
  id: string;
  /** 中文表头 */
  title: string;
  /** 原始协议键（th 的 title） */
  rawKey: string;
  /** 表头补充说明，追加在 rawKey 后 */
  hint?: string;
  numeric?: boolean;
  mono?: boolean;
  sticky?: boolean;
  wrap?: boolean;
  width?: number;
  /** 可排序列的首次点击默认方向（数值列先 desc，文本列先 asc） */
  defaultSort?: SortDir;
  /** 未登记 schema 的扩展列（表头即原始键名） */
  extra?: boolean;
}

export interface RowVM {
  key: string;
  cells: Record<string, Cell>;
  highlight: boolean;
  /** 小写检索文本 */
  search: string;
  /** 筛选芯片维度值 */
  facets: Record<string, string>;
  /** 可排序列的原始比较值（缺失为 null，排序时恒置底） */
  sortValues?: Record<string, SortValue>;
}

export interface ChipDef {
  id: string;
  label: string;
  title?: string;
  /** 缺省（如「全部」）= 不过滤 */
  facet?: string;
  values?: readonly string[];
}

export interface StatItem {
  label: string;
  rawKey: string;
  value: Cell;
}

export interface TableVM {
  kind: "table";
  columns: ColSpec[];
  /** 恒为时间/自然升序；order.default = "desc" 时由渲染层倒序 */
  rows: RowVM[];
  empty: string;
  /** 计数单位：条 / 只 / 根 / 个板块 … */
  unit: string;
  stats: StatItem[];
  searchPlaceholder?: string;
  chips?: ChipDef[];
  order?: { default: "asc" | "desc"; asc: string; desc: string };
  /** false 强制关闭虚拟滚动（缺省按行数自动） */
  virtualize?: boolean;
}

export interface KvItemVM {
  label: string;
  rawKey: string;
  value: Cell;
}

export interface KvGroupVM {
  id: string;
  title: string;
  items: KvItemVM[];
}

export interface KvVM {
  kind: "kv";
  groups: KvGroupVM[];
  note?: string;
}

export interface KlineVM {
  kind: "kline";
  /** 时间升序（KlineMini 恒升序喂数） */
  bars: KBar[];
  tickE4: number | null;
  table: TableVM;
}

export interface BookVM {
  bidPx: number[];
  bidVol: number[];
  askPx: number[];
  askVol: number[];
}

export interface QuoteVM {
  kind: "quote";
  mode: "subscribe" | "active_pull";
  dp: number;
  book: BookVM;
  head: StatItem[];
  foot: StatItem[];
  l2?: KvVM;
  /** get_full_tick 的 14 元原始 positional 行（折叠展示） */
  rawRow?: unknown[];
}

export interface EmptyVM {
  kind: "empty";
  text: string;
}

export type BodyVM = TableVM | KvVM | KlineVM | QuoteVM | EmptyVM;

export interface SubTabVM {
  id: string;
  label: string;
  body: BodyVM;
}

export interface NoticeVM {
  tone: "skip" | "danger";
  title: string;
  code: string | null;
  msg: string;
}

export interface ProbeVM {
  notice?: NoticeVM;
  kpis: StatItem[];
  tabs: SubTabVM[];
}

export interface BuildCtx {
  sessionTag: string | null;
}

/* ---------- 基础取值 ---------- */

export function isRecord(v: unknown): v is Rec {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

function num(v: unknown): number | null {
  return typeof v === "number" && Number.isFinite(v) ? v : null;
}

function str(v: unknown): string | null {
  if (typeof v === "string") return v;
  if (typeof v === "number" && Number.isFinite(v)) return String(v);
  return null;
}

function strSort(v: unknown): string | null {
  const s = str(v)?.trim() ?? "";
  return s === "" ? null : s;
}

function epochSort(v: unknown): number | null {
  const n = num(v);
  return n !== null && n > 0 ? n : null;
}

function extraSort(v: unknown): SortValue {
  if (typeof v === "number") return Number.isFinite(v) ? v : null;
  if (typeof v === "boolean") return v ? 1 : 0;
  if (typeof v === "string") return strSort(v);
  return null;
}

function asRows(v: unknown): Rec[] {
  return Array.isArray(v) ? v.filter(isRecord) : [];
}

function safeJson(v: unknown): string {
  try {
    return JSON.stringify(v) ?? String(v);
  } catch {
    return String(v);
  }
}

/** 整数求和；无数值 → null；出现非安全整数 / 溢出 → null（金额纪律：不走浮点）。 */
export function sumInt(rows: readonly Rec[], key: string): number | null {
  let acc = 0;
  let seen = false;
  for (const r of rows) {
    const v = r[key];
    if (typeof v !== "number") continue;
    if (!Number.isSafeInteger(v)) return null;
    acc += v;
    if (!Number.isSafeInteger(acc)) return null;
    seen = true;
  }
  return seen ? acc : null;
}

/* ---------- Cell 构造 ---------- */

const dash = (): Cell => ({ text: "--" });

export function e4Cell(v: unknown, dp: number, opt: { signed?: boolean; tone?: Tone | "sign" } = {}): Cell {
  const n = num(v);
  if (n === null) return dash();
  if (!Number.isSafeInteger(n)) return { text: fmtFloat(n / 10000, dp), title: String(n) };
  const text = opt.signed ? fmtSignedE4(n, dp) : fmtE4(n, dp);
  const tone = opt.tone === "sign" ? signTone(n) : opt.tone;
  return tone ? { text, tone } : { text };
}

export function e8Cell(v: unknown, dp = 6): Cell {
  const n = num(v);
  if (n === null) return dash();
  if (!Number.isSafeInteger(n)) return { text: fmtFloat(n / 1e8, dp), title: String(n) };
  return { text: fmtE8(n, dp) };
}

export function bpCell(v: unknown, opt: { signed?: boolean; tone?: Tone | "sign" } = {}): Cell {
  const n = num(v);
  if (n === null) return dash();
  if (!Number.isSafeInteger(n)) return { text: `${fmtFloat(n / 100, 2)}%`, title: String(n) };
  const text = opt.signed ? fmtSignedBp(n) : fmtBp(n);
  const tone = opt.tone === "sign" ? signTone(n) : opt.tone;
  return tone ? { text, tone } : { text };
}

export function intCell(v: unknown, suffix = "", tone?: (n: number) => Tone | undefined): Cell {
  const n = num(v);
  if (n === null) return dash();
  const text = (Number.isSafeInteger(n) ? fmtInt(n) : fmtFloat(n)) + suffix;
  const t = tone?.(n);
  return t ? { text, tone: t } : { text };
}

export function epochUsCell(v: unknown, mode: EpochMode = "datetime_ms"): Cell {
  const n = num(v);
  if (n === null) return dash();
  const text = fmtEpochUs(n, mode);
  if (text === "--") return { text, title: String(n) };
  return mode === "datetime_ms" ? { text } : { text, title: fmtEpochUs(n, "datetime_ms") };
}

export function epochMsCell(v: unknown, mode: EpochMode = "datetime_ms"): Cell {
  const n = num(v);
  if (n === null) return dash();
  const text = fmtEpochMs(n, mode);
  if (text === "--") return { text, title: String(n) };
  return mode === "datetime_ms" ? { text } : { text, title: fmtEpochMs(n, "datetime_ms") };
}

export function usDurCell(v: unknown): Cell {
  const n = num(v);
  if (n === null) return dash();
  return { text: Number.isSafeInteger(n) ? `${fmtUs(n)} ms` : `${fmtFloat(n / 1000, 3)} ms` };
}

function msDurCell(v: unknown): Cell {
  const n = num(v);
  return n === null ? dash() : { text: fmtMsDur(n) };
}

function date8Cell(v: unknown): Cell {
  const s = str(v);
  if (s === null || s === "") return dash();
  const text = fmtDate8(s);
  return text === s ? { text } : { text, title: s };
}

function textCell(v: unknown, opt: { mono?: boolean; tone?: Tone; title?: string } = {}): Cell {
  const s = str(v);
  if (s === null || s === "") return dash();
  const c: Cell = { text: s };
  if (opt.mono) c.mono = true;
  if (opt.tone) c.tone = opt.tone;
  if (opt.title) c.title = opt.title;
  return c;
}

/** 证券代码，显示时补名称。 */
function symbolCell(v: unknown): Cell {
  return { ...textCell(v, { mono: true }), codes: true };
}

function shortIdCell(v: unknown, n = 8): Cell {
  const s = str(v);
  if (s === null || s === "") return dash();
  return s.length > n ? { text: `${s.slice(0, n)}…`, title: s, mono: true } : { text: s, mono: true };
}

function boolCell(
  v: unknown,
  yes = "是",
  no = "否",
  tones: { yes?: Tone; no?: Tone } = {},
  as?: "tag" | "dot",
): Cell {
  if (typeof v !== "boolean") return dash();
  const c: Cell = { text: v ? yes : no, title: String(v) };
  const t = v ? tones.yes : tones.no;
  if (t) c.tone = t;
  if (as) c.as = as;
  return c;
}

export function enumCell(
  table: EnumTable,
  raw: unknown,
  opt: { as?: "tag" | "dot"; rawFallback?: boolean; prefix?: string } = {},
): Cell {
  const h: EnumHit = enumZh(table, raw, opt.prefix);
  if (h.label === "--") return dash();
  const c: Cell =
    !h.known && opt.rawFallback ? { text: h.title, title: h.title, tone: "muted" } : { text: h.label, tone: h.tone, title: h.title };
  if (opt.as) c.as = opt.as;
  return c;
}

function chipsCell(v: unknown, opt: { tone?: Tone; empty?: Cell; countSuffix?: string; codes?: true } = {}): Cell {
  if (!Array.isArray(v)) return dash();
  if (v.length === 0) return opt.empty ?? { text: "无", tone: "muted" };
  const chips = v.map((x): Cell => {
    const s = typeof x === "string" ? x : safeJson(x);
    return { text: s, title: s, ...(opt.tone && { tone: opt.tone }), ...(opt.codes && { codes: true }) };
  });
  return { text: `${fmtInt(v.length)}${opt.countSuffix ?? " 项"}`, chips };
}

/** 未登记字段兜底：按键名语义格式化；嵌套对象压成单行 JSON（title 保留全文）。 */
export function genericCell(key: string, v: unknown): Cell {
  if (v === null || v === undefined) return dash();
  if (typeof v === "number") return Number.isFinite(v) ? { text: fmtByKey(key, v) } : dash();
  if (typeof v === "boolean") return { text: v ? "是" : "否", title: String(v) };
  if (typeof v === "string") {
    if (v === "") return dash();
    if (/(_date|_day)$/.test(key) && /^\d{8}$/.test(v)) return { text: fmtDate8(v), title: v };
    return { text: v };
  }
  if (Array.isArray(v) && v.every((x) => x === null || ["string", "number", "boolean"].includes(typeof x))) {
    if (v.length === 0) return { text: "[]", tone: "muted" };
    const s = v.map((x) => String(x)).join(", ");
    return { text: s, title: s };
  }
  const s = safeJson(v);
  return { text: s.length > 160 ? `${s.slice(0, 159)}…` : s, title: s, mono: true };
}

/** 原始值直出（raw 字典 / tick 行等透传字段，不做键名语义推断）。 */
function rawValueCell(v: unknown): Cell {
  if (v === null || v === undefined) return { text: "null", tone: "muted" };
  if (typeof v === "string") return v === "" ? { text: '""', tone: "muted" } : { text: v };
  if (typeof v === "number" || typeof v === "boolean") return { text: String(v), mono: true };
  const s = safeJson(v);
  return { text: s, title: s, mono: true };
}

function stat(label: string, rawKey: string, value: Cell): StatItem {
  return { label, rawKey, value };
}

/* ---------- 键值表构造 ---------- */

interface KvDef {
  key: string;
  label: string;
  cell?: (v: unknown, obj: Rec) => Cell;
  /** 仅在对象含该键时展示 */
  optional?: boolean;
  rawKey?: string;
}

function kvItems(obj: Rec, defs: readonly KvDef[]): KvItemVM[] {
  return defs
    .filter((d) => !d.optional || d.key in obj)
    .map((d) => ({
      label: d.label,
      rawKey: d.rawKey ?? d.key,
      value: d.cell ? d.cell(obj[d.key], obj) : genericCell(d.key, obj[d.key]),
    }));
}

function group(id: string, title: string, items: KvItemVM[]): KvGroupVM {
  return { id, title, items };
}

function keysOf(...defs: (readonly KvDef[])[]): Set<string> {
  const s = new Set<string>();
  for (const list of defs) for (const d of list) s.add(d.key);
  return s;
}

function extraGroup(obj: Rec, known: ReadonlySet<string>, title = "其他字段"): KvGroupVM | null {
  const items: KvItemVM[] = [];
  for (const [k, v] of Object.entries(obj)) {
    if (known.has(k)) continue;
    items.push({ label: k, rawKey: k, value: genericCell(k, v) });
  }
  return items.length > 0 ? group("extra", title, items) : null;
}

function kvView(groups: (KvGroupVM | null)[], note?: string): KvVM {
  const vm: KvVM = { kind: "kv", groups: groups.filter((g): g is KvGroupVM => g !== null && g.items.length > 0) };
  if (note) vm.note = note;
  return vm;
}

/** 顶层未登记字段 → KPI 条追加项（表格类探针）。 */
function extraStats(obj: Rec, known: ReadonlySet<string>): StatItem[] {
  return Object.entries(obj)
    .filter(([k]) => !known.has(k))
    .map(([k, v]) => stat(k, k, genericCell(k, v)));
}

/* ---------- 表格构造 ---------- */

interface ColDef {
  id: string;
  title: string;
  rawKey?: string;
  hint?: string;
  numeric?: boolean;
  mono?: boolean;
  sticky?: boolean;
  wrap?: boolean;
  width?: number;
  /** 可排序列：原始比较值提取器；省略 defaultSort 时数值列先 desc、文本列先 asc */
  sort?: (row: Rec) => SortValue;
  defaultSort?: SortDir;
  /** 本列承载的原始键（排除出扩展列）；缺省 = [rawKey ?? id] */
  consumes?: readonly string[];
  cell: (row: Rec, i: number) => Cell;
}

interface TableOpts {
  hidden?: readonly string[];
  rowKey?: (row: Rec, i: number) => string;
  searchPlaceholder?: string;
  searchText?: (row: Rec) => string;
  facets?: (row: Rec) => Record<string, string>;
  highlight?: (row: Rec) => boolean;
  chips?: ChipDef[];
  stats?: StatItem[];
  empty?: string;
  unit?: string;
  order?: TableVM["order"];
  virtualize?: boolean;
  /** 关闭扩展列追加（行本身是合成结构时） */
  noExtras?: boolean;
  /** 未登记标量扩展列一并启用排序 */
  sortableExtras?: boolean;
}

function collectExtraKeys(rows: readonly Rec[], known: ReadonlySet<string>): string[] {
  const out: string[] = [];
  const seen = new Set<string>();
  for (const r of rows) {
    for (const k of Object.keys(r)) {
      if (known.has(k) || seen.has(k)) continue;
      seen.add(k);
      out.push(k);
    }
  }
  return out;
}

function buildTable(rows: readonly Rec[], defs: readonly ColDef[], opts: TableOpts = {}): TableVM {
  const known = new Set<string>(opts.hidden ?? []);
  for (const d of defs) for (const k of d.consumes ?? [d.rawKey ?? d.id]) known.add(k);
  const extraKeys = opts.noExtras ? [] : collectExtraKeys(rows, known);

  const columns: ColSpec[] = defs.map((d) => {
    const c: ColSpec = { id: d.id, title: d.title, rawKey: d.rawKey ?? d.id };
    if (d.hint) c.hint = d.hint;
    if (d.numeric) c.numeric = true;
    if (d.mono) c.mono = true;
    if (d.sticky) c.sticky = true;
    if (d.wrap) c.wrap = true;
    if (d.width !== undefined) c.width = d.width;
    if (d.sort) c.defaultSort = d.defaultSort ?? (d.numeric ? "desc" : "asc");
    return c;
  });
  for (const k of extraKeys) {
    const numeric = rows.some((r) => typeof r[k] === "number");
    const extraCol: ColSpec = { id: `x:${k}`, title: k, rawKey: k, extra: true, numeric };
    if (opts.sortableExtras && rows.some((r) => extraSort(r[k]) !== null)) {
      extraCol.defaultSort = numeric ? "desc" : "asc";
    }
    columns.push(extraCol);
  }

  const hasSort = columns.some((c) => c.defaultSort !== undefined);

  const vmRows: RowVM[] = rows.map((row, i) => {
    const cells: Record<string, Cell> = {};
    for (const d of defs) cells[d.id] = d.cell(row, i);
    for (const k of extraKeys) cells[`x:${k}`] = genericCell(k, row[k]);
    const vmRow: RowVM = {
      key: opts.rowKey ? opts.rowKey(row, i) : String(i),
      cells,
      highlight: opts.highlight?.(row) ?? false,
      search: opts.searchText ? opts.searchText(row).toLowerCase() : "",
      facets: opts.facets?.(row) ?? {},
    };
    if (hasSort) {
      const sortValues: Record<string, SortValue> = {};
      for (const d of defs) {
        if (d.sort) sortValues[d.id] = d.sort(row);
      }
      for (const c of columns) {
        if (c.extra && c.defaultSort) sortValues[c.id] = extraSort(row[c.rawKey]);
      }
      vmRow.sortValues = sortValues;
    }
    return vmRow;
  });

  const vm: TableVM = {
    kind: "table",
    columns,
    rows: vmRows,
    empty: opts.empty ?? "空集合",
    unit: opts.unit ?? "条",
    stats: opts.stats ?? [],
  };
  if (opts.searchPlaceholder) vm.searchPlaceholder = opts.searchPlaceholder;
  if (opts.chips) vm.chips = opts.chips;
  if (opts.order) vm.order = opts.order;
  if (opts.virtualize !== undefined) vm.virtualize = opts.virtualize;
  return vm;
}

/* ---------- 表格交互（检索 / 芯片 / 排序 / 虚拟窗口）纯函数 ---------- */

const STR_COLLATOR = new Intl.Collator("zh-CN", { numeric: true, sensitivity: "variant" });

function isMissingSort(v: SortValue | undefined): v is null | undefined {
  return v === null || v === undefined || v === "" || (typeof v === "number" && !Number.isFinite(v));
}

/** 单列值比较：缺失值（null / "--"）在升序与降序下恒置底；相等返回 0 交由稳定排序保持原相对次序。 */
export function compareSortValues(a: SortValue | undefined, b: SortValue | undefined, dir: SortDir): number {
  const aMissing = isMissingSort(a);
  const bMissing = isMissingSort(b);
  if (aMissing && bMissing) return 0;
  if (aMissing) return 1;
  if (bMissing) return -1;
  let cmp: number;
  if (typeof a === "number" && typeof b === "number") {
    cmp = a < b ? -1 : a > b ? 1 : 0;
  } else if (typeof a === "string" && typeof b === "string") {
    const c = STR_COLLATOR.compare(a, b);
    cmp = c !== 0 ? c : a < b ? -1 : a > b ? 1 : 0;
  } else {
    cmp = typeof a === "number" ? -1 : 1;
  }
  if (cmp === 0) return 0;
  return dir === "asc" ? cmp : -cmp;
}

/** 三态点击循环：未排序/换列 → initialDir → 反向 → null（恢复默认顺序）。 */
export function nextSort(prev: SortState | null, key: string, initialDir: SortDir = "asc"): SortState | null {
  if (!prev || prev.key !== key) return { key, dir: initialDir };
  const opposite: SortDir = initialDir === "asc" ? "desc" : "asc";
  return prev.dir === initialDir ? { key, dir: opposite } : null;
}

/** 列集合变更（如多账户 → 单账户隐藏账户列）时，若被排序列已不存在或不可排则回退 null。 */
export function resolveSort(columns: readonly ColSpec[], sort: SortState | null): SortState | null {
  if (!sort) return null;
  return columns.some((c) => c.id === sort.key && c.defaultSort !== undefined) ? sort : null;
}

/** 按列稳定排序；sort=null 时原样返回同一引用（避免无谓重置滚动）。 */
export function sortRows(rows: RowVM[], sort: SortState | null): RowVM[] {
  if (!sort) return rows;
  const { key, dir } = sort;
  return [...rows].sort((ra, rb) => compareSortValues(ra.sortValues?.[key], rb.sortValues?.[key], dir));
}

/** 检索词（小写包含）+ 芯片维度过滤；无条件时原样返回同一引用（避免无谓重置滚动）。 */
export function filterRows(rows: RowVM[], query: string, chip: ChipDef | null | undefined): RowVM[] {
  const q = query.trim().toLowerCase();
  const facet = chip?.facet;
  const values = chip?.values;
  if (!q && (!facet || !values)) return rows;
  return rows.filter(
    (r) => (!q || r.search.includes(q)) && (!facet || !values || values.includes(r.facets[facet] ?? "")),
  );
}

export function orderRows(rows: RowVM[], order: "asc" | "desc"): RowVM[] {
  return order === "asc" ? rows : [...rows].reverse();
}

/**
 * 芯片选中态解析：chipId 指向已消失的芯片（如 sessionTag 清空后「仅本会话 Tag」被移除）时，
 * 不过滤（chip=null）且高亮回落到首个芯片（「全部」），避免出现无任何芯片被选中的悬空态。
 */
export function resolveChip(
  chips: readonly ChipDef[] | undefined,
  chipId: string | null,
): { chip: ChipDef | null; activeId: string | null } {
  const chip = chips?.find((c) => c.id === chipId) ?? null;
  return { chip, activeId: chip?.id ?? chips?.[0]?.id ?? null };
}

export { virtualWindow, VT_OVERSCAN, VT_ROW_H, VT_THRESHOLD } from "./virtual";

/* ---------- 探针构造器 ---------- */

export type Parts = { kpis: StatItem[]; tabs: SubTabVM[] };
type Builder = (r: unknown, ctx: BuildCtx, resp: ProbeResp) => Parts;

function single(body: BodyVM, kpis: StatItem[] = [], label = "结果"): Parts {
  return { kpis, tabs: [{ id: "main", label, body }] };
}

function unrecognized(): Parts {
  return single({ kind: "empty", text: "结果结构无法识别，请查看「原始 JSON」" });
}

const gtZero = (tone: Tone) => (n: number): Tone | undefined => (n > 0 ? tone : undefined);

/* #1 sys.ping */
const PING_DEFS: KvDef[] = [
  { key: "pong", label: "心跳响应", cell: (v) => boolCell(v, "正常", "异常", { yes: "ok", no: "danger" }, "dot") },
  { key: "instance_id", label: "Agent 实例 ID", cell: (v) => textCell(v, { mono: true }) },
  { key: "aseq_at", label: "当前事件序号", cell: (v) => intCell(v) },
];

function buildPing(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const kpis = [
    stat("心跳响应", "pong", boolCell(r["pong"], "正常", "异常", { yes: "ok", no: "danger" }, "dot")),
    stat("Agent 实例", "instance_id", shortIdCell(r["instance_id"])),
    stat("事件序号", "aseq_at", intCell(r["aseq_at"])),
  ];
  return single(kvView([group("ping", "链路心跳", kvItems(r, PING_DEFS)), extraGroup(r, keysOf(PING_DEFS))]), kpis);
}

/* #2 sys.info */
const INFO_IDENT: KvDef[] = [
  { key: "agent_id", label: "Agent 标识", cell: (v) => textCell(v, { mono: true }) },
  { key: "provider", label: "券商通道" },
  { key: "instance_id", label: "实例 ID", cell: (v) => textCell(v, { mono: true }) },
  { key: "agent_version", label: "Agent 版本" },
  { key: "py_version", label: "Python 版本" },
  { key: "dispatch_mode", label: "分发模式", cell: (v) => enumCell(DISPATCH_MODE, v, { rawFallback: true }) },
  { key: "trade_callback_mode", label: "成交回报模式" },
  { key: "resident_driver", label: "常驻驱动", cell: (v) => enumCell(RESIDENT_DRIVER, v, { rawFallback: true }) },
  { key: "boot_us", label: "启动时间", cell: (v) => epochUsCell(v) },
  { key: "aseq_head", label: "最新事件序号", cell: (v) => intCell(v) },
  { key: "lease_gen", label: "租约代次", cell: (v) => intCell(v) },
  { key: "gateway_url_active", label: "当前网关地址", cell: (v) => textCell(v, { mono: true }) },
  { key: "transport_failovers", label: "链路切换次数", cell: (v) => intCell(v, "", gtZero("warn")) },
];
const INFO_LOG: KvDef[] = [
  { key: "log_mode", label: "日志模式", cell: (v) => enumCell(LOG_MODE, v, { rawFallback: true }) },
  {
    key: "log_error",
    label: "日志降级错误",
    cell: (v) => (typeof v === "string" && v !== "" ? { text: v, tone: "danger" } : { text: "无", tone: "ok" }),
  },
  { key: "log_ring_dropped", label: "内存日志丢弃数", cell: (v) => intCell(v, "", gtZero("warn")) },
  { key: "download_queue", label: "历史下载队列数", cell: (v) => intCell(v) },
  { key: "main_timer", label: "主线程定时器", cell: (v) => boolCell(v) },
  { key: "main_timer_reused", label: "复用主定时器", cell: (v) => boolCell(v) },
  { key: "x_layer_enabled", label: "X 层接口启用", cell: (v) => boolCell(v) },
];
const INFO_QUOTE: KvDef[] = [
  { key: "whole_quote_active", label: "全推行情启用", cell: (v) => boolCell(v) },
  { key: "active_quote_subs", label: "活跃订阅标的", cell: (v) => chipsCell(v, { countSuffix: " 个", codes: true }) },
  { key: "orphan_subs_pending", label: "待回收孤儿订阅", cell: (v) => intCell(v, "", gtZero("warn")) },
  { key: "orphan_subs_reclaimed", label: "已回收孤儿订阅", cell: (v) => intCell(v) },
  { key: "orphan_subs_discarded", label: "已丢弃孤儿订阅", cell: (v) => intCell(v, "", gtZero("warn")) },
  { key: "boot_inline_unsub_us", label: "启动同步退订耗时", cell: (v) => usDurCell(v) },
];
const INFO_CAPS: KvDef[] = [
  {
    key: "missing_api",
    label: "缺失必需 API",
    cell: (v) => chipsCell(v, { tone: "danger", empty: { text: "无", tone: "ok" } }),
  },
  { key: "caps", label: "已具备能力", cell: (v) => chipsCell(v), optional: true },
];
const PUMP_DEFS: KvDef[] = [
  { key: "running", label: "运行中", cell: (v) => boolCell(v, "是", "否", { yes: "ok", no: "warn" }, "dot") },
  { key: "connected", label: "链路已连", cell: (v) => boolCell(v, "是", "否", { yes: "ok", no: "danger" }, "dot") },
  { key: "ticks", label: "泵循环次数", cell: (v) => intCell(v) },
  { key: "rpcs_executed", label: "已执行 RPC 数", cell: (v) => intCell(v) },
  { key: "pump_jitter_p99_ms", label: "泵抖动 P99", cell: (v) => msDurCell(v) },
  { key: "rx_bytes", label: "累计接收字节", cell: (v) => intCell(v, " B") },
  { key: "disconnects", label: "断连次数", cell: (v) => intCell(v, "", gtZero("warn")) },
  { key: "last_disconnect_reason", label: "最近断连原因" },
];
const DRIVER_DEFS: KvDef[] = [
  { key: "kind", label: "驱动类型", rawKey: "driver.kind", cell: (v) => enumCell(RESIDENT_DRIVER, v, { rawFallback: true }), optional: true },
  { key: "ticks", label: "驱动循环次数", rawKey: "driver.ticks", cell: (v) => intCell(v), optional: true },
  { key: "gate_skips", label: "门控跳过次数", rawKey: "driver.gate_skips", cell: (v) => intCell(v, "", gtZero("warn")), optional: true },
  { key: "reentry_skips", label: "重入跳过次数", rawKey: "driver.reentry_skips", cell: (v) => intCell(v, "", gtZero("warn")), optional: true },
  { key: "timer_api", label: "定时器接口", rawKey: "driver.timer_api", optional: true },
  { key: "timer_id", label: "定时器 ID", rawKey: "driver.timer_id", cell: (v) => intCell(v), optional: true },
  { key: "fallback", label: "降级路径", rawKey: "driver.fallback", optional: true },
  { key: "overruns", label: "超时节拍数", rawKey: "driver.overruns", cell: (v) => intCell(v, "", gtZero("warn")), optional: true },
  { key: "starved_ticks", label: "饥饿节拍数", rawKey: "driver.starved_ticks", cell: (v) => intCell(v, "", gtZero("warn")), optional: true },
  { key: "throttled", label: "节流中", rawKey: "driver.throttled", cell: (v) => boolCell(v, "是", "否", { yes: "warn", no: "ok" }, "dot"), optional: true },
];

export interface ApiLayerRow {
  canonical: string;
  layer: string;
  actual: string;
}

/** api_layers：{ canonical: "LAYER:actualName" } → 行（按标准 API 名排序）。 */
export function parseApiLayers(v: unknown): ApiLayerRow[] {
  if (!isRecord(v)) return [];
  return Object.entries(v)
    .map(([canonical, raw]) => {
      const s = typeof raw === "string" ? raw : safeJson(raw);
      const i = s.indexOf(":");
      return i >= 0 ? { canonical, layer: s.slice(0, i), actual: s.slice(i + 1) } : { canonical, layer: "", actual: s };
    })
    .sort((a, b) => (a.canonical < b.canonical ? -1 : a.canonical > b.canonical ? 1 : 0));
}

function buildInfo(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const pump = r["pump"];
  const pumpGroup: KvGroupVM = isRecord(pump)
    ? group("pump", "常驻泵统计（pump）", [
        ...kvItems(pump, PUMP_DEFS),
        ...(extraGroup(pump, keysOf(PUMP_DEFS))?.items ?? []).map((it) => ({ ...it, rawKey: `pump.${it.rawKey}` })),
      ])
    : group("pump", "常驻泵统计（pump）", [
        { label: "常驻泵", rawKey: "pump", value: { text: "未启用（pump=null）", tone: "muted" } },
      ]);
  const driver = r["driver"];
  const driverGroup: KvGroupVM | null = isRecord(driver)
    ? group("driver", "驱动统计（driver）", [
        ...kvItems(driver, DRIVER_DEFS),
        ...(extraGroup(driver, keysOf(DRIVER_DEFS))?.items ?? []).map((it) => ({ ...it, rawKey: `driver.${it.rawKey}` })),
      ])
    : null;
  const known = keysOf(INFO_IDENT, INFO_LOG, INFO_QUOTE, INFO_CAPS);
  known.add("pump");
  known.add("api_layers");
  known.add("driver");
  const missing = Array.isArray(r["missing_api"]) ? (r["missing_api"] as unknown[]).length : null;
  const kpis = [
    stat("Agent 版本", "agent_version", textCell(r["agent_version"])),
    stat("Python", "py_version", textCell(r["py_version"])),
    stat("分发模式", "dispatch_mode", enumCell(DISPATCH_MODE, r["dispatch_mode"], { rawFallback: true })),
    stat("日志模式", "log_mode", enumCell(LOG_MODE, r["log_mode"], { rawFallback: true })),
    stat(
      "缺失 API",
      "missing_api",
      missing === null ? dash() : missing > 0 ? { text: `${missing} 项`, tone: "danger", as: "dot" } : { text: "无", tone: "ok", as: "dot" },
    ),
  ];
  const overview = kvView([
    group("ident", "身份与运行", kvItems(r, INFO_IDENT)),
    group("log", "日志与任务队列", kvItems(r, INFO_LOG)),
    group("quote", "行情订阅与孤儿回收", kvItems(r, INFO_QUOTE)),
    group("caps", "能力与缺失", kvItems(r, INFO_CAPS)),
    pumpGroup,
    driverGroup,
    extraGroup(r, known),
  ]);
  const tabs: SubTabVM[] = [{ id: "overview", label: "运行概况", body: overview }];
  const layers = parseApiLayers(r["api_layers"]);
  if (layers.length > 0) {
    const rows: Rec[] = layers.map((l) => ({ ...l }));
    tabs.push({
      id: "api_layers",
      label: `API 路由表 (${layers.length})`,
      body: buildTable(
        rows,
        [
          {
            id: "canonical",
            title: "标准 API",
            rawKey: "api_layers.<key>",
            mono: true,
            sticky: true,
            cell: (x) => textCell(x["canonical"], { mono: true }),
          },
          {
            id: "layer",
            title: "解析层",
            rawKey: "api_layers.<value> 前缀",
            width: 72,
            cell: (x) => (x["layer"] === "" ? dash() : enumCell(API_LAYER, x["layer"], { as: "tag", rawFallback: true })),
          },
          {
            id: "actual",
            title: "宿主绑定名",
            rawKey: "api_layers.<value> 后缀",
            mono: true,
            cell: (x) => textCell(x["actual"], { mono: true }),
          },
        ],
        {
          noExtras: true,
          searchPlaceholder: "搜索 API / 绑定名",
          searchText: (x) => `${String(x["canonical"])} ${String(x["layer"])} ${String(x["actual"])}`,
          unit: "项",
          empty: "无 API 路由",
        },
      ),
    });
  }
  return { kpis, tabs };
}

/* #3 sys.dispatch_status */
function buildDispatchStatus(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const entries = isRecord(r["entries"]) ? r["entries"] : {};
  const rows: Rec[] = Object.entries(entries).map(([key, e]) => (isRecord(e) ? { ...e, key } : { key, value: e }));
  const known = new Set(["instance_id", "evicted", "boot_us", "entries", "aseq_at"]);
  const kpis = [
    stat("实例 ID", "instance_id", shortIdCell(r["instance_id"])),
    stat("启动时间", "boot_us", epochUsCell(r["boot_us"])),
    stat("已淘汰", "evicted", intCell(r["evicted"], "", gtZero("warn"))),
    stat("当前序号", "aseq_at", intCell(r["aseq_at"])),
    ...extraStats(r, known),
  ];
  const table = buildTable(
    rows,
    [
      { id: "key", title: "分发键", mono: true, sticky: true, width: 128, cell: (x) => textCell(x["key"], { mono: true }) },
      { id: "state", title: "执行状态", width: 96, cell: (x) => enumCell(JOURNAL_STATE, x["state"], { as: "dot" }) },
      { id: "sid", title: "会话号", numeric: true, width: 64, cell: (x) => intCell(x["sid"]) },
      { id: "t_recv_us", title: "接收时间", numeric: true, width: 104, cell: (x) => epochUsCell(x["t_recv_us"], "time_ms") },
      { id: "t_done_us", title: "完成时间", numeric: true, width: 104, cell: (x) => epochUsCell(x["t_done_us"], "time_ms") },
      {
        id: "dur",
        title: "处理耗时",
        rawKey: "t_done_us - t_recv_us",
        numeric: true,
        width: 96,
        consumes: [],
        cell: (x) => {
          const a = num(x["t_recv_us"]);
          const b = num(x["t_done_us"]);
          return a !== null && b !== null && a > 0 && b > 0 && b >= a ? usDurCell(b - a) : dash();
        },
      },
      { id: "err_code", title: "错误码", mono: true, width: 140, cell: (x) => textCell(x["err_code"], { mono: true, tone: "danger" }) },
      { id: "err_msg", title: "错误说明", wrap: true, cell: (x) => textCell(x["err_msg"], { tone: "danger" }) },
    ],
    {
      rowKey: (x) => String(x["key"]),
      searchPlaceholder: "搜索分发键 / 状态 / 错误",
      searchText: (x) => `${String(x["key"])} ${String(x["state"] ?? "")} ${String(x["err_code"] ?? "")} ${String(x["err_msg"] ?? "")}`,
      empty: "无匹配的分发记录（最近无挂撤单键或均未命中 Agent 分发日志）",
    },
  );
  return single(table, kpis);
}

/* #13 sys.logs */
export interface LogRecord {
  seq: number | null;
  ts_us: number | null;
  level: string;
  logger: string;
  message: string;
  extra: Rec;
}

/** records 主形态为 5 元位置数组 [seq, ts_us, level, logger, message]；兼容对象形态 {seq, ts_us, level, logger, msg|message}。 */
export function parseLogRecord(x: unknown): LogRecord | null {
  if (Array.isArray(x)) {
    return {
      seq: num(x[0]),
      ts_us: num(x[1]),
      level: str(x[2]) ?? "",
      logger: str(x[3]) ?? "",
      message: x.length > 4 ? (str(x[4]) ?? safeJson(x[4])) : "",
      extra: x.length > 5 ? { "record[5+]": x.slice(5) } : {},
    };
  }
  if (isRecord(x)) {
    const { seq, ts_us, ts_ms, level, levelname, logger, name, msg, message, ...rest } = x;
    const tsMs = num(ts_ms);
    return {
      seq: num(seq),
      ts_us: num(ts_us) ?? (tsMs !== null ? tsMs * 1000 : null),
      level: str(level) ?? str(levelname) ?? "",
      logger: str(logger) ?? str(name) ?? "",
      message: str(msg) ?? str(message) ?? "",
      extra: rest,
    };
  }
  return null;
}

function logLevelFacet(level: string): string {
  const u = level.trim().toUpperCase();
  if (u === "CRITICAL") return "ERROR";
  if (u === "WARN") return "WARNING";
  return u;
}

function buildLogs(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const recs = Array.isArray(r["records"]) ? (r["records"] as unknown[]) : [];
  const rows: Rec[] = [];
  for (const x of recs) {
    const p = parseLogRecord(x);
    if (p) rows.push({ ...p.extra, seq: p.seq, ts_us: p.ts_us, level: p.level, logger: p.logger, message: p.message });
  }
  const known = new Set(["records", "next_seq", "dropped", "log_mode", "aseq_at"]);
  const kpis = [
    stat("下一序号", "next_seq", intCell(r["next_seq"])),
    stat("环缓冲丢弃", "dropped", intCell(r["dropped"], "", gtZero("warn"))),
    stat("日志模式", "log_mode", enumCell(LOG_MODE, r["log_mode"], { rawFallback: true })),
    stat("当前序号", "aseq_at", intCell(r["aseq_at"])),
    ...extraStats(r, known),
  ];
  const table = buildTable(
    rows,
    [
      { id: "seq", title: "序号", rawKey: "record[0] (seq)", consumes: ["seq"], numeric: true, width: 64, cell: (x) => intCell(x["seq"]) },
      {
        id: "ts",
        title: "时间",
        rawKey: "record[1] (ts_us)",
        consumes: ["ts_us"],
        numeric: true,
        width: 104,
        cell: (x) => epochUsCell(x["ts_us"], "time_ms"),
      },
      {
        id: "level",
        title: "级别",
        rawKey: "record[2] (level)",
        consumes: ["level"],
        width: 78,
        cell: (x) => enumCell(LOG_LEVEL, x["level"], { as: "tag", rawFallback: true }),
      },
      {
        id: "logger",
        title: "日志模块",
        rawKey: "record[3] (logger)",
        consumes: ["logger"],
        mono: true,
        width: 180,
        cell: (x) => textCell(x["logger"], { mono: true }),
      },
      {
        id: "message",
        title: "日志内容",
        rawKey: "record[4] (message)",
        consumes: ["message"],
        wrap: true,
        cell: (x) => textCell(x["message"]),
      },
    ],
    {
      // seq 在环缓冲回卷 / 对象形态混排时可能重复，追加下标保证 React key 唯一
      rowKey: (x, i) => (typeof x["seq"] === "number" ? `s${x["seq"]}#${i}` : `i${i}`),
      searchPlaceholder: "搜索模块 / 内容",
      searchText: (x) => `${String(x["logger"])} ${String(x["message"])}`,
      facets: (x) => ({ level: logLevelFacet(String(x["level"] ?? "")) }),
      chips: [
        { id: "all", label: "全部" },
        { id: "ERROR", label: "ERROR", title: "ERROR + CRITICAL", facet: "level", values: ["ERROR"] },
        { id: "WARNING", label: "WARNING", facet: "level", values: ["WARNING"] },
        { id: "INFO", label: "INFO", facet: "level", values: ["INFO"] },
        { id: "DEBUG", label: "DEBUG", facet: "level", values: ["DEBUG"] },
      ],
      virtualize: false,
      empty: "无日志记录",
    },
  );
  return single(table, kpis);
}

/* #4 query_account */
const amt = (v: unknown): Cell => e4Cell(v, 2);
const ACCT_BASE: KvDef[] = [
  { key: "account_id", label: "账户 ID", cell: (v) => textCell(v, { mono: true }) },
  { key: "account_type", label: "账户类型", cell: (v) => enumCell(ACCOUNT_TYPE, v, { as: "tag" }) },
  { key: "total_asset_e4", label: "总资产(元)", cell: amt },
  { key: "available_cash_e4", label: "可用资金(元)", cell: amt },
  { key: "frozen_cash_e4", label: "冻结资金(元)", cell: amt },
  { key: "market_value_e4", label: "证券市值(元)", cell: amt },
  { key: "withdrawable_e4", label: "可取资金(元)", cell: amt },
  { key: "position_pnl_e4", label: "持仓盈亏(元)", cell: (v) => e4Cell(v, 2, { signed: true, tone: "sign" }) },
];

/** 维持担保比例：<130% danger / <150% warn / 其余 ok。 */
export function maintenanceTone(bp: number): Tone {
  return bp < 13000 ? "danger" : bp < 15000 ? "warn" : "ok";
}

const mrCell = (v: unknown): Cell => {
  const n = num(v);
  return n === null ? dash() : bpCell(n, { tone: maintenanceTone(n) });
};
const ACCT_CREDIT_CORE: KvDef[] = [
  { key: "net_asset_e4", label: "净资产(元)", cell: amt },
  { key: "maintenance_ratio_bp", label: "维持担保比例", cell: mrCell },
  { key: "available_margin_e4", label: "可用保证金(元)", cell: amt },
  { key: "collateral_buy_available_e4", label: "担保品可买资金(元)", cell: amt },
  { key: "total_debt_e4", label: "总负债(元)", cell: amt },
  { key: "fin_debt_e4", label: "融资负债(元)", cell: amt },
  { key: "slo_debt_e4", label: "融券负债(元)", cell: amt },
  { key: "slo_market_value_e4", label: "融券市值(元)", cell: amt },
];
const ACCT_CREDIT_QUOTA: KvDef[] = [
  { key: "fin_quota_max_e4", label: "融资授信额度(元)", cell: amt },
  { key: "fin_quota_available_e4", label: "融资可用额度(元)", cell: amt },
  { key: "fin_quota_used_e4", label: "融资已用额度(元)", cell: amt },
  { key: "slo_quota_max_e4", label: "融券授信额度(元)", cell: amt },
  { key: "slo_quota_available_e4", label: "融券可用额度(元)", cell: amt },
  { key: "slo_quota_used_e4", label: "融券已用额度(元)", cell: amt },
  { key: "slo_sell_balance_e4", label: "融券卖出资金(元)", cell: amt },
  { key: "used_slo_sell_balance_e4", label: "已用融券卖出资金(元)", cell: amt },
  { key: "surplus_slo_sell_balance_e4", label: "剩余融券卖出资金(元)", cell: amt },
];
const interestCell = (field: string) => (v: unknown): Cell => {
  const c = amt(v);
  return c.text === "--" ? c : { ...c, title: `QMT ${field}：累计利息口径，不含费用（区别于息费 *_fee_e4）` };
};
const ACCT_INTEREST: KvDef[] = [
  { key: "fin_interest_e4", label: "融资合约利息(元)", cell: interestCell("m_dFinCompactInterest") },
  { key: "slo_interest_e4", label: "融券合约利息(元)", cell: interestCell("m_dSloCompactInterest") },
];
// m_dFinFee / m_dSloFee 仅「查柜台」CCreditDetail 提供；ACCOUNT 快照恒缺 → 存在才显示
const ACCT_FEE: KvDef[] = [
  { key: "fin_fee_e4", label: "融资息费(元)", cell: amt, optional: true },
  { key: "slo_fee_e4", label: "融券息费(元)", cell: amt, optional: true },
];
const ACCT_OBS: KvDef[] = [{ key: "obs_us", label: "快照观测时间", cell: (v) => epochUsCell(v) }];
const CREDIT_OPTIONAL_BASE: ReadonlySet<string> = new Set(["frozen_cash_e4", "position_pnl_e4"]);

function buildAccount(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const credit = r["account_type"] === "CREDIT" || "maintenance_ratio_bp" in r || "net_asset_e4" in r;
  const known = keysOf(ACCT_BASE, ACCT_CREDIT_CORE, ACCT_CREDIT_QUOTA, ACCT_INTEREST, ACCT_FEE, ACCT_OBS);
  if (!credit) {
    const kpis = [
      stat("总资产", "total_asset_e4", amt(r["total_asset_e4"])),
      stat("可用资金", "available_cash_e4", amt(r["available_cash_e4"])),
      stat("证券市值", "market_value_e4", amt(r["market_value_e4"])),
      stat("持仓盈亏", "position_pnl_e4", e4Cell(r["position_pnl_e4"], 2, { signed: true, tone: "sign" })),
      stat("可取资金", "withdrawable_e4", amt(r["withdrawable_e4"])),
    ];
    return single(
      kvView([
        group("base", "基础资产", kvItems(r, ACCT_BASE)),
        group("obs", "快照时间", kvItems(r, ACCT_OBS)),
        extraGroup(r, known),
      ]),
      kpis,
    );
  }
  const kpis = [
    stat("总资产", "total_asset_e4", amt(r["total_asset_e4"])),
    stat("净资产", "net_asset_e4", amt(r["net_asset_e4"])),
    stat("维保比例", "maintenance_ratio_bp", mrCell(r["maintenance_ratio_bp"])),
    stat("总负债", "total_debt_e4", amt(r["total_debt_e4"])),
    stat("可用保证金", "available_margin_e4", amt(r["available_margin_e4"])),
  ];
  // 两融账户柜台不返回冻结资金 / 持仓盈亏时整行隐藏，不显示无意义的「--」
  const base = ACCT_BASE.filter((d) => !CREDIT_OPTIONAL_BASE.has(d.key) || d.key in r);
  return single(
    kvView([
      group("base", "基础资产", kvItems(r, base)),
      group("credit", "两融核心与负债", kvItems(r, ACCT_CREDIT_CORE)),
      group("quota", "两融额度与专户", kvItems(r, ACCT_CREDIT_QUOTA)),
      group("fee", "利息费用与快照时间", kvItems(r, [...ACCT_INTEREST, ...ACCT_FEE, ...ACCT_OBS])),
      extraGroup(r, known),
    ]),
    kpis,
  );
}

function distinctCount(rows: readonly Rec[], key: string): number {
  const s = new Set<string>();
  for (const r of rows) if (r[key] !== undefined && r[key] !== null && r[key] !== "") s.add(String(r[key]));
  return s.size;
}

/* #5 query_positions */
function buildPositions(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const rows = asRows(r["positions"]);
  const multi = distinctCount(rows, "account_id") > 1;
  const pxDp = inferE4Dp(rows.flatMap((x) => [num(x["cost_price_e4"]), num(x["last_price_e4"])]));
  const defs: ColDef[] = [
    {
      id: "symbol",
      title: "标的",
      mono: true,
      sticky: true,
      width: 104,
      sort: (x) => strSort(x["symbol"]),
      cell: (x) => textCell(x["symbol"], { mono: true }),
    },
    {
      id: "name",
      title: "名称",
      width: 100,
      sort: (x) => strSort(x["name"]),
      cell: (x) => textCell(x["name"]),
    },
    { id: "total_qty", title: "总持仓", numeric: true, width: 88, sort: (x) => num(x["total_qty"]), cell: (x) => intCell(x["total_qty"]) },
    { id: "available_qty", title: "可用", numeric: true, width: 88, sort: (x) => num(x["available_qty"]), cell: (x) => intCell(x["available_qty"]) },
    { id: "frozen_qty", title: "冻结", numeric: true, width: 72, sort: (x) => num(x["frozen_qty"]), cell: (x) => intCell(x["frozen_qty"]) },
    { id: "yesterday_qty", title: "昨仓", numeric: true, width: 88, sort: (x) => num(x["yesterday_qty"]), cell: (x) => intCell(x["yesterday_qty"]) },
    { id: "today_qty", title: "今仓", numeric: true, width: 72, sort: (x) => num(x["today_qty"]), cell: (x) => intCell(x["today_qty"]) },
    { id: "on_road_qty", title: "在途", numeric: true, width: 72, sort: (x) => num(x["on_road_qty"]), cell: (x) => intCell(x["on_road_qty"]) },
    { id: "cost_price_e4", title: "成本价", numeric: true, width: 88, sort: (x) => num(x["cost_price_e4"]), cell: (x) => e4Cell(x["cost_price_e4"], pxDp) },
    { id: "last_price_e4", title: "最新价", numeric: true, width: 88, sort: (x) => num(x["last_price_e4"]), cell: (x) => e4Cell(x["last_price_e4"], pxDp) },
    { id: "market_value_e4", title: "市值(元)", numeric: true, width: 120, sort: (x) => num(x["market_value_e4"]), cell: (x) => amt(x["market_value_e4"]) },
    {
      id: "unrealized_pnl_e4",
      title: "浮动盈亏(元)",
      numeric: true,
      width: 120,
      sort: (x) => num(x["unrealized_pnl_e4"]),
      cell: (x) => e4Cell(x["unrealized_pnl_e4"], 2, { signed: true, tone: "sign" }),
    },
    { id: "obs_us", title: "观测时间", numeric: true, width: 92, sort: (x) => epochSort(x["obs_us"]), cell: (x) => epochUsCell(x["obs_us"], "time") },
    // 多账户列置尾（与委托 / 成交一致），保证首列恒为冻结的「标的」
    ...(multi
      ? [
          {
            id: "account_id",
            title: "账户",
            mono: true,
            width: 120,
            sort: (x: Rec) => strSort(x["account_id"]),
            cell: (x: Rec) => textCell(x["account_id"], { mono: true }),
          },
        ]
      : []),
  ];
  const mv = sumInt(rows, "market_value_e4");
  const pnl = sumInt(rows, "unrealized_pnl_e4");
  const table = buildTable(rows, defs, {
    hidden: ["account_id"],
    rowKey: (x, i) => `${String(x["account_id"] ?? "")}:${String(x["symbol"] ?? "")}#${i}`,
    sortableExtras: true,
    searchPlaceholder: "搜索标的 / 名称",
    searchText: (x) => `${String(x["symbol"] ?? "")} ${String(x["name"] ?? "")}`,
    stats: [
      stat("总市值(元)", "Σ market_value_e4", mv === null ? dash() : amt(mv)),
      stat("总浮动盈亏(元)", "Σ unrealized_pnl_e4", pnl === null ? dash() : e4Cell(pnl, 2, { signed: true, tone: "sign" })),
    ],
    empty: "无持仓",
  });
  return single(table, extraStats(r, new Set(["positions"])));
}

/* #6 query_debts */
function debtKind(v: unknown): string {
  const h = enumZh(DEBT_KIND, v);
  return h.label === "融资" ? "FIN" : h.label === "融券" ? "SLO" : String(v ?? "");
}

/** 合约对账容差（e4）：0.015 元，与 Agent normalize._DEBT_IDENTITY_TOL 一致（容 1 分舍入，≥2 分为异常）。 */
const DEBT_IDENTITY_TOL_E4 = 150;

/** 仅融资合约：合计 − 已还 − 未还 超容差时返回偏差（e4），否则 null（缺项 / 非安全整数 / 融券一律不判）。 */
function debtIdentityGap(x: Rec, total: string, repaid: string, unpaid: string): number | null {
  if (debtKind(x["kind"]) !== "FIN") return null;
  const vals = [num(x[total]), num(x[repaid]), num(x[unpaid])];
  if (vals.some((n) => n === null || !Number.isSafeInteger(n))) return null;
  const [t, p, u] = vals as [number, number, number];
  const step = t - p;
  if (!Number.isSafeInteger(step)) return null;
  const gap = step - u;
  if (!Number.isSafeInteger(gap)) return null;
  return Math.abs(gap) > DEBT_IDENTITY_TOL_E4 ? gap : null;
}

function repaidCell(x: Rec, key: string, gap: number | null, what: string): Cell {
  const c = amt(x[key]);
  return gap === null ? c : { ...c, tone: "warn", title: `${what}对账偏差 ${fmtSignedE4(gap, 2)} 元（合约 ≠ 已还 + 未还）` };
}
const balGap = (x: Rec) => debtIdentityGap(x, "orig_amount_e4", "repaid_amount_e4", "remaining_amount_e4");
const feeGap = (x: Rec) => debtIdentityGap(x, "total_interest_e4", "repaid_interest_e4", "interest_e4");

export const MISSING_RATE_HINT = "柜台未提供（单位保护/旧 Agent），不推测";

function debtRateCell(v: unknown): Cell {
  if (v === null || v === undefined) {
    return { text: "--", title: MISSING_RATE_HINT };
  }
  return bpCell(v);
}

export function buildDebts(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const rows = asRows(r["debts"]);
  let fin = 0;
  let slo = 0;
  for (const x of rows) {
    const k = debtKind(x["kind"]);
    if (k === "FIN") fin += 1;
    else if (k === "SLO") slo += 1;
  }
  const remain = sumInt(rows, "remaining_amount_e4");
  const interest = sumInt(rows, "interest_e4");
  let rateLo = Infinity;
  let rateHi = -Infinity;
  let missingRate = 0;
  for (const x of rows) {
    const rate = num(x["rate_bp"]);
    if (rate !== null && Number.isSafeInteger(rate)) {
      if (rate < rateLo) rateLo = rate;
      if (rate > rateHi) rateHi = rate;
    } else if (rate === null) {
      missingRate += 1;
    }
  }
  const hasRate = rateLo <= rateHi;
  const anomalies = rows.filter((x) => balGap(x) !== null || feeGap(x) !== null).length;
  const table = buildTable(
    rows,
    [
      { id: "symbol", title: "标的", mono: true, sticky: true, width: 104, cell: (x) => textCell(x["symbol"], { mono: true }) },
      { id: "name", title: "名称", width: 100, cell: (x) => textCell(x["name"]) },
      { id: "kind", title: "类型", width: 64, cell: (x) => enumCell(DEBT_KIND, x["kind"], { as: "tag" }) },
      { id: "compact_id", title: "合约编号", mono: true, width: 128, cell: (x) => textCell(x["compact_id"], { mono: true }) },
      { id: "open_date", title: "开仓日期", numeric: true, width: 96, cell: (x) => date8Cell(x["open_date"]) },
      { id: "due_date", title: "到期日期", numeric: true, width: 96, cell: (x) => date8Cell(x["due_date"]) },
      { id: "orig_qty", title: "合约数量", numeric: true, width: 88, cell: (x) => intCell(x["orig_qty"]) },
      { id: "remaining_qty", title: "未还数量", numeric: true, width: 88, cell: (x) => intCell(x["remaining_qty"]) },
      { id: "orig_amount_e4", title: "合约金额(元)", numeric: true, width: 120, cell: (x) => amt(x["orig_amount_e4"]) },
      { id: "repaid_amount_e4", title: "已还金额(元)", numeric: true, width: 120, cell: (x) => repaidCell(x, "repaid_amount_e4", balGap(x), "金额") },
      { id: "remaining_amount_e4", title: "未还金额(元)", numeric: true, width: 120, cell: (x) => amt(x["remaining_amount_e4"]) },
      { id: "total_interest_e4", title: "合约息费(元)", numeric: true, width: 112, cell: (x) => amt(x["total_interest_e4"]) },
      { id: "repaid_interest_e4", title: "已还息费(元)", numeric: true, width: 112, cell: (x) => repaidCell(x, "repaid_interest_e4", feeGap(x), "息费") },
      { id: "interest_e4", title: "未还息费(元)", numeric: true, width: 112, cell: (x) => amt(x["interest_e4"]) },
      { id: "rate_bp", title: "年利率", hint: "合约年化利率（bp 整数，329 = 3.29%）", numeric: true, width: 80, cell: (x) => debtRateCell(x["rate_bp"]) },
      { id: "defer_times", title: "展期次数", numeric: true, width: 80, cell: (x) => intCell(x["defer_times"]) },
      { id: "renewal_status", title: "展期状态", width: 96, cell: (x) => enumCell(QMT_COMPACT_RENEWAL_STATUS, x["renewal_status"], { as: "tag" }) },
    ],
    {
      searchPlaceholder: "搜索标的 / 名称 / 合约号",
      searchText: (x) => `${String(x["symbol"] ?? "")} ${String(x["name"] ?? "")} ${String(x["compact_id"] ?? "")}`,
      facets: (x) => ({ kind: debtKind(x["kind"]) }),
      chips: [
        { id: "all", label: "全部" },
        { id: "FIN", label: "融资", title: "kind=FIN", facet: "kind", values: ["FIN"] },
        { id: "SLO", label: "融券", title: "kind=SLO", facet: "kind", values: ["SLO"] },
      ],
      stats: [
        stat("融资 / 融券", "kind", { text: `${fin} / ${slo}` }),
        stat("未还总金额(元)", "Σ remaining_amount_e4", remain === null ? dash() : amt(remain)),
        stat("未还总息费(元)", "Σ interest_e4", interest === null ? dash() : amt(interest)),
        ...(hasRate
          ? [stat("年利率", "rate_bp", { text: rateLo === rateHi ? fmtBp(rateLo) : `${fmtBp(rateLo)} ~ ${fmtBp(rateHi)}` })]
          : []),
        ...(missingRate > 0 ? [stat("缺利率", "rate_bp=null", { text: `${missingRate} 条`, title: MISSING_RATE_HINT })] : []),
        ...(anomalies > 0 ? [stat("对账异常", "合约 = 已还 + 未还", { text: `${anomalies} 条`, tone: "warn" })] : []),
      ],
      empty: "无两融负债",
    },
  );
  return single(table, extraStats(r, new Set(["debts"])));
}

/* #7 query_orders / #8 query_trades 共用列 */
function symbolOf(x: Rec): Cell {
  const s = str(x["symbol"]);
  if (s) return { text: s, mono: true };
  const inst = str(x["instrument"]);
  const ex = str(x["exchange"]);
  if (inst) return { text: ex ? `${inst}.${ex}` : inst, mono: true, title: "instrument.exchange" };
  return dash();
}

function opCell(x: Rec): Cell {
  const code = x["op_type"];
  const name = str(x["op_name"]);
  const h = enumZh(QMT_OP_TYPE, code, "操作");
  const title = [code !== null && code !== undefined ? `op_type=${String(code)}` : "", name ? `op_name=${name}` : ""]
    .filter(Boolean)
    .join(" · ");
  if (h.known) return { text: h.label, tone: h.tone, title };
  if (name) return { text: name, title };
  return h.label === "--" ? dash() : { text: h.label, tone: h.tone, title };
}

function sideCell(v: unknown): Cell {
  return enumCell(SIDE, v, { rawFallback: true });
}

/** 优先 *_e4 定点；缺失时回退浮点原值（float 字段仅作兜底展示）。 */
function e4OrFloat(x: Rec, e4Key: string, floatKey: string, dp: number): Cell {
  if (typeof x[e4Key] === "number") return e4Cell(x[e4Key], dp);
  const f = num(x[floatKey]);
  return f === null ? dash() : { text: fmtFloat(f, dp), title: `${floatKey}（浮点回退）` };
}

/** remark 与本会话 broker_tag 比对：与后端 order_loop.py 一致 strip().upper() 归一（柜台可能回传尾随空格 / 小写）。 */
export function remarkMatchesTag(remark: unknown, sessionTag: string | null): boolean {
  if (sessionTag === null) return false;
  const s = str(remark);
  const t = sessionTag.trim().toUpperCase();
  return s !== null && t !== "" && s.trim().toUpperCase() === t;
}

function remarkCell(v: unknown, sessionTag: string | null): Cell {
  const s = str(v);
  if (!s) return dash();
  if (remarkMatchesTag(s, sessionTag)) return { text: s, as: "tag", tone: "accent", title: "命中本会话 broker_tag" };
  return { text: s, mono: true };
}

function sessionChips(sessionTag: string | null): ChipDef[] {
  return sessionTag === null
    ? []
    : [{ id: "session", label: "仅本会话 Tag", title: `remark == ${sessionTag}`, facet: "session", values: ["1"] }];
}

function acctCols(multi: boolean): ColDef[] {
  return multi
    ? [
        {
          id: "broker_account_id",
          title: "柜台账户",
          mono: true,
          width: 112,
          cell: (x) => textCell(x["broker_account_id"], { mono: true }),
        },
        {
          id: "account_type",
          title: "账户类型",
          width: 88,
          cell: (x) => enumCell(ACCOUNT_TYPE, x["account_type"], { rawFallback: true }),
        },
      ]
    : [];
}

function buildOrders(r: unknown, ctx: BuildCtx): Parts {
  if (!isRecord(r)) return unrecognized();
  const rows = asRows(r["orders"]);
  const tag = ctx.sessionTag;
  const multi = distinctCount(rows, "broker_account_id") > 1 || distinctCount(rows, "account_type") > 1;
  const pxDp = inferE4Dp(rows.flatMap((x) => [num(x["price_e4"]), num(x["traded_price_e4"])]));
  const defs: ColDef[] = [
    {
      id: "symbol",
      title: "标的",
      mono: true,
      sticky: true,
      width: 104,
      consumes: ["symbol", "instrument", "exchange"],
      cell: symbolOf,
    },
    {
      id: "name",
      title: "名称",
      width: 100,
      consumes: ["name", "instrument_name"],
      cell: (x) => textCell(x["name"] ?? x["instrument_name"]),
    },
    {
      id: "insert_time",
      title: "委托时间",
      rawKey: "insert_date / insert_time",
      consumes: ["insert_date", "insert_time"],
      numeric: true,
      width: 84,
      cell: (x) => {
        const t = fmtTime6(str(x["insert_time"]));
        const d = fmtDate8(str(x["insert_date"]));
        return t === "--" ? dash() : { text: t, title: d === "--" ? t : `${d} ${t}` };
      },
    },
    { id: "side", title: "方向", width: 52, cell: (x) => sideCell(x["side"]) },
    { id: "op_type", title: "业务类型", rawKey: "op_type / op_name", consumes: ["op_type", "op_name"], width: 96, cell: opCell },
    {
      id: "status",
      title: "状态",
      width: 88,
      cell: (x) => {
        const c = enumCell(QMT_ORDER_STATUS, x["status"], { as: "dot" });
        if (c.title) c.title = `status=${c.title}`;
        return c;
      },
    },
    {
      id: "price_type",
      title: "价格类型",
      width: 104,
      cell: (x) => {
        const c = enumCell(QMT_PRICE_TYPE, x["price_type"]);
        if (c.title) c.title = `price_type=${c.title}`;
        return c;
      },
    },
    {
      id: "price_e4",
      title: "委托价",
      numeric: true,
      width: 84,
      consumes: ["price_e4", "price"],
      cell: (x) => e4OrFloat(x, "price_e4", "price", pxDp),
    },
    { id: "volume", title: "委托量", numeric: true, width: 84, cell: (x) => intCell(x["volume"]) },
    { id: "traded_volume", title: "已成量", numeric: true, width: 84, cell: (x) => intCell(x["traded_volume"]) },
    { id: "left_volume", title: "剩余量", numeric: true, width: 84, cell: (x) => intCell(x["left_volume"]) },
    {
      id: "traded_price_e4",
      title: "成交均价",
      numeric: true,
      width: 84,
      consumes: ["traded_price_e4", "traded_price"],
      // 未成交（traded_volume 缺失 / null / 0）且均价为 0 → --，不显示误导性的「0.000」
      cell: (x) =>
        (num(x["traded_volume"]) ?? 0) <= 0 && (num(x["traded_price_e4"]) ?? num(x["traded_price"]) ?? 0) === 0
          ? dash()
          : e4OrFloat(x, "traded_price_e4", "traded_price", pxDp),
    },
    {
      id: "traded_amount_e4",
      title: "成交金额(元)",
      numeric: true,
      width: 112,
      consumes: ["traded_amount_e4", "traded_amount"],
      cell: (x) => e4OrFloat(x, "traded_amount_e4", "traded_amount", 2),
    },
    { id: "order_sys_id", title: "柜台合同号", mono: true, width: 120, cell: (x) => textCell(x["order_sys_id"], { mono: true }) },
    { id: "remark", title: "备注 (Tag)", mono: true, width: 120, cell: (x) => remarkCell(x["remark"], tag) },
    {
      id: "cancel_info",
      title: "废单/撤单说明",
      width: 160,
      cell: (x) => {
        const s = str(x["cancel_info"]);
        return s ? { text: s, title: s, tone: String(x["status"]) === "57" ? "danger" : "warn" } : dash();
      },
    },
    ...acctCols(multi),
  ];
  const table = buildTable(rows, defs, {
    hidden: ["raw", "broker_account_id", "account_type"],
    searchPlaceholder: "搜索标的 / 名称 / 合同号 / 备注",
    searchText: (x) =>
      `${String(x["symbol"] ?? x["instrument"] ?? "")} ${String(x["name"] ?? x["instrument_name"] ?? "")} ${String(x["order_sys_id"] ?? "")} ${String(x["remark"] ?? "")}`,
    facets: (x) => ({
      status: String(x["status"] ?? ""),
      session: remarkMatchesTag(x["remark"], tag) ? "1" : "0",
    }),
    highlight: (x) => remarkMatchesTag(x["remark"], tag),
    chips: [
      { id: "all", label: "全部" },
      { id: "open", label: "未终态", title: `status ∈ {${QMT_STATUS_OPEN.join(",")}}`, facet: "status", values: QMT_STATUS_OPEN },
      { id: "filled", label: "已成", title: "status=56", facet: "status", values: ["56"] },
      { id: "cancelled", label: "已撤", title: "status ∈ {53,54}", facet: "status", values: ["53", "54"] },
      { id: "junk", label: "废单", title: "status=57", facet: "status", values: ["57"] },
      ...sessionChips(tag),
    ],
    stats: [
      stat("返回", "count", intCell(r["count"], " 条")),
      stat("柜台共见", "total_seen", intCell(r["total_seen"], " 条")),
      ...(tag !== null
        ? [stat("本会话 Tag", "broker_tag", { text: tag, mono: true, tone: "accent" as Tone, title: "remark == broker_tag 的行整行高亮" })]
        : []),
    ],
    empty: "无委托",
  });
  return single(table, extraStats(r, new Set(["count", "total_seen", "orders"])));
}

function buildTrades(r: unknown, ctx: BuildCtx): Parts {
  if (!isRecord(r)) return unrecognized();
  const rows = asRows(r["trades"]);
  const tag = ctx.sessionTag;
  const multi = distinctCount(rows, "broker_account_id") > 1 || distinctCount(rows, "account_type") > 1;
  const pxDp = inferE4Dp(rows.map((x) => num(x["price_e4"])));
  const defs: ColDef[] = [
    {
      id: "symbol",
      title: "标的",
      mono: true,
      sticky: true,
      width: 104,
      consumes: ["symbol", "instrument", "exchange"],
      cell: symbolOf,
    },
    {
      id: "name",
      title: "名称",
      width: 100,
      consumes: ["name", "instrument_name"],
      cell: (x) => textCell(x["name"] ?? x["instrument_name"]),
    },
    {
      id: "trade_time",
      title: "成交时间",
      rawKey: "trade_date / trade_time",
      consumes: ["trade_date", "trade_time"],
      numeric: true,
      width: 84,
      cell: (x) => {
        const t = fmtTime6(str(x["trade_time"]));
        const d = fmtDate8(str(x["trade_date"]));
        return t === "--" ? dash() : { text: t, title: d === "--" ? t : `${d} ${t}` };
      },
    },
    { id: "side", title: "方向", width: 52, cell: (x) => sideCell(x["side"]) },
    { id: "op_type", title: "业务类型", rawKey: "op_type / op_name", consumes: ["op_type", "op_name"], width: 96, cell: opCell },
    {
      id: "price_e4",
      title: "成交价",
      numeric: true,
      width: 84,
      consumes: ["price_e4", "price"],
      cell: (x) => e4OrFloat(x, "price_e4", "price", pxDp),
    },
    { id: "volume", title: "成交量", numeric: true, width: 84, cell: (x) => intCell(x["volume"]) },
    {
      id: "amount_e4",
      title: "成交金额(元)",
      numeric: true,
      width: 112,
      consumes: ["amount_e4", "amount"],
      cell: (x) => e4OrFloat(x, "amount_e4", "amount", 2),
    },
    {
      id: "commission_e4",
      title: "手续费(元)",
      numeric: true,
      width: 96,
      consumes: ["commission_e4", "commission"],
      cell: (x) => e4OrFloat(x, "commission_e4", "commission", 2),
    },
    {
      id: "trade_id",
      title: "成交编号",
      mono: true,
      width: 160,
      cell: (x) => {
        const s = str(x["trade_id"]);
        if (!s) return dash();
        return s.startsWith("SYNTH:")
          ? { text: s, mono: true, tone: "muted", title: "券商未返回成交号，由 Agent 合成" }
          : { text: s, mono: true };
      },
    },
    { id: "order_sys_id", title: "柜台合同号", mono: true, width: 120, cell: (x) => textCell(x["order_sys_id"], { mono: true }) },
    { id: "remark", title: "备注 (Tag)", mono: true, width: 120, cell: (x) => remarkCell(x["remark"], tag) },
    ...acctCols(multi),
  ];
  const vol = sumInt(rows, "volume");
  const amount = sumInt(rows, "amount_e4");
  const fee = sumInt(rows, "commission_e4");
  const table = buildTable(rows, defs, {
    hidden: ["raw", "broker_account_id", "account_type"],
    searchPlaceholder: "搜索标的 / 名称 / 合同号 / 成交号 / 备注",
    searchText: (x) =>
      `${String(x["symbol"] ?? x["instrument"] ?? "")} ${String(x["name"] ?? x["instrument_name"] ?? "")} ${String(x["order_sys_id"] ?? "")} ${String(x["trade_id"] ?? "")} ${String(x["remark"] ?? "")}`,
    facets: (x) => ({ session: remarkMatchesTag(x["remark"], tag) ? "1" : "0" }),
    highlight: (x) => remarkMatchesTag(x["remark"], tag),
    chips: tag !== null ? [{ id: "all", label: "全部" }, ...sessionChips(tag)] : undefined,
    stats: [
      stat("返回", "count", intCell(r["count"], " 笔")),
      stat("柜台共见", "total_seen", intCell(r["total_seen"], " 笔")),
      stat("总成交量", "Σ volume", vol === null ? dash() : intCell(vol)),
      stat("总成交额(元)", "Σ amount_e4", amount === null ? dash() : amt(amount)),
      stat("总手续费(元)", "Σ commission_e4", fee === null ? dash() : amt(fee)),
    ],
    empty: "无成交",
  });
  return single(table, extraStats(r, new Set(["count", "total_seen", "trades"])));
}

/* #9 get_instrument_detail */
function buildInstrument(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const tick = num(r["price_tick_e4"]);
  const dp =
    tick !== null
      ? priceDp(tick)
      : inferE4Dp([num(r["pre_close_e4"]), num(r["up_limit_e4"]), num(r["down_limit_e4"])]);
  const px = (v: unknown, tone?: Tone): Cell => e4Cell(v, dp, tone ? { tone } : {});
  const suspendedCell = (v: unknown): Cell =>
    v === true
      ? { text: "停牌", tone: "danger", as: "dot", title: "suspended=true" }
      : v === false
        ? { text: "正常", tone: "ok", as: "dot", title: "suspended=false" }
        : { text: "未知", tone: "muted", as: "dot", title: "suspended=null" };
  const exchCell = (v: unknown): Cell => {
    const h = enumZh(EXCHANGE, v);
    return h.known ? { text: `${h.label} (${h.title})`, title: h.title } : textCell(v);
  };
  const BASIC: KvDef[] = [
    { key: "symbol", label: "标的代码", cell: (v) => textCell(v, { mono: true }) },
    { key: "name", label: "证券名称" },
    { key: "exchange", label: "交易所", cell: exchCell },
    { key: "instrument_class", label: "标的类型", cell: (v) => enumCell(INSTRUMENT_CLASS, v, { as: "tag", rawFallback: true }) },
    { key: "suspended", label: "交易状态", cell: suspendedCell },
  ];
  const TRADE: KvDef[] = [
    { key: "pre_close_e4", label: "昨收价", cell: (v) => px(v) },
    { key: "up_limit_e4", label: "涨停价", cell: (v) => px(v, "up") },
    { key: "down_limit_e4", label: "跌停价", cell: (v) => px(v, "down") },
    { key: "price_tick_e4", label: "最小变动价位", cell: (v) => e4Cell(v, 4) },
    { key: "float_volume", label: "流通股本", cell: (v) => intCell(v, " 股") },
    { key: "total_volume", label: "总股本", cell: (v) => intCell(v, " 股") },
    { key: "open_date", label: "上市日期", cell: date8Cell },
    { key: "expire_date", label: "到期日期", cell: date8Cell },
  ];
  const name = str(r["name"]);
  const kpis = [
    stat("标的", "symbol / name", { text: `${str(r["symbol"]) ?? "--"}${name ? ` ${name}` : ""}`, mono: false }),
    stat("类别", "instrument_class", enumCell(INSTRUMENT_CLASS, r["instrument_class"], { as: "tag", rawFallback: true })),
    stat("交易状态", "suspended", suspendedCell(r["suspended"])),
    stat("昨收", "pre_close_e4", px(r["pre_close_e4"])),
    stat("涨停价", "up_limit_e4", px(r["up_limit_e4"], "up")),
    stat("跌停价", "down_limit_e4", px(r["down_limit_e4"], "down")),
    stat("最小变动价位", "price_tick_e4", e4Cell(r["price_tick_e4"], 4)),
  ];
  const known = keysOf(BASIC, TRADE);
  known.add("raw");
  const tabs: SubTabVM[] = [
    {
      id: "basic",
      label: "基础资料",
      body: kvView([
        group("basic", "基本信息", kvItems(r, BASIC)),
        group("trade", "交易参数", kvItems(r, TRADE)),
        extraGroup(r, known),
      ]),
    },
  ];
  const raw = isRecord(r["raw"]) ? r["raw"] : null;
  if (raw && Object.keys(raw).length > 0) {
    const rows: Rec[] = Object.keys(raw)
      .sort()
      .map((k) => ({ k, v: raw[k] }));
    tabs.push({
      id: "raw",
      label: `原始合约字段 (${rows.length})`,
      body: buildTable(
        rows,
        [
          {
            id: "k",
            title: "原始字段名",
            rawKey: "raw.<key>",
            mono: true,
            sticky: true,
            width: 180,
            cell: (x) => ({ text: String(x["k"]), mono: true }),
          },
          { id: "v", title: "值", rawKey: "raw.<value>", wrap: true, cell: (x) => rawValueCell(x["v"]) },
        ],
        {
          noExtras: true,
          rowKey: (x) => String(x["k"]),
          searchPlaceholder: "按字段名 / 值过滤",
          searchText: (x) => `${String(x["k"])} ${safeJson(x["v"])}`,
          unit: "项",
        },
      ),
    });
  }
  return { kpis, tabs };
}

/* #10 get_market_data */

/** 涨跌幅（bp）：纯整数运算 round-half-away-from-zero((c − prev) × 10000 / prev)；prev ≤ 0 / 非安全整数 → null。 */
export function changeBp(c: number, prev: number): number | null {
  if (!Number.isSafeInteger(c) || !Number.isSafeInteger(prev) || prev <= 0) return null;
  const n = (c - prev) * 10000;
  if (!Number.isSafeInteger(n)) return null;
  let q = Math.trunc(n / prev);
  let rem = n - q * prev;
  // 浮点除法边界纠偏，保证 rem 与 n 同号且 |rem| < prev
  if (n >= 0) {
    while (rem < 0) {
      q -= 1;
      rem += prev;
    }
    while (rem >= prev) {
      q += 1;
      rem -= prev;
    }
  } else {
    while (rem > 0) {
      q += 1;
      rem -= prev;
    }
    while (-rem >= prev) {
      q -= 1;
      rem += prev;
    }
  }
  if (2 * Math.abs(rem) >= prev) q += n >= 0 ? 1 : -1;
  return q === 0 ? 0 : q;
}

function isBar(v: unknown): v is KBar {
  return isRecord(v) && typeof v["t_ms"] === "number";
}

function buildMarketData(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const bars = (Array.isArray(r["bars"]) ? (r["bars"] as unknown[]) : []).filter(isBar);
  const asc = [...bars].sort((a, b) => a.t_ms - b.t_ms);
  const tick = num(r["tick_e4"]);
  const dp = tick !== null ? priceDp(tick) : inferE4Dp(asc.flatMap((b) => [b.o_e4, b.h_e4, b.l_e4, b.c_e4]));
  const period = str(r["period"]) ?? "";
  const tMode: EpochMode = period === "1d" ? "date" : "datetime_hm";
  const rows: Rec[] = asc.map((b, i) => ({ ...b, prev_c_e4: i > 0 ? asc[i - 1]!.c_e4 : null }));
  const table = buildTable(
    rows,
    [
      { id: "t_ms", title: "时间", numeric: true, sticky: true, width: 132, cell: (x) => epochMsCell(x["t_ms"], tMode) },
      { id: "o_e4", title: "开盘", numeric: true, width: 84, cell: (x) => e4Cell(x["o_e4"], dp) },
      { id: "h_e4", title: "最高", numeric: true, width: 84, cell: (x) => e4Cell(x["h_e4"], dp) },
      { id: "l_e4", title: "最低", numeric: true, width: 84, cell: (x) => e4Cell(x["l_e4"], dp) },
      {
        id: "c_e4",
        title: "收盘",
        numeric: true,
        width: 84,
        cell: (x) => {
          const c = num(x["c_e4"]);
          const p = num(x["prev_c_e4"]);
          return e4Cell(c, dp, c !== null && p !== null ? { tone: signTone(c - p) ?? "muted" } : {});
        },
      },
      {
        id: "chg",
        title: "涨跌幅",
        rawKey: "(c_e4 − prev.c_e4) / prev.c_e4",
        consumes: ["prev_c_e4"],
        numeric: true,
        width: 84,
        cell: (x) => {
          const c = num(x["c_e4"]);
          const p = num(x["prev_c_e4"]);
          const bp = c !== null && p !== null ? changeBp(c, p) : null;
          return bp === null ? dash() : bpCell(bp, { signed: true, tone: "sign" });
        },
      },
      { id: "v", title: "成交量", numeric: true, width: 104, cell: (x) => intCell(x["v"]) },
      { id: "a_e4", title: "成交额(元)", numeric: true, width: 120, cell: (x) => amt(x["a_e4"]) },
    ],
    {
      // 同一 t_ms 可能重复（柜台补数 / 拼接区间），追加下标保证 React key 唯一
      rowKey: (x, i) => `${String(x["t_ms"])}#${i}`,
      order: { default: "desc", asc: "时间升序 ↑", desc: "最新在前 ↓" },
      unit: "根",
      empty: "无 K 线",
    },
  );
  const nBars = num(r["n_bars"]) ?? asc.length;
  const truncated = r["truncated"] === true;
  const st = str(r["start_time"]) ?? "";
  const et = str(r["end_time"]) ?? "";
  const kpis = [
    stat("标的", "symbol", symbolCell(r["symbol"])),
    stat("周期", "period", enumCell(KLINE_PERIOD, r["period"], { rawFallback: true })),
    stat(
      "总根数",
      "n_bars",
      truncated && nBars > asc.length ? { text: `${fmtInt(nBars)}（显示 ${fmtInt(asc.length)}）` } : intCell(nBars),
    ),
    stat("起止", "first_t_ms ~ last_t_ms", {
      text: `${fmtEpochMs(num(r["first_t_ms"]), tMode)} ~ ${fmtEpochMs(num(r["last_t_ms"]), tMode)}`,
    }),
    ...(st || et ? [stat("请求区间", "start_time / end_time", { text: `${st || "-"} ~ ${et || "-"}`, mono: true })] : []),
    ...(truncated
      ? [stat("截断", "truncated", { text: `已截断，仅显示最近 ${fmtInt(asc.length)} 根`, tone: "warn" as Tone, as: "tag" as const })]
      : []),
  ];
  const vm: KlineVM = { kind: "kline", bars: asc, tickE4: tick, table };
  return single(vm, kpis, "K 线");
}

/* #11 quote_snapshot / #14 get_full_tick */
function intArr(v: unknown): number[] {
  return Array.isArray(v) ? v.map((x) => (typeof x === "number" && Number.isFinite(x) ? x : 0)) : [];
}

const QUOTE_KNOWN = new Set([
  "symbol", "level", "exch_ts_ms", "recv_us", "last_e4", "open_e4", "high_e4", "low_e4", "pre_close_e4",
  "volume", "amount_e4", "bid_px_e4", "bid_vol", "ask_px_e4", "ask_vol", "status", "stale", "l2",
]);

/** 行情价格字段：QMT 集合竞价前 / 停牌时 last/open/high/low 回 0 哨兵 → 视为未设置（与 Level1Book / refdata.py 一致）。 */
function quotePx(v: unknown): number | null {
  const n = num(v);
  return n === null || n <= 0 ? null : n;
}

export function buildQuoteView(
  q: Rec,
  info: { mode: "subscribe" | "active_pull"; age_ms?: number | null; stale?: boolean; first_tick_ms?: number | null; source_agent_id?: string | null; subscribed?: unknown; rawRow?: unknown },
): QuoteVM {
  const book: BookVM = {
    bidPx: intArr(q["bid_px_e4"]),
    bidVol: intArr(q["bid_vol"]),
    askPx: intArr(q["ask_px_e4"]),
    askVol: intArr(q["ask_vol"]),
  };
  const last = quotePx(q["last_e4"]);
  const pre = quotePx(q["pre_close_e4"]);
  const open = quotePx(q["open_e4"]);
  const high = quotePx(q["high_e4"]);
  const low = quotePx(q["low_e4"]);
  const dp = inferE4Dp([last, pre, open, high, low, ...book.bidPx, ...book.askPx].filter((v) => v !== 0));
  // 仅最新价与昨收均为有效正价时才计算涨跌，杜绝 0 哨兵导致的「-100.00%」假跌停
  const diff = last !== null && pre !== null ? last - pre : null;
  const chg = last !== null && pre !== null ? changeBp(last, pre) : null;
  const stale = info.stale ?? q["stale"] === true;
  const head: StatItem[] = [
    stat("标的", "symbol", symbolCell(q["symbol"])),
    stat("最新价", "last_e4", e4Cell(last, dp, diff !== null ? { tone: signTone(diff) ?? "muted" } : {})),
    stat("涨跌额", "last_e4 − pre_close_e4", diff === null ? dash() : e4Cell(diff, dp, { signed: true, tone: "sign" })),
    stat("涨跌幅", "(last_e4 − pre_close_e4) / pre_close_e4", chg === null ? dash() : bpCell(chg, { signed: true, tone: "sign" })),
    stat("今开", "open_e4", e4Cell(open, dp)),
    stat("最高", "high_e4", e4Cell(high, dp)),
    stat("最低", "low_e4", e4Cell(low, dp)),
    stat("昨收", "pre_close_e4", e4Cell(pre, dp)),
    stat("成交量", "volume", intCell(q["volume"])),
    stat("成交额(元)", "amount_e4", amt(q["amount_e4"])),
    stat("行情延迟", "age_ms", info.age_ms === undefined ? dash() : msDurCell(info.age_ms)),
    stat("新鲜度", "stale", { text: stale ? "陈旧" : "新鲜", tone: stale ? "warn" : "ok", as: "dot", title: `stale=${stale}` }),
  ];
  if (info.mode === "subscribe") {
    head.push(stat("首帧耗时", "first_tick_ms", msDurCell(info.first_tick_ms)));
    head.push(stat("行情源", "source_agent_id", textCell(info.source_agent_id, { mono: true })));
  } else {
    head.push(stat("拉取方式", "get_full_tick", { text: "主动拉取", tone: "accent", as: "tag" }));
  }
  const foot: StatItem[] = [
    stat("交易所时间", "exch_ts_ms", epochMsCell(q["exch_ts_ms"])),
    stat("网关接收", "recv_us", epochUsCell(q["recv_us"])),
    stat("证券状态码", "status", intCell(q["status"])),
    stat("行情级别", "level", textCell(q["level"], { mono: true })),
  ];
  if (info.mode === "subscribe") {
    const subs = Array.isArray(info.subscribed) ? (info.subscribed as unknown[]).map(String) : [];
    foot.push(stat("订阅标的", "subscribed", subs.length > 0 ? { text: subs.join(", "), mono: true, codes: true } : dash()));
  }
  for (const [k, v] of Object.entries(q)) if (!QUOTE_KNOWN.has(k)) foot.push(stat(k, k, genericCell(k, v)));
  const vm: QuoteVM = { kind: "quote", mode: info.mode, dp, book, head, foot };
  const l2 = q["l2"];
  if (isRecord(l2) && Object.keys(l2).length > 0) {
    vm.l2 = kvView([group("l2", "L2 扩展（l2）", Object.entries(l2).map(([k, v]) => ({ label: k, rawKey: `l2.${k}`, value: genericCell(k, v) })))]);
  }
  if (Array.isArray(info.rawRow)) vm.rawRow = info.rawRow;
  return vm;
}

function buildQuoteSnapshot(r: unknown): Parts {
  if (!isRecord(r) || !isRecord(r["entry"]) || !isRecord(r["entry"]["quote"])) return unrecognized();
  const entry = r["entry"];
  const q = entry["quote"] as Rec;
  const vm = buildQuoteView(q, {
    mode: "subscribe",
    age_ms: num(entry["age_ms"]),
    stale: entry["stale"] === true,
    first_tick_ms: num(r["first_tick_ms"]),
    source_agent_id: str(r["source_agent_id"]),
    // 后端真实形态为 string[]（订阅标的列表），非 boolean
    subscribed: Array.isArray(r["subscribed"]) ? r["subscribed"] : [],
  });
  return single(vm, [], "五档");
}

function buildFullTick(r: unknown): Parts {
  if (!isRecord(r) || !isRecord(r["quote"])) return unrecognized();
  const q = r["quote"];
  const vm = buildQuoteView(q, {
    mode: "active_pull",
    stale: q["stale"] === true,
    rawRow: Array.isArray(r["row"]) ? r["row"] : undefined,
  });
  return single(vm, [], "五档");
}

/* #12 reconcile */
const RECON_DEFS: KvDef[] = [
  { key: "account_id", label: "账户 ID", cell: (v) => textCell(v, { mono: true }) },
  { key: "result", label: "对账结果", cell: (v) => enumCell(RECON_RESULT, v, { as: "dot" }) },
  { key: "trigger", label: "触发方式", cell: (v) => enumCell(RECON_TRIGGER, v, { rawFallback: true }) },
  { key: "query_seq", label: "查询序号", cell: (v) => intCell(v) },
  { key: "total_orders_seen", label: "扫描委托数", cell: (v) => intCell(v) },
  { key: "changed_orders", label: "状态变更委托数", cell: (v) => intCell(v, "", gtZero("accent")) },
  { key: "total_trades_seen", label: "扫描成交数", cell: (v) => intCell(v) },
  { key: "new_trades", label: "新增成交数", cell: (v) => intCell(v, "", gtZero("accent")) },
];

function buildReconcile(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const kpis = [
    stat("对账结果", "result", enumCell(RECON_RESULT, r["result"], { as: "dot" })),
    stat("扫描委托", "total_orders_seen", intCell(r["total_orders_seen"])),
    stat("变更委托", "changed_orders", intCell(r["changed_orders"], "", gtZero("accent"))),
    stat("扫描成交", "total_trades_seen", intCell(r["total_trades_seen"])),
    stat("新增成交", "new_trades", intCell(r["new_trades"], "", gtZero("accent"))),
  ];
  return single(kvView([group("recon", "对账明细", kvItems(r, RECON_DEFS)), extraGroup(r, keysOf(RECON_DEFS))]), kpis);
}

/* #15 etf_valuation */
const ETFV_DEFS: KvDef[] = [
  { key: "symbol", label: "标的代码", cell: symbolCell },
  { key: "last_e4", label: "最新价", cell: (v) => e4Cell(v, 4) },
  { key: "iopv_e4", label: "实时参考净值 IOPV", cell: (v) => e4Cell(v, 4) },
  { key: "iopv_premium_ratio_bp", label: "IOPV 折溢价率", cell: (v) => bpCell(v, { signed: true, tone: "sign" }) },
  { key: "nav_e4", label: "单位净值 NAV", cell: (v) => e4Cell(v, 4) },
  { key: "nav_premium_ratio_bp", label: "NAV 折溢价率", cell: (v) => bpCell(v, { signed: true, tone: "sign" }) },
  { key: "nav_trading_day", label: "净值基准日", cell: date8Cell },
  { key: "exch_ts_ms", label: "行情时间", cell: (v) => epochMsCell(v) },
  { key: "recv_us", label: "网关接收时间", cell: (v) => epochUsCell(v) },
];

function buildEtfValuation(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const kpis = [
    stat("最新价", "last_e4", e4Cell(r["last_e4"], 4)),
    stat("实时净值 IOPV", "iopv_e4", e4Cell(r["iopv_e4"], 4)),
    stat("IOPV 折溢价", "iopv_premium_ratio_bp", bpCell(r["iopv_premium_ratio_bp"], { signed: true, tone: "sign" })),
    stat("昨日净值 NAV", "nav_e4", e4Cell(r["nav_e4"], 4)),
    stat("NAV 折溢价", "nav_premium_ratio_bp", bpCell(r["nav_premium_ratio_bp"], { signed: true, tone: "sign" })),
  ];
  return single(kvView([group("val", "估值明细", kvItems(r, ETFV_DEFS)), extraGroup(r, keysOf(ETFV_DEFS))]), kpis);
}

/* #16 etf_info */
const allowCell = (v: unknown): Cell => boolCell(v, "允许", "禁止", { yes: "ok", no: "danger" });
const ETFI_BASIC: KvDef[] = [
  { key: "symbol", label: "标的代码", cell: symbolCell },
  { key: "exchange", label: "交易所" },
  { key: "pr_code", label: "申赎代码", cell: (v) => textCell(v, { mono: true }) },
  { key: "pre_trading_day", label: "前交易日", cell: date8Cell },
  { key: "stocks_count", label: "成份股数量", cell: (v) => intCell(v) },
];
const ETFI_NAV: KvDef[] = [
  { key: "nav_e4", label: "单位净值", cell: (v) => e4Cell(v, 4) },
  { key: "nav_per_cu_e4", label: "申赎单位净值(元)", cell: amt },
  { key: "cash_balance_e4", label: "现金差额(元)", cell: amt },
  { key: "est_cash_e4", label: "预估现金差额(元)", cell: amt },
  { key: "max_cash_ratio_bp", label: "最大现金替代比例", cell: (v) => bpCell(v) },
];
const ETFI_CU: KvDef[] = [
  { key: "report_unit_qty", label: "最小申赎单位(份)", cell: (v) => intCell(v) },
  { key: "creation_limit_qty", label: "申购上限(份)", cell: (v) => intCell(v) },
  { key: "redemption_limit_qty", label: "赎回上限(份)", cell: (v) => intCell(v) },
  { key: "enable_creation", label: "允许申购", cell: allowCell },
  { key: "enable_redemption", label: "允许赎回", cell: allowCell },
];

const ETF_CODE_KEYS = ["symbol", "code", "stock_code", "componentCode", "stockCode"] as const;
const ETF_NAME_KEYS = ["componentName", "name", "stockName"] as const;
const ETF_ALIASES: readonly {
  id: string;
  title: string;
  keys: readonly string[];
  numeric?: boolean;
  width: number;
  cell: (v: unknown) => Cell;
}[] = [
  { id: "volume", title: "成份股数量", keys: ["volume", "componentVolume", "qty"], numeric: true, width: 96, cell: (v) => intCell(v) },
  {
    id: "flag",
    title: "现金替代标志",
    keys: ["cashReplaceFlag", "cashSubstituteFlag", "replaceFlag"],
    width: 96,
    cell: (v) => enumCell(ETF_CASH_REPLACE_FLAG, v, { prefix: "标志" }),
  },
  {
    id: "premium",
    title: "现金替代溢价比例",
    keys: ["premiumRatio", "cashPremiumRatio", "overPriceRate"],
    numeric: true,
    width: 108,
    cell: (v) => (typeof v === "number" ? { text: fmtFloat(v, 6) } : genericCell("", v)),
  },
  {
    id: "discount",
    title: "折价比例",
    keys: ["discountRatio"],
    numeric: true,
    width: 108,
    cell: (v) => (typeof v === "number" ? { text: fmtFloat(v, 6) } : genericCell("", v)),
  },
  {
    id: "amount",
    title: "替代金额(元)",
    keys: ["cashReplaceAmount", "replaceAmount", "cashBalance"],
    numeric: true,
    width: 108,
    cell: (v) => (typeof v === "number" ? { text: fmtFloat(v, 2) } : genericCell("", v)),
  },
];

/** constituents_raw.stocks：兼容 Record<symbol, Record|number> 与 Array<Record|string> 两种真实形态。 */
export function parseEtfConstituents(stocks: unknown): Rec[] {
  const out: Rec[] = [];
  if (Array.isArray(stocks)) {
    for (const x of stocks) {
      if (typeof x === "string") out.push({ symbol: x });
      else if (isRecord(x)) {
        const code = ETF_CODE_KEYS.map((k) => x[k]).find((v) => typeof v === "string" && v !== "");
        out.push({ ...x, symbol: code ?? "--" });
      }
    }
  } else if (isRecord(stocks)) {
    for (const [sym, v] of Object.entries(stocks)) {
      if (isRecord(v)) out.push({ ...v, symbol: sym });
      else if (typeof v === "number") out.push({ symbol: sym, volume: v });
      else out.push({ symbol: sym, value: v });
    }
  }
  return out;
}

/** 同一语义列在不同行可能使用不同别名键（QMT 版本差异 / dict 标量值），逐行取首个存在的别名。 */
function aliasValue(row: Rec, keys: readonly string[]): unknown {
  for (const k of keys) if (k in row) return row[k];
  return undefined;
}

function buildEtfConstituentsTable(rows: Rec[], namesMap?: Rec): TableVM {
  const presentNameKeys = ETF_NAME_KEYS.filter((k) => rows.some((r) => k in r));
  const resolveName = (x: Rec): unknown => {
    const inline = aliasValue(x, ETF_NAME_KEYS);
    if (inline !== undefined && inline !== null && inline !== "") return inline;
    const sym = str(x["symbol"]);
    return sym && namesMap ? namesMap[sym] : undefined;
  };
  const defs: ColDef[] = [
    {
      id: "symbol",
      title: "成份股代码",
      mono: true,
      sticky: true,
      width: 108,
      consumes: [...ETF_CODE_KEYS],
      cell: (x) => textCell(x["symbol"], { mono: true }),
    },
    {
      id: "name",
      title: "名称",
      rawKey: presentNameKeys.length > 0 ? presentNameKeys.join(" / ") : "names[symbol]",
      consumes: ETF_NAME_KEYS,
      width: 100,
      cell: (x) => textCell(resolveName(x)),
    },
  ];
  for (const a of ETF_ALIASES) {
    const present = a.keys.filter((k) => rows.some((r) => k in r));
    if (present.length === 0) continue;
    defs.push({
      id: a.id,
      title: a.title,
      rawKey: present.join(" / "),
      consumes: a.keys,
      numeric: a.numeric,
      width: a.width,
      cell: (x) => a.cell(aliasValue(x, present)),
    });
  }
  return buildTable(rows, defs, {
    rowKey: (x, i) => `${String(x["symbol"])}#${i}`,
    searchPlaceholder: "搜索代码 / 名称",
    searchText: (x) => `${String(x["symbol"])} ${String(resolveName(x) ?? "")}`,
    unit: "只",
    empty: "无成份股",
  });
}

function buildEtfInfo(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const raw = r["constituents_raw"];
  const stocks = parseEtfConstituents(isRecord(raw) ? raw["stocks"] : undefined);
  const stockNames = isRecord(raw) && isRecord(raw["names"]) ? raw["names"] : undefined;
  const kpis = [
    stat("标的", "symbol", symbolCell(r["symbol"])),
    stat("单位净值 NAV", "nav_e4", e4Cell(r["nav_e4"], 4)),
    stat("最小申赎单位", "report_unit_qty", intCell(r["report_unit_qty"], " 份")),
    stat("篮子净值(元)", "nav_per_cu_e4", amt(r["nav_per_cu_e4"])),
    stat("成份股数", "stocks_count", intCell(r["stocks_count"])),
    stat("申购", "enable_creation", allowCell(r["enable_creation"])),
    stat("赎回", "enable_redemption", allowCell(r["enable_redemption"])),
  ];
  const known = keysOf(ETFI_BASIC, ETFI_NAV, ETFI_CU);
  known.add("constituents_raw");
  const overview = kvView(
    [
      group("basic", "基本信息", kvItems(r, ETFI_BASIC)),
      group("nav", "净值与现金", kvItems(r, ETFI_NAV)),
      group("cu", "申赎参数", kvItems(r, ETFI_CU)),
      extraGroup(r, known),
    ],
    // 仅在未请求成份股（无 constituents_raw）时提示；已请求但篮子为空不误导用户去改参数
    !isRecord(raw) ? "如需查看成份股明细，请在左侧参数中将 include_stocks 设为 true" : undefined,
  );
  const tabs: SubTabVM[] = [{ id: "overview", label: "申赎概况", body: overview }];
  if (stocks.length > 0) {
    tabs.push({ id: "stocks", label: `成份股清单 (${stocks.length})`, body: buildEtfConstituentsTable(stocks, stockNames) });
  }
  return { kpis, tabs };
}

/* #17 sector_list / #18 sector_stocks / #20 trading_dates */
function strList(v: unknown): string[] {
  return Array.isArray(v) ? v.map((x) => (typeof x === "string" ? x : safeJson(x))) : [];
}

const idxCol: ColDef = { id: "idx", title: "序号", rawKey: "index", numeric: true, width: 64, cell: (x) => intCell(x["idx"]) };

function buildSectorList(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const rows: Rec[] = strList(r["sectors"]).map((name, i) => ({ idx: i + 1, name }));
  const table = buildTable(
    rows,
    [idxCol, { id: "name", title: "板块名称", rawKey: "sectors[i]", width: 240, cell: (x) => textCell(x["name"]) }],
    { noExtras: true, searchPlaceholder: "搜索板块名", searchText: (x) => String(x["name"]), unit: "个板块", empty: "无板块" },
  );
  return single(table, [stat("当前序号", "aseq_at", intCell(r["aseq_at"])), ...extraStats(r, new Set(["sectors", "aseq_at"]))]);
}

function marketOf(sym: string): Cell {
  const i = sym.lastIndexOf(".");
  if (i < 0) return dash();
  const suf = sym.slice(i + 1);
  const h = enumZh(EXCHANGE, suf);
  return h.known ? { text: h.label, title: suf } : { text: suf };
}

function buildSectorStocks(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const syms = strList(r["symbols"]);
  const names = isRecord(r["names"]) ? r["names"] : {};
  const sh = syms.filter((s) => s.endsWith(".SH")).length;
  const sz = syms.filter((s) => s.endsWith(".SZ")).length;
  const rows: Rec[] = syms.map((symbol, i) => ({ idx: i + 1, symbol, name: str(names[symbol]) }));
  const table = buildTable(
    rows,
    [
      idxCol,
      { id: "symbol", title: "标的代码", rawKey: "symbols[i]", mono: true, width: 120, cell: (x) => textCell(x["symbol"], { mono: true }) },
      { id: "name", title: "名称", rawKey: "names[symbols[i]]", width: 100, cell: (x) => textCell(x["name"]) },
      { id: "market", title: "市场", rawKey: "symbols[i] 后缀", consumes: [], width: 96, cell: (x) => marketOf(String(x["symbol"])) },
    ],
    {
      noExtras: true,
      searchPlaceholder: "按代码 / 名称 / .SH / .SZ 过滤",
      searchText: (x) => `${String(x["symbol"])} ${String(x["name"] ?? "")}`,
      unit: "只",
      empty: "无成份股",
    },
  );
  const kpis = [
    stat("板块", "sector", textCell(r["sector"], { tone: "accent" })),
    stat("上交所 / 深交所", "symbols 后缀", { text: `${fmtInt(sh)} / ${fmtInt(sz)}` }),
    stat("当前序号", "aseq_at", intCell(r["aseq_at"])),
    ...extraStats(r, new Set(["sector", "symbols", "names", "aseq_at"])),
  ];
  return single(table, kpis);
}

function buildTradingDates(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const dates = strList(r["dates"]);
  const rows: Rec[] = dates.map((d, i) => ({ idx: i + 1, d }));
  const table = buildTable(
    rows,
    [
      idxCol,
      { id: "d", title: "交易日期", rawKey: "dates[i]", numeric: true, width: 120, cell: (x) => date8Cell(x["d"]) },
      { id: "wd", title: "星期", rawKey: "dates[i] → 星期", consumes: [], width: 72, cell: (x) => ({ text: weekdayFromDate8(String(x["d"])) }) },
    ],
    {
      noExtras: true,
      searchPlaceholder: "年月过滤，如 2026-11 / 202611",
      searchText: (x) => `${String(x["d"])} ${fmtDate8(String(x["d"]))} ${weekdayFromDate8(String(x["d"]))}`,
      unit: "个交易日",
      empty: "无交易日",
    },
  );
  const mk = enumZh(EXCHANGE, r["market"]);
  const kpis = [
    stat("市场", "market", mk.known ? { text: `${mk.label} (${mk.title})` } : textCell(r["market"])),
    stat("区间", "dates[0] ~ dates[-1]", dates.length > 0 ? { text: `${fmtDate8(dates[0])} ~ ${fmtDate8(dates[dates.length - 1])}` } : dash()),
    ...extraStats(r, new Set(["market", "dates"])),
  ];
  return single(table, kpis);
}

/* #19 divid_factors */
function buildDividFactors(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const rows = asRows(r["factors"]).sort((a, b) => String(a["ex_date"] ?? "").localeCompare(String(b["ex_date"] ?? "")));
  const table = buildTable(
    rows,
    [
      { id: "ex_date", title: "除权除息日", numeric: true, sticky: true, width: 104, cell: (x) => date8Cell(x["ex_date"]) },
      { id: "interest_e4", title: "每股派息(元)", numeric: true, width: 104, cell: (x) => e4Cell(x["interest_e4"], 4) },
      {
        id: "stock_bonus_bp",
        title: "送股比例",
        hint: "每股送股比例，30.00% = 10送3",
        numeric: true,
        width: 88,
        cell: (x) => bpCell(x["stock_bonus_bp"]),
      },
      { id: "stock_gift_bp", title: "转增比例", hint: "每股转增比例", numeric: true, width: 88, cell: (x) => bpCell(x["stock_gift_bp"]) },
      { id: "allot_num_bp", title: "配股比例", hint: "每股配股比例", numeric: true, width: 88, cell: (x) => bpCell(x["allot_num_bp"]) },
      { id: "allot_price_e4", title: "配股价(元)", numeric: true, width: 96, cell: (x) => e4Cell(x["allot_price_e4"], 4) },
      { id: "dr_e8", title: "复权因子", hint: "1e8 定点", numeric: true, width: 104, cell: (x) => e8Cell(x["dr_e8"], 6) },
      { id: "gugai_e8", title: "股改因子", hint: "1e8 定点", numeric: true, width: 104, cell: (x) => e8Cell(x["gugai_e8"], 6) },
      { id: "ex_ts_ms", title: "除权时间", numeric: true, width: 96, cell: (x) => epochMsCell(x["ex_ts_ms"], "date") },
    ],
    {
      order: { default: "desc", asc: "时间升序 ↑", desc: "最新在前 ↓" },
      empty: "无除权记录",
    },
  );
  const first = rows.length > 0 ? fmtDate8(str(rows[0]!["ex_date"])) : null;
  const last = rows.length > 0 ? fmtDate8(str(rows[rows.length - 1]!["ex_date"])) : null;
  const kpis = [
    stat("标的", "symbol", symbolCell(r["symbol"])),
    stat("除权记录数", "factors.length", intCell(rows.length)),
    stat("日期跨度", "ex_date", first !== null ? { text: `${first} ~ ${last}` } : dash()),
    ...extraStats(r, new Set(["symbol", "factors"])),
  ];
  return single(table, kpis);
}

/* #21 bond_info */
/** 债价 / 正股价 / 转股价：按值自身精度取 dp（下限 minDp），3~4 位小数的 ETF 正股或转股条款不被四舍五入截断。 */
const bondPx = (v: unknown, minDp: number): Cell => e4Cell(v, inferE4Dp([num(v)], minDp));
const BOND_LIVE: KvDef[] = [
  { key: "cb_state", label: "转债状态", cell: (v) => enumCell(CB_STATE, v, { as: "tag", rawFallback: true }) },
  { key: "underlying_symbol", label: "正股代码", cell: symbolCell },
  { key: "bond_last_e4", label: "债券最新价", cell: (v) => bondPx(v, 3) },
  { key: "underlying_last_e4", label: "正股最新价", cell: (v) => bondPx(v, 2) },
  { key: "conv_price_e4", label: "转股价", cell: (v) => bondPx(v, 2) },
  { key: "conv_value_e4", label: "转股价值", cell: (v) => bondPx(v, 2) },
  { key: "conv_premium_ratio_bp", label: "转股溢价率", cell: (v) => bpCell(v, { signed: true, tone: "sign" }) },
];
const BOND_STATIC: KvDef[] = [
  { key: "symbol", label: "标的代码", cell: symbolCell },
  { key: "exchange", label: "交易所" },
  { key: "bond_type", label: "债券类型" },
  { key: "rating", label: "信用评级" },
  { key: "industry", label: "所属行业" },
  { key: "face_value_e4", label: "面值(元)", cell: amt },
  { key: "issue_price_e4", label: "发行价(元)", cell: amt },
  { key: "ipo_date", label: "上市日期", cell: date8Cell },
  { key: "due_date", label: "到期日期", cell: date8Cell },
  { key: "payments_per_year", label: "年付息次数", cell: (v) => intCell(v) },
  { key: "circulation", label: "发行/流通规模", cell: (v) => intCell(v) },
  { key: "exch_city", label: "交易市场/城市" },
  { key: "is_municipal", label: "是否城投债", cell: (v) => boolCell(v) },
  { key: "obs_us", label: "观测时间", cell: (v) => epochUsCell(v) },
];

function buildBond(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const under = str(r["underlying_symbol"]);
  const underPx = bondPx(r["underlying_last_e4"], 2);
  const kpis = [
    stat("标的", "symbol", symbolCell(r["symbol"])),
    stat("转债状态", "cb_state", enumCell(CB_STATE, r["cb_state"], { as: "tag", rawFallback: true })),
    stat("转债现价", "bond_last_e4", bondPx(r["bond_last_e4"], 3)),
    stat("正股 / 现价", "underlying_symbol / underlying_last_e4", { text: `${under ?? "--"} ${underPx.text}`, codes: true }),
    stat("转股价", "conv_price_e4", bondPx(r["conv_price_e4"], 2)),
    stat("转股价值", "conv_value_e4", bondPx(r["conv_value_e4"], 2)),
    stat("转股溢价率", "conv_premium_ratio_bp", bpCell(r["conv_premium_ratio_bp"], { signed: true, tone: "sign" })),
  ];
  const known = keysOf(BOND_LIVE, BOND_STATIC);
  known.add("field_errors");
  const tabs: SubTabVM[] = [
    {
      id: "detail",
      label: "债券与转债详情",
      body: kvView([
        group("live", "可转债实时估值", kvItems(r, BOND_LIVE)),
        group("static", "债券静态要素", kvItems(r, BOND_STATIC)),
        extraGroup(r, known),
      ]),
    },
  ];
  const fe = isRecord(r["field_errors"]) ? r["field_errors"] : null;
  if (fe && Object.keys(fe).length > 0) {
    const labels = new Map([...BOND_LIVE, ...BOND_STATIC].map((d) => [d.key, d.label]));
    const rows: Rec[] = Object.entries(fe).map(([field, err]) => ({ field, err }));
    tabs.push({
      id: "errors",
      label: `字段缺失/报错 (${rows.length})`,
      body: buildTable(
        rows,
        [
          {
            id: "field",
            title: "字段",
            rawKey: "field_errors.<key>",
            mono: true,
            sticky: true,
            width: 180,
            cell: (x) => {
              const f = String(x["field"]);
              const zh = labels.get(f);
              return zh ? { text: `${zh} (${f})`, title: f } : { text: f, mono: true };
            },
          },
          { id: "err", title: "错误码", rawKey: "field_errors.<value>", wrap: true, cell: (x) => textCell(x["err"], { tone: "danger", mono: true }) },
        ],
        { noExtras: true, rowKey: (x) => String(x["field"]), unit: "项" },
      ),
    });
  }
  return { kpis, tabs };
}

/* #22 can_cancel_order */
const CANCEL_DEFS: KvDef[] = [
  { key: "cancellable", label: "是否可撤", cell: (v) => boolCell(v, "可撤", "不可撤", { yes: "ok", no: "danger" }, "tag") },
  { key: "aseq_at", label: "当前事件序号", cell: (v) => intCell(v) },
];

function buildCanCancel(r: unknown, _ctx: BuildCtx, resp: ProbeResp): Parts {
  if (!isRecord(r)) return unrecognized();
  const c = r["cancellable"];
  const kpis = [
    stat(
      "预检结论",
      "cancellable",
      c === true
        ? { text: "当前可撤单", tone: "ok", as: "dot", title: "cancellable=true" }
        : c === false
          ? { text: "当前不可撤单", tone: "warn", as: "dot", title: "cancellable=false" }
          : dash(),
    ),
    stat("目标", "summary", { text: resp.summary, title: resp.summary, mono: true }),
  ];
  return single(kvView([group("cancel", "可撤预检", kvItems(r, CANCEL_DEFS)), extraGroup(r, keysOf(CANCEL_DEFS))]), kpis);
}

/* #23 download_history */
export function buildFailedTable(failed: unknown, names?: unknown): TableVM {
  const nameMap = isRecord(names) ? names : {};
  const rows: Rec[] = (Array.isArray(failed) ? failed : []).map((e) => {
    const base: Rec = Array.isArray(e)
      ? { symbol: e[0], code: e[1], msg: e[2], ...(e.length > 3 && typeof e[3] === "string" ? { name: e[3] } : {}) }
      : isRecord(e)
        ? { ...e }
        : { symbol: e };
    const sym = str(base["symbol"]);
    if ((base["name"] === undefined || base["name"] === null || base["name"] === "") && sym && sym in nameMap) {
      base["name"] = nameMap[sym];
    }
    return base;
  });
  return buildTable(
    rows,
    [
      {
        id: "symbol",
        title: "标的",
        rawKey: "failed[i][0]",
        consumes: ["symbol"],
        mono: true,
        sticky: true,
        width: 120,
        cell: (x) => textCell(x["symbol"], { mono: true }),
      },
      {
        id: "name",
        title: "名称",
        rawKey: "names[symbol]",
        consumes: ["name"],
        width: 100,
        cell: (x) => textCell(x["name"]),
      },
      {
        id: "code",
        title: "错误码",
        rawKey: "failed[i][1]",
        consumes: ["code"],
        mono: true,
        width: 140,
        cell: (x) => textCell(x["code"], { mono: true, tone: "danger" }),
      },
      { id: "msg", title: "失败原因", rawKey: "failed[i][2]", consumes: ["msg"], wrap: true, cell: (x) => textCell(x["msg"]) },
    ],
    {
      searchPlaceholder: "搜索标的 / 名称 / 错误",
      searchText: (x) => `${String(x["symbol"] ?? "")} ${String(x["name"] ?? "")} ${String(x["code"] ?? "")} ${String(x["msg"] ?? "")}`,
      unit: "项",
      empty: "无失败明细",
    },
  );
}

function jobElapsed(r: Rec): Cell {
  const a = num(r["started_us"]);
  const b = num(r["finished_us"]);
  return a !== null && b !== null && a > 0 && b >= a ? usDurCell(b - a) : dash();
}

const DL_DEFS: KvDef[] = [
  { key: "job_id", label: "任务编号", cell: (v) => textCell(v, { mono: true }) },
  { key: "agent_id", label: "执行 Agent", cell: (v) => textCell(v, { mono: true }) },
  { key: "state", label: "任务状态", cell: (v) => enumCell(DOWNLOAD_STATE, v, { as: "dot", rawFallback: true }) },
  { key: "done", label: "已完成数", cell: (v) => intCell(v) },
  { key: "total", label: "总标的数", cell: (v) => intCell(v) },
  { key: "queued_us", label: "入队时间", cell: (v) => epochUsCell(v) },
  { key: "started_us", label: "开始时间", cell: (v) => epochUsCell(v) },
  { key: "finished_us", label: "完成时间", cell: (v) => epochUsCell(v) },
];

function buildDownload(r: unknown): Parts {
  if (!isRecord(r)) return unrecognized();
  const failed = Array.isArray(r["failed"]) ? (r["failed"] as unknown[]) : [];
  const done = num(r["done"]);
  const total = num(r["total"]);
  const pct = done !== null && total !== null && total > 0 ? ` (${Math.floor((done * 100) / total)}%)` : "";
  const kpis = [
    stat("任务状态", "state", enumCell(DOWNLOAD_STATE, r["state"], { as: "tag", rawFallback: true })),
    stat("进度", "done / total", { text: `${done === null ? "--" : fmtInt(done)} / ${total === null ? "--" : fmtInt(total)}${pct}` }),
    stat("失败数", "failed.length", intCell(failed.length, "", gtZero("danger"))),
    stat("总耗时", "finished_us − started_us", jobElapsed(r)),
  ];
  const known = keysOf(DL_DEFS);
  known.add("failed");
  known.add("names");
  const tabs: SubTabVM[] = [
    {
      id: "job",
      label: "任务状态",
      body: kvView([
        group("job", "下载任务", [
          ...kvItems(r, DL_DEFS),
          { label: "执行耗时", rawKey: "finished_us − started_us", value: jobElapsed(r) },
        ]),
        extraGroup(r, known),
      ]),
    },
  ];
  if (failed.length > 0) tabs.push({ id: "failed", label: `失败明细 (${failed.length})`, body: buildFailedTable(failed, r["names"]) });
  return { kpis, tabs };
}

/* ---------- 入口 ---------- */

export const PROBE_BUILDERS = {
  "sys.ping": buildPing,
  "sys.info": buildInfo,
  "sys.dispatch_status": buildDispatchStatus,
  query_account: buildAccount,
  query_positions: buildPositions,
  query_debts: buildDebts,
  query_orders: buildOrders,
  query_trades: buildTrades,
  get_instrument_detail: buildInstrument,
  get_market_data: buildMarketData,
  quote_snapshot: buildQuoteSnapshot,
  reconcile: buildReconcile,
  "sys.logs": buildLogs,
  get_full_tick: buildFullTick,
  etf_valuation: buildEtfValuation,
  etf_info: buildEtfInfo,
  sector_list: buildSectorList,
  sector_stocks: buildSectorStocks,
  divid_factors: buildDividFactors,
  trading_dates: buildTradingDates,
  bond_info: buildBond,
  can_cancel_order: buildCanCancel,
  download_history: buildDownload,
} satisfies Record<ProbeId, Builder>;

/** ProbeResp → 视图模型。SKIP / FAIL 且无 result 时给出提示块；error.data.failed 渲染失败明细表。 */
export function buildProbeView(resp: ProbeResp, ctx: BuildCtx = { sessionTag: null }): ProbeVM {
  const hasResult = resp.result !== null && resp.result !== undefined;
  let notice: NoticeVM | undefined;
  if (!hasResult && resp.status === "SKIP") {
    notice = { tone: "skip", title: "已跳过", code: resp.error?.code ?? null, msg: resp.summary };
  } else if (!hasResult && resp.status === "FAIL") {
    notice = { tone: "danger", title: "点测失败", code: resp.error?.code ?? null, msg: resp.error?.msg ?? resp.summary };
  }
  if (!hasResult) {
    const tabs: SubTabVM[] = [];
    const data = resp.error?.data;
    if (resp.status === "FAIL" && isRecord(data)) {
      if (Array.isArray(data["failed"])) {
        tabs.push({ id: "failed", label: `失败明细 (${(data["failed"] as unknown[]).length})`, body: buildFailedTable(data["failed"], data["names"]) });
      }
      const rest = extraGroup(data, new Set(["failed", "names"]), "错误详情（error.data）");
      if (rest) tabs.push({ id: "error_data", label: "错误详情", body: kvView([rest]) });
    }
    const vm: ProbeVM = { kpis: [], tabs };
    if (notice) vm.notice = notice;
    return vm;
  }
  const builder: Builder = PROBE_BUILDERS[resp.probe] ?? (() => unrecognized());
  const parts = builder(resp.result, ctx, resp);
  return notice ? { notice, ...parts } : parts;
}

/* ---------- 受控挂撤单闭环展示 ---------- */

export function loopStateBadge(state: string): EnumHit {
  const m = (LOOP_STATE_META as Record<string, { label: string; tone: Tone }>)[state];
  return m ? { label: m.label, tone: m.tone, title: state, known: true } : { label: state, tone: "unknown", title: state, known: false };
}

export function guardLabel(id: GuardId | string): string {
  return (GUARD_META as Record<string, { label: string }>)[id]?.label ?? id;
}

export interface StageDisplay {
  label: string;
  raw: string;
  icon: string;
  cum: string;
  step: string;
  title: string;
}

export function stageDisplay(s: StageView): StageDisplay {
  const meta = (LOOP_STAGE_META as Record<string, { index: number; label: string }>)[s.stage];
  const label = meta ? `${meta.index}. ${meta.label}` : s.stage;
  const icon = s.status === "DONE" ? "✓" : s.status === "FAILED" ? "✗" : s.status === "SKIPPED" ? "—" : "○";
  const titleLines = [`${s.stage} · ${s.status}`];
  if (s.implied && s.status === "DONE") titleLines.push("隐含推进：柜台已直接推进至后续状态");
  if (s.detail) titleLines.push(s.detail);
  return {
    label,
    raw: s.stage,
    icon,
    cum: `累计 ${s.t_us !== null ? `${fmtUsFloat(s.t_us)} ms` : "--"}`,
    // 时钟回拨等异常下 dt_us 可能为负：仅非负值加 "+"，杜绝 "+-1.000 ms"
    step: `本步 ${s.dt_us !== null ? `${s.dt_us >= 0 ? "+" : ""}${fmtUsFloat(s.dt_us)} ms` : "--"}`,
    title: titleLines.join("\n"),
  };
}

/** 闭环执行结果结构化摘要（8 项，替代 run/tag/order_uid/state/filled 英文碎片）。 */
export function loopSummary(view: LoopView): StatItem[] {
  const order = view.order ?? {};
  const brokerId = order.broker_order_id ?? view.tag_check?.broker_order_id ?? null;
  const filled = typeof order.filled_qty === "number" ? order.filled_qty : null;
  const dp = inferE4Dp([view.price_e4]);
  const os = enumCell(ORDER_STATE, order.state, { as: "dot" });
  const detail = `${LOOP_BIZ_LABEL[view.biz] ?? view.biz} ${view.symbol} ${fmtInt(view.qty)}股 @ ${e4Cell(view.price_e4, dp).text}`;
  return [
    stat("运行编号", "run_id", shortIdCell(view.run_id, 12)),
    stat("委托 UID", "order_uid", { text: String(view.order_uid), mono: true }),
    stat("柜台合同号", "order.broker_order_id", brokerId ? { text: brokerId, mono: true } : dash()),
    stat(
      "总耗时",
      "ended_us − t0_us",
      view.ended_us !== null && view.ended_us >= view.t0_us
        ? { text: `${fmtUsFloat(view.ended_us - view.t0_us)} ms` }
        : { text: "进行中", tone: "accent" },
    ),
    // 网格单元可能截断价格：title 携带完整明细，悬停可读
    stat("下单明细", "biz / symbol / qty / price_e4", { text: detail, title: `${detail} (biz=${view.biz})`, codes: true }),
    stat("订单状态", "order.state", os),
    stat(
      "成交数量",
      "order.filled_qty / qty",
      filled !== null && filled > 0
        ? { text: `${fmtInt(filled)} / ${fmtInt(view.qty)}`, tone: "danger", title: "出现成交：测试单意外成交，请人工核查持仓" }
        : { text: `${fmtInt(filled ?? 0)} / ${fmtInt(view.qty)}` },
    ),
    stat("追踪标签", "broker_tag", { text: view.broker_tag, mono: true }),
  ];
}
