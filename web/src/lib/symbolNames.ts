/* 证券名称：全站共用的缓存与批量查询。业务接口只返回代码，名称由这里补上。 */

import { useEffect, useSyncExternalStore } from "react";

import { ApiHttpError, api, getToken, onTokenSet } from "../api/client";

const BATCH = 200;
const RETRY_MS = [1_000, 3_000, 10_000, 60_000];
const REFRESH_MS = 3_600_000;

/** refs：当前有几个组件在用；at：最早何时再查，查询途中为 Infinity */
interface Entry {
  refs: number;
  at: number;
  tries: number;
}

const names = new Map<string, string>();
const entries = new Map<string, Entry>();
const listeners = new Set<() => void>();
let timer: number | undefined;
/** 令牌失效后不再请求，直到重新登录 */
let blocked = false;

function schedule(): void {
  window.clearTimeout(timer);
  timer = undefined;
  if (blocked || getToken() === null || document.hidden) return;
  let next = Infinity;
  for (const e of entries.values()) if (e.refs > 0) next = Math.min(next, e.at);
  if (next !== Infinity) timer = window.setTimeout(flush, Math.max(0, next - Date.now()));
}

function flush(): void {
  const now = Date.now();
  const due = [...entries].filter(([, e]) => e.refs > 0 && e.at <= now).map(([code]) => code);
  for (const code of due) entries.get(code)!.at = Infinity;
  for (let i = 0; i < due.length; i += BATCH) void ask(due.slice(i, i + BATCH));
  schedule();
}

async function ask(codes: string[]): Promise<void> {
  let retry: ReadonlySet<string> = new Set(codes);
  let changed = false;
  try {
    const resp = await api.instrumentNames(codes);
    retry = new Set(resp.pending);
    for (const [code, name] of Object.entries(resp.names)) {
      if (names.get(code) === name) continue;
      names.set(code, name);
      changed = true;
    }
  } catch (err) {
    if (err instanceof ApiHttpError && err.status === 401) blocked = true;
  }
  const now = Date.now();
  for (const code of codes) {
    const e = entries.get(code)!;
    e.at = now + (retry.has(code) ? RETRY_MS[Math.min(e.tries, RETRY_MS.length - 1)]! : REFRESH_MS);
    e.tries = retry.has(code) ? e.tries + 1 : 0;
  }
  if (changed) for (const fn of listeners) fn();
  schedule();
}

function subscribe(fn: () => void): () => void {
  listeners.add(fn);
  return () => {
    listeners.delete(fn);
  };
}

onTokenSet(() => {
  blocked = false;
  for (const e of entries.values()) if (e.tries > 0) Object.assign(e, { at: 0, tries: 0 });
  schedule();
});
// 部分测试在没有 DOM 的环境中导入本模块
if (typeof document !== "undefined") document.addEventListener("visibilitychange", schedule);

/** 返回查名函数；名称到达时重新渲染。未登录时只登记，登录后自动补查。 */
export function useSymbolNames(codes: readonly string[]): (code: string) => string | undefined {
  const key = codes.join(",");
  // 必须返回字符串：每次返回新对象会无限重渲染
  const snapshot = (): string => codes.map((c) => names.get(c) ?? "").join("\n");
  const found = useSyncExternalStore(subscribe, snapshot, snapshot).split("\n");
  useEffect(() => {
    const own = key === "" ? [] : key.split(",");
    for (const code of own) {
      const e = entries.get(code) ?? { refs: 0, at: 0, tries: 0 };
      e.refs += 1;
      entries.set(code, e);
    }
    schedule();
    return () => {
      for (const code of own) entries.get(code)!.refs -= 1;
      schedule();
    };
  }, [key]);
  return (code) => found[codes.indexOf(code)] || undefined;
}

/** 两侧都排除下划线，策略 ID `grid_588000_SH` 和文件名 `600519.SH_v2` 不算代码。 */
const CODE_RE = /(?<![0-9A-Za-z_])[0-9]{6}\.(?:SH|SZ|BJ)(?![0-9A-Za-z_])/g;

/** 文中出现的证券代码，已去重。 */
export function codesIn(text: string): string[] {
  return [...new Set(text.match(CODE_RE) ?? [])];
}

const squash = (s: string): string => s.normalize("NFKC").replace(/\s+/g, "");

/** 要在文中哪些位置之后补名称；原文已含该名称（不论写在代码前后）时不补。 */
export function namesToAdd(
  text: string,
  nameOf: (code: string) => string | undefined,
): { end: number; name: string }[] {
  const flat = squash(text);
  return [...text.matchAll(CODE_RE)].flatMap((m) => {
    const name = nameOf(m[0]);
    return name && !flat.includes(name) ? [{ end: m.index + m[0].length, name }] : [];
  });
}

/** 供 `title`、`<option>` 等只能放纯文字的地方使用；`texts` 为将要标注的全部原文。 */
export function useAnnotate(texts: readonly string[]): (text: string) => string {
  const nameOf = useSymbolNames(codesIn(texts.join("\n")));
  return (text) =>
    namesToAdd(text, nameOf).reduceRight((s, { end, name }) => `${s.slice(0, end)} ${name}${s.slice(end)}`, text);
}
