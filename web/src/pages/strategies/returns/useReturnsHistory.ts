/* 历史回看的取数：跨页快照必须一致，对不上就整套重取，取齐后一次替换。规则见 `HistoryResp`。 */

import { useCallback, useEffect, useRef, useState } from "react";

import { strategiesApi, type HistoryQuery, type HistoryResp } from "../../../api/strategies";
import { fmtEpochUs } from "../../../lib/format";
import { useAutoReload } from "../detail/useResource";

const REFRESH_MS = 60_000;
const RETRY_MS = 10_000;
const ATTEMPTS = 3;

export type ReturnsQuery = Omit<HistoryQuery, "page_to">;

/** 连续几次都读不到同一份快照。 */
export class HistoryChangingError extends Error {
  constructor() {
    super("数据正在更新，暂时读不完整，将自动重试");
    this.name = "HistoryChangingError";
  }
}

function tupleOf(p: HistoryResp): string {
  return JSON.stringify([
    p.coverage?.ledger_hash ?? null,
    p.coverage?.series_rev ?? null,
    p.normalized.from,
    p.normalized.to,
  ]);
}

function olderPage(q: ReturnsQuery, head: HistoryResp, page_to: string, signal: AbortSignal): Promise<HistoryResp> {
  // 默认的 to 是「今天」，跨日会变，所以用首页回显的值
  return strategiesApi.performanceHistory({ ...q, to: head.request.to, page_to }, signal);
}

/** 取 depth 页，最新的在前。任何一页的四元组对不上，就丢弃全部从头取；三次都不行则抛错。 */
async function loadPages(
  q: ReturnsQuery,
  depth: number,
  signal: AbortSignal,
  seed?: HistoryResp,
): Promise<HistoryResp[]> {
  for (let attempt = 0; attempt < ATTEMPTS; attempt += 1) {
    const head = attempt === 0 && seed ? seed : await strategiesApi.performanceHistory(q, signal);
    const pages = [head];
    let next = head.next_page_to;
    while (next !== null && pages.length < depth) {
      const page = await olderPage(q, head, next, signal);
      if (tupleOf(page) !== tupleOf(head)) break;
      pages.push(page);
      next = page.next_page_to;
    }
    if (next === null || pages.length === depth) return pages;
  }
  throw new HistoryChangingError();
}

/** 整套替换的原因；只是正常收盘、日期前进时为 null。 */
function changeText(old: HistoryResp, now: HistoryResp): string | null {
  let what: string;
  if (old.target.member_hash !== now.target.member_hash) what = "名单已变化";
  else if (old.coverage?.ledger_hash !== now.coverage?.ledger_hash) what = "参与计算的账本已变化";
  else if (old.coverage?.series_rev !== now.coverage?.series_rev) what = "历史数据已修订";
  else return null;
  return `${what}，已于 ${fmtEpochUs(now.ts_us, "time").slice(0, 5)} 重新计算`;
}

interface Held {
  key: string;
  /** 这一套页面是用什么条件取的；`from` 随日期前进，翻页时不能用新的 */
  query: ReturnsQuery | null;
  /** 最新的一页在前 */
  pages: HistoryResp[];
  busy: "load" | "more" | null;
  error: unknown;
  changed: string | null;
}

export interface ReturnsHistory extends Pick<Held, "pages" | "busy" | "error" | "changed"> {
  reload: () => void;
  loadMore: () => void;
}

const emptyState = (key: string): Held => ({ key, query: null, pages: [], busy: "load", error: null, changed: null });

/**
 * `key` 变化表示换了条件：中止旧请求，旧数据不留在新条件下。
 * 条件不变而 `query.from` 随日期前进时，下次刷新自然用上新值。
 */
export function useReturnsHistory(query: ReturnsQuery, key: string): ReturnsHistory {
  const [state, setState] = useState<Held>(() => emptyState(key));
  const held = useRef(state);
  const queryRef = useRef(query);
  const flow = useRef<AbortController | null>(null);

  useEffect(() => {
    queryRef.current = query;
  });

  const commit = useCallback((next: Held) => {
    held.current = next;
    setState(next);
  }, []);

  /** 同一时间只有一个流程，后发起的中止先前的。 */
  const run = useCallback(
    (busy: "load" | "more", job: (q: ReturnsQuery, signal: AbortSignal) => Promise<Pick<Held, "query" | "pages">>) => {
      flow.current?.abort();
      const ac = new AbortController();
      flow.current = ac;
      commit({ ...held.current, busy });
      job(queryRef.current, ac.signal)
        .then((next) => {
          if (ac.signal.aborted) return;
          const old = held.current;
          const changed = old.pages[0] && next.pages[0] ? changeText(old.pages[0], next.pages[0]) : null;
          commit({ ...old, ...next, busy: null, error: null, changed: changed ?? old.changed });
        })
        .catch((error: unknown) => {
          // 已有的一整套继续显示
          if (!ac.signal.aborted) commit({ ...held.current, busy: null, error });
        });
    },
    [commit],
  );

  const reload = useCallback(() => {
    run("load", async (q, signal) => {
      const { pages } = held.current;
      if (pages.length === 0) return { query: q, pages: await loadPages(q, 1, signal) };
      const head = await strategiesApi.performanceHistory(q, signal);
      if (tupleOf(head) === tupleOf(pages[0]!)) return { query: q, pages: [head, ...pages.slice(1)] };
      return { query: q, pages: await loadPages(q, pages.length, signal, head) };
    });
  }, [run]);

  const loadMore = useCallback(() => {
    run("more", async (q, signal) => {
      const { pages, query: used } = held.current;
      const next = pages.at(-1)?.next_page_to ?? null;
      if (next === null || used === null) return { query: used, pages };
      const page = await olderPage(used, pages[0]!, next, signal);
      if (tupleOf(page) === tupleOf(pages[0]!)) return { query: used, pages: [...pages, page] };
      return { query: q, pages: await loadPages(q, pages.length + 1, signal) };
    });
  }, [run]);

  useEffect(() => {
    commit(emptyState(key));
    reload();
    return () => flow.current?.abort();
  }, [key, commit, reload]);

  // 换条件后到 effect 执行前还有一次渲染，此时不能露出旧条件的数据
  const view = state.key === key ? state : emptyState(key);
  useAutoReload({ loading: view.busy !== null, reload }, view.pages.length > 0 ? REFRESH_MS : RETRY_MS);
  return { pages: view.pages, busy: view.busy, error: view.error, changed: view.changed, reload, loadMore };
}
