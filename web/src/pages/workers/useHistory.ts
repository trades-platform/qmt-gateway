import { useEffect, useRef, useState } from "react";

import type { HistoryPage } from "../../api/workers";

import { workerErrorText } from "./texts";

export interface History<T> {
  items: T[] | null;
  error: string | null;
  /** 还有更早的记录时提供 */
  loadMore: (() => void) | undefined;
}

interface Loaded<T> {
  scope: string;
  items: T[];
  next: number | null;
}

/**
 * 倒序历史：`scope`（筛选条件）变化时重新开始；`version` 变化时只刷新第一页，并入已加载的内容。
 */
export function useHistory<T>(
  load: (before: number | null, signal: AbortSignal) => Promise<HistoryPage<T>>,
  idOf: (item: T) => string,
  scope: string,
  version: string,
): History<T> {
  const [loaded, setLoaded] = useState<Loaded<T> | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [loadingMore, setLoadingMore] = useState(false);
  const scopeRef = useRef(scope);
  scopeRef.current = scope;

  useEffect(() => {
    const ac = new AbortController();
    load(null, ac.signal)
      .then((page) => {
        if (ac.signal.aborted) return;
        setError(null);
        setLoaded((prev) => {
          const fresh = { scope, items: page.items, next: page.next_before };
          if (prev?.scope !== scope) return fresh;
          const ids = new Set(page.items.map(idOf));
          const known = prev.items.findIndex((x) => ids.has(idOf(x)));
          // 与已加载的内容不相连（离开很久后又有大量新记录），从第一页重新开始
          if (known < 0) return fresh;
          const older = prev.items.filter((x) => !ids.has(idOf(x)));
          return older.length === 0 ? fresh : { scope, items: [...page.items, ...older], next: prev.next };
        });
      })
      .catch((err: unknown) => {
        if (!ac.signal.aborted) setError(workerErrorText(err));
      });
    return () => ac.abort();
    // eslint-disable-next-line react-hooks/exhaustive-deps -- load 每次渲染都是新函数，由 scope 与 version 决定何时加载
  }, [scope, version]);

  const current = loaded?.scope === scope ? loaded : null;
  const next = current?.next ?? null;

  function loadMore(before: number): void {
    setLoadingMore(true);
    load(before, new AbortController().signal)
      .then((page) => {
        setLoaded((prev) => {
          if (prev === null || prev.scope !== scope || scopeRef.current !== scope) return prev;
          const ids = new Set(prev.items.map(idOf));
          return { scope, items: [...prev.items, ...page.items.filter((x) => !ids.has(idOf(x)))], next: page.next_before };
        });
      })
      .catch((err: unknown) => setError(workerErrorText(err)))
      .finally(() => setLoadingMore(false));
  }

  return {
    items: current?.items ?? null,
    error,
    loadMore: next === null || loadingMore ? undefined : () => loadMore(next),
  };
}
