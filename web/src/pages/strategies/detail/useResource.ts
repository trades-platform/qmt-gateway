import { useCallback, useEffect, useState } from "react";

import { formatStrategyError } from "../helpers";

export interface Resource<T> {
  data: T | null;
  error: string | null;
  loading: boolean;
  reload: () => void;
}

/** 定时重新加载；上一次返回后才计时，慢请求不会被下一次打断。`everyMs` 为 null 时不刷新。 */
export function useAutoReload({ loading, reload }: Pick<Resource<unknown>, "loading" | "reload">, everyMs: number | null): void {
  useEffect(() => {
    if (loading || everyMs === null) return;
    const t = window.setInterval(() => {
      if (!document.hidden) reload();
    }, everyMs);
    return () => window.clearInterval(t);
  }, [loading, reload, everyMs]);
}

/** 标签内按需加载的数据。`version` 变化时重新加载，期间保留旧数据；为 null 时不加载。 */
export function useResource<T>(load: (signal: AbortSignal) => Promise<T>, version: string | null): Resource<T> {
  const [state, setState] = useState<Omit<Resource<T>, "reload">>({ data: null, error: null, loading: true });
  const [tick, setTick] = useState(0);

  useEffect(() => {
    if (version === null) {
      setState({ data: null, error: null, loading: false });
      return;
    }
    const ac = new AbortController();
    setState((prev) => ({ ...prev, loading: true }));
    load(ac.signal)
      .then((data) => {
        if (!ac.signal.aborted) setState({ data, error: null, loading: false });
      })
      .catch((err: unknown) => {
        if (!ac.signal.aborted) setState((prev) => ({ ...prev, error: formatStrategyError(err), loading: false }));
      });
    return () => ac.abort();
    // eslint-disable-next-line react-hooks/exhaustive-deps -- load 每次渲染都是新函数，由 version 决定何时重新加载
  }, [version, tick]);

  const reload = useCallback(() => setTick((n) => n + 1), []);
  return { ...state, reload };
}
