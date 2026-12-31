import { useCallback, useEffect, useRef, useState } from "react";

export interface Polled<T> {
  data: T | null;
  /** 最近一次刷新失败的原因；`data` 仍是之前的内容 */
  error: unknown;
  refresh: () => Promise<void>;
}

/** 定时刷新：页面不可见时暂停，较早请求的响应不覆盖较新的结果，失败时保留已有内容。 */
export function usePolled<T>(load: () => Promise<T>, everyMs: number, enabled: boolean): Polled<T> {
  const [state, setState] = useState<{ data: T | null; error: unknown }>({ data: null, error: null });
  const seq = useRef({ issued: 0, applied: 0 });
  const loadRef = useRef(load);
  loadRef.current = load;

  const refresh = useCallback(async (): Promise<void> => {
    const mine = ++seq.current.issued;
    const settle = (next: (prev: { data: T | null; error: unknown }) => { data: T | null; error: unknown }): void => {
      if (mine < seq.current.applied) return;
      seq.current.applied = mine;
      setState(next);
    };
    try {
      const data = await loadRef.current();
      settle(() => ({ data, error: null }));
    } catch (error) {
      settle((prev) => ({ ...prev, error }));
    }
  }, []);

  useEffect(() => {
    if (!enabled) return;
    const poll = (): void => {
      if (!document.hidden) void refresh();
    };
    poll();
    const timer = window.setInterval(poll, everyMs);
    document.addEventListener("visibilitychange", poll);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", poll);
    };
  }, [enabled, everyMs, refresh]);

  return { ...state, refresh };
}
