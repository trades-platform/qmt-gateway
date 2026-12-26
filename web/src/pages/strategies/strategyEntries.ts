/* 策略定义（describe）的加载状态。每次加载都会在网关启动一个子进程，所以成功结果在页面间复用。 */

import { useCallback, useRef, useState } from "react";

import { strategiesApi, type StrategyEntriesResp, type StrategyEntrySchema } from "../../api/strategies";

import { formatStrategyError, normalizeDescribeEntries } from "./helpers";

export interface StrategyEntriesState {
  status: "loading" | "ready" | "empty" | "error";
  entries: StrategyEntrySchema[];
  /** 无法加载的策略文件：模块名 → 原因 */
  fileErrors: Record<string, string>;
  strategiesDir: string | null;
  /** 最近一次加载失败的原因；刷新失败时旧定义仍可用 */
  error: string | null;
  refreshing: boolean;
}

export const LOADING_ENTRIES: StrategyEntriesState = {
  status: "loading",
  entries: [],
  fileErrors: {},
  strategiesDir: null,
  error: null,
  refreshing: false,
};

export function entriesStateFromResp(resp: StrategyEntriesResp): StrategyEntriesState {
  const entries = normalizeDescribeEntries(resp);
  return {
    status: entries.length > 0 ? "ready" : "empty",
    entries,
    fileErrors: resp.errors ?? {},
    strategiesDir: resp.strategies_dir ?? null,
    error: null,
    refreshing: false,
  };
}

export function entriesStateFromError(prev: StrategyEntriesState, err: unknown): StrategyEntriesState {
  const error = formatStrategyError(err);
  return prev.status === "ready" ? { ...prev, error, refreshing: false } : { ...LOADING_ENTRIES, status: "error", error };
}

/** 打开弹窗时是否重新加载：已就绪且无错误时复用，避免反复占用网关的执行线程。 */
export function shouldReloadEntries(s: StrategyEntriesState): boolean {
  return s.status === "error" || s.status === "empty" || s.error !== null || Object.keys(s.fileErrors).length > 0;
}

let cached: StrategyEntriesState | null = null;

export function useStrategyEntries(): { state: StrategyEntriesState; reload: () => void } {
  const [state, setState] = useState<StrategyEntriesState>(() => cached ?? LOADING_ENTRIES);
  const stateRef = useRef(state);
  const inFlightRef = useRef(false);

  const reload = useCallback(() => {
    if (inFlightRef.current) return;
    inFlightRef.current = true;
    const apply = (next: StrategyEntriesState): void => {
      stateRef.current = next;
      setState(next);
    };
    const prev = stateRef.current;
    apply(prev.status === "ready" ? { ...prev, refreshing: true } : LOADING_ENTRIES);
    void strategiesApi
      .entries()
      .then((resp) => {
        const next = entriesStateFromResp(resp);
        cached = next.status === "ready" ? next : null;
        apply(next);
      })
      .catch((err: unknown) => apply(entriesStateFromError(prev, err)))
      .finally(() => {
        inFlightRef.current = false;
      });
  }, []);

  return { state, reload };
}
