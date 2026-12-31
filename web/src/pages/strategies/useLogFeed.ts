/* 日志的首屏加载与 SSE 跟随，策略与后台服务共用。 */

import { useEffect, useRef, useState } from "react";

import { followLogs, type LogItemView } from "../../api/strategies";

import { EMPTY_LOG_STATE, reduceSseLogEvent, type LogViewerState } from "./helpers";

export interface LogFeedPage {
  items: LogItemView[];
  next_cursor: string | null;
  prev_cursor: string | null;
  has_more: boolean;
  truncated: boolean;
  available_days: string[];
}

export interface LogFeedSource<P extends LogFeedPage> {
  /** 数据范围；变化时从头加载 */
  scope: string;
  /** `before` 为空时取最新一页，否则取该位置之前的一页 */
  load: (before: string | null, signal: AbortSignal) => Promise<P>;
  streamUrl: (cursor: string | null) => string;
  /** YYYYMMDD；空串为全部日期 */
  day: string;
  dayOf: (epochMs: number) => string;
  errorText: (err: unknown) => string;
  initialFollowing: boolean;
}

export interface LogFeed<P extends LogFeedPage> {
  /** 首屏返回的内容；加载中为 null */
  page: P | null;
  availableDays: readonly string[];
  state: LogViewerState;
  error: string | null;
  pastDay: boolean;
  following: boolean;
  toggleFollow: () => void;
  pauseFollow: () => void;
  reload: () => void;
  loadOlder: (() => void) | undefined;
}

export function useLogFeed<P extends LogFeedPage>(source: LogFeedSource<P>): LogFeed<P> {
  const { scope, day } = source;
  const sourceRef = useRef(source);
  sourceRef.current = source;
  const [page, setPage] = useState<P | null>(null);
  const [availableDays, setAvailableDays] = useState<readonly string[]>([]);
  // 用户的选择；看历史日期时只是不生效，切回后恢复
  const [wantFollow, setFollowing] = useState<boolean>(source.initialFollowing);
  const [state, setState] = useState<LogViewerState>(EMPTY_LOG_STATE);
  const [error, setError] = useState<string | null>(null);
  const [reloadTick, setReloadTick] = useState(0);
  const [readyKey, setReadyKey] = useState<string>("");
  const [older, setOlder] = useState<string | null>(null);
  const cursorRef = useRef<string | null>(null);
  const loadRef = useRef<AbortController | null>(null);

  const pastDay = day !== "" && day !== source.dayOf(Date.now());
  const following = wantFollow && !pastDay;
  const scopeKey = `${scope}|${reloadTick}`;

  // 范围变化时重置游标；首屏返回后才标记就绪
  useEffect(() => {
    const ac = new AbortController();
    loadRef.current = ac;
    cursorRef.current = null;
    setReadyKey("");
    setError(null);
    setPage(null);
    setOlder(null);
    setState(EMPTY_LOG_STATE);
    void (async () => {
      try {
        const first = await sourceRef.current.load(null, ac.signal);
        if (ac.signal.aborted) return;
        cursorRef.current = first.next_cursor;
        setPage(first);
        setOlder(first.has_more ? first.prev_cursor : null);
        setAvailableDays(first.available_days);
        setState({ ...EMPTY_LOG_STATE, lines: first.items, cursor: first.next_cursor, truncated: first.truncated });
        setReadyKey(scopeKey);
      } catch (err) {
        if (!ac.signal.aborted) setError(sourceRef.current.errorText(err));
      }
    })();
    return () => ac.abort();
  }, [scopeKey]);

  // 当前范围的首屏加载完成后才开始跟随；终止性错误保留在页面上
  useEffect(() => {
    if (!following || readyKey !== scopeKey) return;
    const ac = new AbortController();
    void followLogs({
      urlOf: (cursor) => sourceRef.current.streamUrl(cursor),
      initialCursor: cursorRef.current,
      signal: ac.signal,
      onEvent: (name, payload) => {
        const ts = name === "log" ? (payload as LogItemView | null)?.ts_us : undefined;
        if (day && typeof ts === "number" && sourceRef.current.dayOf(ts / 1000) > day) {
          // 看今天的日志时跨过了零点：新一天的内容不混进来
          setFollowing(false);
          ac.abort();
          return;
        }
        setState((prev) => {
          const nxt = reduceSseLogEvent(prev, name, payload);
          cursorRef.current = nxt.cursor;
          return nxt;
        });
      },
      onError: (err, fatal) => {
        setError(sourceRef.current.errorText(err));
        if (fatal) setFollowing(false);
      },
    });
    return () => ac.abort();
  }, [day, following, readyKey, scopeKey]);

  function loadOlder(before: string): void {
    const signal = loadRef.current?.signal;
    if (!signal) return;
    setFollowing(false);
    setOlder(null);
    sourceRef.current
      .load(before, signal)
      .then((prevPage) => {
        if (signal.aborted) return;
        setOlder(prevPage.has_more ? prevPage.prev_cursor : null);
        setState((prev) => ({ ...prev, lines: [...prevPage.items, ...prev.lines] }));
      })
      .catch((err: unknown) => {
        if (signal.aborted) return;
        setOlder(before);
        setError(sourceRef.current.errorText(err));
      });
  }

  return {
    page,
    availableDays,
    state,
    error,
    pastDay,
    following,
    toggleFollow: () => {
      if (!wantFollow) setError(null);
      setFollowing(!wantFollow);
    },
    pauseFollow: () => setFollowing(false),
    reload: () => setReloadTick((n) => n + 1),
    loadOlder: older === null ? undefined : () => loadOlder(older),
  };
}
