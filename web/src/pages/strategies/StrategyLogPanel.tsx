/* 策略有界日志查看器：app/stderr 切换、级别与日期过滤、SSE 游标重连、纯文本转义、gap/seg/truncated/权限提示。 */

import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";

import { ApiHttpError } from "../../api/client";
import { followStrategyLogs, strategiesApi, type LogItemView } from "../../api/strategies";
import { fmtDate8, fmtEpochMs } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Segmented } from "../../ui/Segmented";
import { Tag } from "../../ui/Tag";

import {
  EMPTY_LOG_STATE,
  formatLogLineText,
  formatStrategyError,
  reduceSseLogEvent,
  type LogViewerState,
} from "./helpers";

const SCROLL_END_SLACK_PX = 24;

/** 北京时间的日期，YYYYMMDD。 */
function cnDay(ms: number): string {
  return fmtEpochMs(ms, "date").replaceAll("-", "");
}

function logErrorText(err: unknown): string {
  const text = formatStrategyError(err);
  return err instanceof ApiHttpError && err.status === 429
    ? `同时打开的日志太多（每个策略最多 2 个），请关闭其他日志页面后重新开启跟随。${text}`
    : text;
}

export interface StrategyLogPanelViewProps {
  sid: string;
  stream: "app" | "stderr";
  onStreamChange: (s: "app" | "stderr") => void;
  level: string;
  onLevelChange: (lvl: string) => void;
  /** YYYYMMDD；空串为全部日期 */
  day: string;
  onDayChange: (day: string) => void;
  availableDays: readonly string[];
  /** 正在看过去某天的日志，不能跟随 */
  pastDay: boolean;
  following: boolean;
  onToggleFollow: () => void;
  /** 用户上翻回看：停止跟随，断开日志流 */
  onPauseFollow: () => void;
  onReload: () => void;
  logsStatus?: "ok" | "missing" | "permission_denied" | "corrupt";
  remoteStatus?: string | null;
  state: LogViewerState;
  error: string | null;
}

/** 纯展示视图：所有日志行仅通过 React 文本节点渲染（严禁 dangerouslySetInnerHTML），`<script>` 等原文转义。 */
export function StrategyLogPanelView({
  sid,
  stream,
  onStreamChange,
  level,
  onLevelChange,
  day,
  onDayChange,
  availableDays,
  pastDay,
  following,
  onToggleFollow,
  onPauseFollow,
  onReload,
  logsStatus,
  remoteStatus,
  state,
  error,
}: StrategyLogPanelViewProps): ReactNode {
  const preRef = useRef<HTMLPreElement>(null);
  const lastTopRef = useRef(0);

  const scrollToEnd = (): void => {
    const el = preRef.current;
    if (el) el.scrollTop = el.scrollHeight;
  };
  // 首屏从末尾看起；之后只有跟随时才滚动，暂停后停在用户翻到的位置
  const hasLines = state.lines.length > 0;
  useLayoutEffect(scrollToEnd, [hasLines]);
  useLayoutEffect(() => {
    if (following) scrollToEnd();
  }, [following, state.lines]);

  function onScroll(): void {
    const el = preRef.current;
    if (!el) return;
    const movedUp = el.scrollTop < lastTopRef.current;
    lastTopRef.current = el.scrollTop;
    // 内容或高度变化也会触发滚动事件，只有离开末尾的上翻才算用户在回看
    if (following && movedUp && el.scrollHeight - el.clientHeight - el.scrollTop > SCROLL_END_SLACK_PX) onPauseFollow();
  }

  return (
    <div className="panel b10-log-panel">
      <div className="panel-head">
        <span className="title">策略日志 · {sid}</span>
        <Segmented
          options={[
            { value: "app" as const, label: "app.jsonl" },
            { value: "stderr" as const, label: "stderr" },
          ]}
          value={stream}
          onChange={onStreamChange}
        />
        <select
          aria-label="日志级别"
          value={level}
          onChange={(e) => onLevelChange(e.target.value)}
          disabled={stream === "stderr"}
        >
          <option value="">全部级别</option>
          <option value="DEBUG">DEBUG+</option>
          <option value="INFO">INFO+</option>
          <option value="WARNING">WARNING+</option>
          <option value="ERROR">ERROR+</option>
        </select>
        <select
          aria-label="日志日期"
          title={stream === "stderr" ? "stderr 没有时间戳，整个文件按最后写入的日期归类" : "按每行日志的北京时间筛选"}
          value={day}
          onChange={(e) => onDayChange(e.target.value)}
        >
          <option value="">全部日期</option>
          {/* 切换日志流后，所选日期可能没有记录，仍要显示出来 */}
          {[...new Set([...availableDays, day])]
            .filter(Boolean)
            .sort()
            .reverse()
            .map((d) => (
              <option key={d} value={d}>
                {fmtDate8(d)}
              </option>
            ))}
        </select>
        <span className="spacer" />
        {state.truncated && <Tag tone="warn">已截断(≤256KiB)</Tag>}
        {state.gaps.length > 0 && <Tag tone="warn">跳段/缺口({state.gaps[state.gaps.length - 1]})</Tag>}
        {state.segments.length > 0 && <Tag tone="accent">切段 #{state.segments[state.segments.length - 1]}</Tag>}
        {state.endedReason && <Tag tone="default">流已结束({state.endedReason})</Tag>}
        <Button
          size="sm"
          variant={following ? "primary" : "default"}
          disabled={pastDay}
          title={pastDay ? "正在看历史日期；选「全部日期」或今天才能跟随" : undefined}
          onClick={onToggleFollow}
        >
          {following ? "暂停跟随" : "开启跟随(SSE)"}
        </Button>
        <Button size="sm" onClick={onReload}>
          刷新
        </Button>
      </div>
      <div className="panel-body b10-log-body">
        {logsStatus === "permission_denied" && (
          <div className="banner banner-warn">
            日志目录无读取权限（permission_denied）：状态页保持可读，但无法拉取日志内容，请检查目录 ACL/权限。
          </div>
        )}
        {remoteStatus && (
          <div className="banner banner-warn">
            跨主机日志状态：<code className="mono">{remoteStatus}</code>（状态文件主机名与本机不同）。
          </div>
        )}
        {error && <div className="banner banner-danger">{error}</div>}
        <pre className="b10-log-pre mono" data-testid="strategy-log-lines" ref={preRef} onScroll={onScroll}>
          {state.lines.length === 0 ? (
            <span className="muted">{day ? `${fmtDate8(day)} 没有符合条件的日志` : "暂无日志记录"}</span>
          ) : (
            state.lines.map((item: LogItemView, idx: number) => (
              <div key={`${item.cursor ?? idx}-${idx}`} className="b10-log-line">
                {formatLogLineText(item)}
              </div>
            ))
          )}
        </pre>
      </div>
    </div>
  );
}

export function StrategyLogPanel({
  sid,
  initialFollowing = true,
  logsStatus,
  remoteStatus,
}: {
  sid: string;
  initialFollowing?: boolean;
  logsStatus?: "ok" | "missing" | "permission_denied" | "corrupt";
  remoteStatus?: string | null;
}): ReactNode {
  const [stream, setStream] = useState<"app" | "stderr">("app");
  const [level, setLevel] = useState<string>("");
  const [day, setDay] = useState<string>("");
  const [availableDays, setAvailableDays] = useState<readonly string[]>([]);
  // 用户的选择；看历史日期时只是不生效，切回后恢复
  const [wantFollow, setFollowing] = useState<boolean>(initialFollowing);
  const [state, setState] = useState<LogViewerState>(EMPTY_LOG_STATE);
  const [error, setError] = useState<string | null>(null);
  const [reloadTick, setReloadTick] = useState(0);
  const [readyKey, setReadyKey] = useState<string>("");
  const abortRef = useRef<AbortController | null>(null);
  const cursorRef = useRef<string | null>(null);
  const fatalStoppedRef = useRef<boolean>(false);

  const pastDay = day !== "" && day !== cnDay(Date.now());
  const following = wantFollow && !pastDay;
  const scopeKey = `${sid}|${stream}|${level}|${day}|${reloadTick}`;

  // Effect 1 (B10 R2 N6): reset cursorRef on sid/stream/level/day change; only mark readyKey AFTER first page returns!
  useEffect(() => {
    const ac = new AbortController();
    fatalStoppedRef.current = false;
    cursorRef.current = null;
    setReadyKey("");
    setError(null);
    setState(EMPTY_LOG_STATE);
    void (async () => {
      try {
        const page = await strategiesApi.logs(sid, {
          stream,
          direction: "backward",
          limit: 200,
          level: stream === "app" && level ? level : null,
          day: day || null,
          signal: ac.signal,
        });
        if (ac.signal.aborted) return;
        cursorRef.current = page.next_cursor;
        setAvailableDays(page.available_days);
        setState({
          lines: page.items,
          cursor: page.next_cursor,
          gaps: [],
          segments: [],
          truncated: page.truncated,
          endedReason: null,
        });
        setReadyKey(scopeKey);
      } catch (err) {
        if (!ac.signal.aborted) {
          setError(logErrorText(err));
        }
      }
    })();
    return () => ac.abort();
  }, [sid, stream, level, day, reloadTick, scopeKey]);

  // Effect 2 (B10 N3 + N6): start SSE follow ONLY after first page for current scopeKey finished; keep terminal errors!
  useEffect(() => {
    abortRef.current?.abort();
    if (!following || readyKey !== scopeKey) return;
    const ac = new AbortController();
    abortRef.current = ac;

    void followStrategyLogs({
      sid,
      stream,
      level: stream === "app" && level ? level : null,
      initialCursor: cursorRef.current,
      signal: ac.signal,
      onEvent: (name, payload) => {
        const ts = name === "log" ? (payload as LogItemView | null)?.ts_us : undefined;
        if (day && typeof ts === "number" && cnDay(ts / 1000) > day) {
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
        setError(logErrorText(err));
        if (fatal) {
          fatalStoppedRef.current = true;
          setFollowing(false);
        }
      },
    });

    return () => {
      ac.abort();
    };
  }, [sid, stream, level, day, following, readyKey, scopeKey]);

  return (
    <StrategyLogPanelView
      sid={sid}
      stream={stream}
      onStreamChange={setStream}
      level={level}
      onLevelChange={setLevel}
      day={day}
      onDayChange={setDay}
      availableDays={availableDays}
      pastDay={pastDay}
      following={following}
      onToggleFollow={() => {
        setFollowing((f) => {
          if (!f) {
            fatalStoppedRef.current = false;
            setError(null);
          }
          return !f;
        });
      }}
      onPauseFollow={() => setFollowing(false)}
      onReload={() => setReloadTick((n) => n + 1)}
      logsStatus={logsStatus}
      remoteStatus={remoteStatus}
      state={state}
      error={error}
    />
  );
}
