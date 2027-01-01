/* 有界日志查看器的展示层，策略与后台服务共用：工具栏、提示、日志行。数据由 useLogFeed 提供。 */

import { useLayoutEffect, useRef, type ReactNode } from "react";

import type { LogItemView } from "../../api/strategies";
import { fmtDate8 } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Segmented } from "../../ui/Segmented";
import { SymbolText } from "../../ui/SymbolLabel";
import { Tag } from "../../ui/Tag";

import { formatLogLineText, type LogViewerState } from "./helpers";

const SCROLL_END_SLACK_PX = 24;

export interface LogViewProps {
  title: ReactNode;
  testId: string;
  stream: "app" | "stderr";
  onStreamChange: (s: "app" | "stderr") => void;
  level: string;
  onLevelChange: (lvl: string) => void;
  /** YYYYMMDD；空串为全部日期 */
  day: string;
  onDayChange: (day: string) => void;
  availableDays: readonly string[];
  dayTitle: string;
  /** 正在看过去某天的日志，不能跟随 */
  pastDay: boolean;
  following: boolean;
  onToggleFollow: () => void;
  /** 用户上翻回看：停止跟随，断开日志流 */
  onPauseFollow: () => void;
  onReload: () => void;
  state: LogViewerState;
  error: string | null;
  /** 代替日志流、级别与日期筛选，如只看某次运行时 */
  filters?: ReactNode;
  /** 日志行上方的提示 */
  notices?: ReactNode;
  emptyText?: string;
  formatLine?: (item: LogItemView) => string;
  /** 还有更早的日志时提供 */
  onLoadOlder?: () => void;
}

/** 所有日志行仅通过 React 文本节点渲染（严禁 dangerouslySetInnerHTML），`<script>` 等原文转义。 */
export function LogView({
  title,
  testId,
  stream,
  onStreamChange,
  level,
  onLevelChange,
  day,
  onDayChange,
  availableDays,
  dayTitle,
  pastDay,
  following,
  onToggleFollow,
  onPauseFollow,
  onReload,
  state,
  error,
  filters,
  notices,
  emptyText = "暂无日志记录",
  formatLine = formatLogLineText,
  onLoadOlder,
}: LogViewProps): ReactNode {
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
      <div className="panel-head b10-log-head">
        <span className="title">{title}</span>
        {filters || (
          <>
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
            <select aria-label="日志日期" title={dayTitle} value={day} onChange={(e) => onDayChange(e.target.value)}>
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
          </>
        )}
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
        {notices}
        {error && (
          <div className="banner banner-danger">
            <SymbolText>{error}</SymbolText>
          </div>
        )}
        {onLoadOlder && (
          <div>
            <Button size="sm" onClick={onLoadOlder}>
              加载更早的日志
            </Button>
          </div>
        )}
        <pre className="b10-log-pre mono" data-testid={testId} ref={preRef} onScroll={onScroll}>
          {state.lines.length === 0 ? (
            <span className="muted">{day ? `${fmtDate8(day)} 没有符合条件的日志` : emptyText}</span>
          ) : (
            state.lines.map((item, idx) => (
              <div key={`${item.cursor ?? idx}-${idx}`} className="b10-log-line">
                {formatLine(item)}
              </div>
            ))
          )}
        </pre>
      </div>
    </div>
  );
}
