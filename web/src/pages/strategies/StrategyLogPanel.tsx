/* 策略有界日志查看器：app/stderr 切换、级别与日期过滤、SSE 游标重连、纯文本转义、gap/seg/truncated/权限提示。 */

import { useState, type ReactNode } from "react";

import { ApiHttpError } from "../../api/client";
import { strategiesApi } from "../../api/strategies";
import { fmtEpochMs } from "../../lib/format";

import { formatStrategyError } from "./helpers";
import { LogView, type LogViewProps } from "./LogView";
import { useLogFeed } from "./useLogFeed";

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

export interface StrategyLogPanelViewProps extends Omit<LogViewProps, "title" | "testId" | "dayTitle" | "notices"> {
  sid: string;
  logsStatus?: "ok" | "missing" | "permission_denied" | "corrupt";
  remoteStatus?: string | null;
}

export function StrategyLogPanelView({ sid, logsStatus, remoteStatus, ...view }: StrategyLogPanelViewProps): ReactNode {
  return (
    <LogView
      {...view}
      title={`策略日志 · ${sid}`}
      testId="strategy-log-lines"
      dayTitle={view.stream === "stderr" ? "stderr 没有时间戳，整个文件按最后写入的日期归类" : "按每行日志的北京时间筛选"}
      notices={
        <>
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
        </>
      }
    />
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
  const effLevel = stream === "app" && level ? level : null;
  const feed = useLogFeed({
    scope: `${sid}|${stream}|${level}|${day}`,
    load: (before, signal) =>
      strategiesApi.logs(sid, {
        stream,
        cursor: before,
        direction: "backward",
        limit: 200,
        level: effLevel,
        day: day || null,
        signal,
      }),
    streamUrl: (cursor) => strategiesApi.streamUrl(sid, { stream, cursor, level: effLevel }),
    day,
    dayOf: cnDay,
    errorText: logErrorText,
    initialFollowing,
  });

  return (
    <StrategyLogPanelView
      sid={sid}
      stream={stream}
      onStreamChange={setStream}
      level={level}
      onLevelChange={setLevel}
      day={day}
      onDayChange={setDay}
      availableDays={feed.availableDays}
      pastDay={feed.pastDay}
      following={feed.following}
      onToggleFollow={feed.toggleFollow}
      onPauseFollow={feed.pauseFollow}
      onReload={feed.reload}
      logsStatus={logsStatus}
      remoteStatus={remoteStatus}
      state={feed.state}
      error={feed.error}
    />
  );
}
