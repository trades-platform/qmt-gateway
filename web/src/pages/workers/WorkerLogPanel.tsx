/* 服务日志：按级别、日期查看，或只看某次运行；可实时跟随。 */

import { useState, type ReactNode } from "react";
import { useSearchParams } from "react-router-dom";

import { workersApi } from "../../api/workers";
import { Button } from "../../ui/Button";
import { Tag } from "../../ui/Tag";
import { LogView } from "../strategies/LogView";
import { useLogFeed } from "../strategies/useLogFeed";

import { workerErrorText, workerLogLine, zonedDay } from "./texts";
import type { WorkerTabProps } from "./WorkerDetailPage";

export function WorkerLogPanel({ w, data }: WorkerTabProps): ReactNode {
  const [search, setSearch] = useSearchParams();
  const runId = search.get("run");
  const [stream, setStream] = useState<"app" | "stderr">("app");
  const [level, setLevel] = useState("");
  const [day, setDay] = useState("");
  const tz = data.timezone;
  const query = runId !== null ? { run_id: runId } : { stream, level: stream === "app" ? level : null };
  const effDay = runId === null ? day : "";
  const feed = useLogFeed({
    scope: `${runId ?? ""}|${stream}|${level}|${effDay}`,
    load: (before, signal) => workersApi.logs(w.worker_id, { ...query, day: effDay, cursor: before }, signal),
    streamUrl: (cursor) => workersApi.logsStreamUrl(w.worker_id, { ...query, cursor }),
    day: effDay,
    dayOf: (ms) => zonedDay(ms, tz),
    errorText: workerErrorText,
    initialFollowing: !w.archived,
  });

  return (
    <LogView
      title="服务日志"
      testId="worker-log-lines"
      stream={stream}
      onStreamChange={setStream}
      level={level}
      onLevelChange={setLevel}
      day={effDay}
      onDayChange={setDay}
      availableDays={feed.availableDays}
      dayTitle={stream === "stderr" ? "stderr 没有时间戳，整个文件按最后写入的日期归类" : "按网关时区的日期筛选"}
      pastDay={feed.pastDay}
      following={feed.following}
      onToggleFollow={feed.toggleFollow}
      onPauseFollow={feed.pauseFollow}
      onReload={feed.reload}
      state={feed.state}
      error={feed.error}
      formatLine={(item) => (stream === "stderr" && runId === null ? String(item.msg ?? "") : workerLogLine(item, tz))}
      onLoadOlder={feed.loadOlder}
      emptyText={feed.page === null && feed.error === null ? "正在加载…" : runId ? "这次运行没有日志" : "暂无日志记录"}
      filters={
        runId !== null && (
          <>
            <Tag tone="accent">{`只看运行 ${runId.slice(0, 8)}`}</Tag>
            <Button size="sm" onClick={() => setSearch({ tab: "logs" }, { replace: true })}>
              查看全部日志
            </Button>
          </>
        )
      }
      notices={
        feed.page?.pruned && (
          <div className="banner banner-warn">该次运行期间的日志已被清理（超过保留的分段数），下面可能不完整或为空。</div>
        )
      }
    />
  );
}
