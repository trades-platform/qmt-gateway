/* 单个后台服务：状态与进程操作在顶部，任务、历史、日志与参数分标签。 */

import { useLayoutEffect, useRef, type ReactNode } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";

import type { WorkersResp, WorkerView } from "../../api/workers";
import { Button } from "../../ui/Button";
import { ErrorBoundary } from "../../ui/ErrorBoundary";
import { Spinner } from "../../ui/Spinner";
import { Tabs } from "../../ui/Tabs";

import { ProcsTab, RunsTab } from "./HistoryTabs";
import { ParamsTab } from "./ParamsTab";
import { CalendarTag, Notices, ProcessActions, WorkerStatus } from "./parts";
import { TasksTab } from "./TasksTab";
import { accessText, durationText, memoryText } from "./texts";
import { WorkerLogPanel } from "./WorkerLogPanel";
import { useWorkers, workerName } from "./workersContext";

export interface WorkerTabProps {
  w: WorkerView;
  data: WorkersResp;
}

const TABS: readonly { id: string; label: string; Component: (p: WorkerTabProps) => ReactNode; fill?: boolean }[] = [
  { id: "tasks", label: "任务", Component: TasksTab },
  { id: "runs", label: "运行历史", Component: RunsTab },
  { id: "logs", label: "日志", Component: WorkerLogPanel, fill: true },
  { id: "procs", label: "启停历史", Component: ProcsTab },
  { id: "params", label: "参数", Component: ParamsTab },
];

function WorkerDetail({ w, data }: WorkerTabProps): ReactNode {
  const { busy, confirm, resume } = useWorkers();
  const [search, setSearch] = useSearchParams();
  const access = accessText(w);
  const pageRef = useRef<HTMLDivElement>(null);
  const tab = TABS.find((t) => t.id === search.get("tab")) ?? TABS[0]!;

  // 从列表进入时，外层滚动容器还停在列表的位置
  useLayoutEffect(() => {
    const scroller = pageRef.current?.closest(".app-main");
    if (scroller) scroller.scrollTop = 0;
  }, []);

  return (
    <div className={tab.fill ? "b10-page sd-page sd-page-fill" : "b10-page sd-page"} ref={pageRef}>
      <header className="sd-head">
        <nav aria-label="面包屑" className="sd-crumbs">
          <Link to="/workers">后台服务</Link>
          <span className="muted">/</span>
          <span>{workerName(w)}</span>
        </nav>
        <div className="b10-toolbar">
          <h2 className="b10-title">{workerName(w)}</h2>
          {w.display_name && <span className="muted mono">{w.worker_id}</span>}
          <WorkerStatus w={w} />
          {w.started_us !== null && (
            <span className="muted">
              已运行 {durationText(data.now_us - w.started_us)}
              {w.pid !== null && ` · PID ${w.pid}`}
              {w.rss_bytes !== null && <span title="进程常驻内存"> · {memoryText(w.rss_bytes)}</span>}
            </span>
          )}
          {access && <span className="muted">{access}</span>}
          <CalendarTag />
          <span className="spacer" />
          <ProcessActions w={w} all />
          {!w.archived &&
            (w.sched_paused ? (
              <Button size="sm" disabled={busy} onClick={() => resume(w)}>
                恢复定时
              </Button>
            ) : (
              <Button
                size="sm"
                disabled={busy}
                title="全部任务不再自动触发，进程继续运行"
                onClick={() => confirm(w, { type: "pause" })}
              >
                暂停定时
              </Button>
            ))}
        </div>
        <Tabs items={TABS} active={tab.id} onChange={(id) => setSearch({ tab: id }, { replace: true })} />
      </header>
      <Notices />
      {w.bad_messages > 0 && (
        <div className="banner banner-warn">收到 {w.bad_messages} 条无法识别的消息，请检查服务的 qgw_worker 版本</div>
      )}
      {/* 只挂载当前标签：离开日志页即断开日志流 */}
      <ErrorBoundary key={tab.id} name={tab.label}>
        <tab.Component w={w} data={data} />
      </ErrorBoundary>
    </div>
  );
}

export function WorkerDetailPage(): ReactNode {
  const { workerId = "" } = useParams();
  const { data } = useWorkers();
  const w = data?.items.find((it) => it.worker_id === workerId);
  if (data && w) return <WorkerDetail key={workerId} w={w} data={data} />;
  return (
    <div className="b10-page">
      <nav aria-label="面包屑" className="sd-crumbs">
        <Link to="/workers">后台服务</Link>
        <span className="muted">/</span>
        <span className="mono">{workerId}</span>
      </nav>
      <Notices />
      {data ? (
        <div className="banner banner-warn">
          服务 <code className="mono">{workerId}</code> 不存在 <Link to="/workers">返回列表</Link>
        </div>
      ) : (
        <div className="muted">
          <Spinner /> 加载中…
        </div>
      )}
    </div>
  );
}
