/* 运行历史与进程启停历史。 */

import { useState, type ReactNode } from "react";
import { Link } from "react-router-dom";

import { workersApi } from "../../api/workers";
import { Button } from "../../ui/Button";
import { Select } from "../../ui/Select";
import { Tag } from "../../ui/Tag";

import { RunOutcome } from "./parts";
import { durationText, exitReasonText, RUN_STATE_OPTIONS, sourceText, startReasonText, timeText } from "./texts";
import { useHistory, type History } from "./useHistory";
import { taskTitle, useWorkers, workerPath } from "./workersContext";
import type { WorkerTabProps } from "./WorkerDetailPage";

function HistoryTable({
  history,
  columns,
  empty,
  children,
}: {
  history: History<unknown>;
  columns: readonly string[];
  empty: string;
  children: ReactNode;
}): ReactNode {
  return (
    <>
      {history.error && <div className="banner banner-danger">{history.error}</div>}
      <div className="wk-scroll">
        <table className="b10-table wk-history">
          <thead>
            <tr>
              {columns.map((c) => (
                <th key={c}>{c}</th>
              ))}
            </tr>
          </thead>
          <tbody>
            {children}
            {!history.items?.length && (
              <tr>
                <td colSpan={columns.length} className="muted">
                  {history.items ? empty : history.error ? "--" : "正在加载…"}
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
      {history.loadMore && (
        <div className="sd-pad">
          <Button size="sm" onClick={history.loadMore}>
            加载更早的记录
          </Button>
        </div>
      )}
    </>
  );
}

export function RunsTab({ w, data }: WorkerTabProps): ReactNode {
  const { confirm } = useWorkers();
  const [task, setTask] = useState("");
  const [state, setState] = useState("");
  const [day, setDay] = useState("");
  const { timezone: tz } = data;
  // 任一运行开始、结束或进入等待时，这些值会变
  const version = JSON.stringify(w.tasks.map((t) => [t.active?.run_id, t.active?.state, t.queued?.run_id, t.last?.run_id, t.next_fire_us]));
  const history = useHistory(
    (before, signal) => workersApi.runs(w.worker_id, { task, state, day: day.replaceAll("-", ""), before }, signal),
    (r) => r.run_id,
    `${task}|${state}|${day}`,
    version,
  );
  return (
    <div className="panel">
      <div className="b10-actions sd-pad">
        <Select
          ariaLabel="按任务筛选"
          options={[{ value: "", label: "全部任务" }, ...w.tasks.map((t) => ({ value: t.task, label: t.title }))]}
          value={task}
          onChange={setTask}
        />
        <Select
          ariaLabel="按状态筛选"
          options={[{ value: "", label: "全部状态" }, ...RUN_STATE_OPTIONS]}
          value={state}
          onChange={setState}
        />
        <input type="date" aria-label="按日期筛选" value={day} onChange={(e) => setDay(e.target.value)} />
        {day && (
          <Button size="sm" variant="ghost" onClick={() => setDay("")}>
            全部日期
          </Button>
        )}
      </div>
      <HistoryTable
        history={history}
        columns={["计划时刻", "任务", "结果", "开始", "用时", "操作"]}
        empty="没有符合条件的运行记录"
      >
        {history.items?.map((r) => (
          <tr key={r.run_id}>
            <td>
              <div className="mono">{timeText(r.slot_us ?? r.queued_us, tz)}</div>
              {r.last_slot_us !== null && r.last_slot_us !== r.slot_us && (
                <div className="muted mono">至 {timeText(r.last_slot_us, tz)}</div>
              )}
              <span className="muted">
                {[sourceText(r), r.catch_up && "补跑", r.attempt > 1 && `第 ${r.attempt} 次尝试`].filter(Boolean).join("，")}
              </span>
            </td>
            <td>{taskTitle(w, r.task)}</td>
            <td>
              <RunOutcome run={r} />
            </td>
            <td className="mono">{timeText(r.started_us, tz)}</td>
            <td>{r.started_us !== null && r.finished_us !== null ? durationText(r.finished_us - r.started_us) : "--"}</td>
            <td>
              <div className="b10-actions">
                {r.started_us !== null && (
                  <Link className="btn btn-sm" to={workerPath(w.worker_id, { tab: "logs", run: r.run_id })}>
                    日志
                  </Link>
                )}
                {(r.state === "QUEUED" || r.state === "RUNNING") && (
                  <Button size="sm" onClick={() => confirm(w, { type: "cancel", task: r.task, runId: r.run_id })}>
                    取消本次
                  </Button>
                )}
              </div>
            </td>
          </tr>
        ))}
      </HistoryTable>
    </div>
  );
}

export function ProcsTab({ w, data }: WorkerTabProps): ReactNode {
  const { timezone: tz, now_us: now } = data;
  const history = useHistory(
    (before, signal) => workersApi.procs(w.worker_id, { before }, signal),
    (p) => p.proc_id,
    "",
    `${w.proc_id}|${w.state}`,
  );
  return (
    <div className="panel">
      <HistoryTable
        history={history}
        columns={["启动", "启动原因", "参数版本", "PID", "结束", "运行时长", "结束原因"]}
        empty="还没有启动过"
      >
        {history.items?.map((p) => (
          <tr key={p.proc_id}>
            <td className="mono">{timeText(p.started_us, tz)}</td>
            <td>
              {startReasonText(p)}
              {p.start_reason === "user" && <div className="muted">{p.actor}</div>}
            </td>
            <td>{p.rev}</td>
            <td className="mono">{p.pid ?? "--"}</td>
            <td className="mono">{timeText(p.exited_us, tz)}</td>
            <td>{durationText((p.exited_us ?? now) - p.started_us)}</td>
            <td>
              <span className="wk-text">{exitReasonText(p)}</span>{" "}
              {p.exit_code !== null && p.exit_code !== 0 && <Tag>退出码 {p.exit_code}</Tag>}
            </td>
          </tr>
        ))}
      </HistoryTable>
    </div>
  );
}
