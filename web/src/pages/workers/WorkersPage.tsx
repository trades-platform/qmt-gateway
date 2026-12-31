/* 后台服务列表。 */

import { useState, type MouseEvent, type ReactNode } from "react";
import { Link, useNavigate } from "react-router-dom";

import type { WorkersResp, WorkerView } from "../../api/workers";
import { Button } from "../../ui/Button";

import { CalendarTag, nextText, Notices, ProcessActions, RunOutcome, WorkerStatus } from "./parts";
import { accessText, durationText, memoryText, timeText } from "./texts";
import { activeTasks, useWorkers, workerName, workerPath } from "./workersContext";

function WorkerRow({ w, data }: { w: WorkerView; data: WorkersResp }): ReactNode {
  const navigate = useNavigate();
  const { now_us: now, timezone: tz } = data;
  const active = activeTasks(w);
  const next = w.tasks
    .filter((t) => t.next_fire_us !== null)
    .sort((a, b) => a.next_fire_us! - b.next_fire_us!)[0];
  const last = w.tasks
    .flatMap((t) => (t.last ? [{ title: t.title, run: t.last }] : []))
    .sort((a, b) => (b.run.finished_us ?? 0) - (a.run.finished_us ?? 0))[0];

  function open(e: MouseEvent): void {
    if ((e.target as Element).closest("a, button") || window.getSelection()?.toString()) return;
    navigate(workerPath(w.worker_id));
  }

  return (
    <tr className="b10-row-link" onClick={open}>
      <td data-label="服务">
        <div>
          <Link to={workerPath(w.worker_id)}>
            <strong>{workerName(w)}</strong>
          </Link>
          {w.display_name && <div className="muted mono">{w.worker_id}</div>}
          <div className="muted">{accessText(w)}</div>
        </div>
      </td>
      <td data-label="状态">
        <div className="b10-actions">
          <WorkerStatus w={w} />
        </div>
      </td>
      <td data-label="运行时长 / 内存">
        <div>
          {w.started_us !== null ? durationText(now - w.started_us) : "--"}
          {w.pid !== null && <div className="muted mono">PID {w.pid}</div>}
          {w.rss_bytes !== null && <div className="muted">内存 {memoryText(w.rss_bytes)}</div>}
        </div>
      </td>
      <td data-label="正在执行 / 下一个">
        <div>
          {active.map((t) => (
            <div key={t.task}>
              正在执行「{t.title}」
              {t.active!.started_us !== null && (
                <span className="muted"> {durationText(now - t.active!.started_us)}</span>
              )}
            </div>
          ))}
          {next ? (
            <div>
              「{next.title}」<span className="muted">{nextText(w, next, tz, now)}</span>
            </div>
          ) : (
            active.length === 0 && <span className="muted">--</span>
          )}
        </div>
      </td>
      <td data-label="最近结果">
        <div>
          {last ? (
            <>
              「{last.title}」<span className="muted">{timeText(last.run.finished_us, tz, now)}</span>{" "}
              <RunOutcome run={last.run} />
            </>
          ) : (
            <span className="muted">还没有运行过</span>
          )}
        </div>
      </td>
      <td data-label="操作">
        <div className="b10-actions">
          <ProcessActions w={w} />
          <Link to={workerPath(w.worker_id)} className="btn btn-sm">
            详情
          </Link>
        </div>
      </td>
    </tr>
  );
}

export function WorkersPage(): ReactNode {
  const { data, pollError, blocked, openCreate, refresh } = useWorkers();
  const [showArchived, setShowArchived] = useState(false);
  const archived = data?.items.filter((w) => w.archived).length ?? 0;
  const items = data?.items.filter((w) => showArchived || !w.archived) ?? [];

  return (
    <div className="b10-page">
      <div className="b10-toolbar">
        <h2 className="b10-title">后台服务</h2>
        <CalendarTag />
        <span className="spacer" />
        {archived > 0 && (
          <label className="b10-check">
            <input type="checkbox" checked={showArchived} onChange={(e) => setShowArchived(e.target.checked)} />
            <span>显示已归档 ({archived})</span>
          </label>
        )}
        <Button size="sm" variant="primary" disabled={blocked !== null} onClick={openCreate}>
          + 新建服务
        </Button>
        <Button size="sm" onClick={refresh}>
          刷新
        </Button>
      </div>
      <Notices />
      {data && items.length === 0 ? (
        <div className="panel wk-empty">
          <strong>{archived > 0 ? "没有使用中的后台服务" : "还没有后台服务"}</strong>
          <div className="muted">
            后台服务用来定时做数据同步、报表、备份这类不交易的工作。代码放在仓库的 <code className="mono">workers/</code>{" "}
            目录，在这里新建后即可启动并设置执行时间。
          </div>
          <Button variant="primary" disabled={blocked !== null} onClick={openCreate}>
            + 新建服务
          </Button>
        </div>
      ) : (
        <div className="panel">
          <table className="b10-table wk-cards">
            <thead>
              <tr>
                <th>服务</th>
                <th>状态</th>
                <th>运行时长 / 内存</th>
                <th>正在执行 / 下一个</th>
                <th>最近结果</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              {data ? (
                items.map((w) => <WorkerRow key={w.worker_id} w={w} data={data} />)
              ) : (
                <tr>
                  <td colSpan={6} className="muted">
                    {pollError ? "暂时无法取得服务列表" : "正在加载…"}
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
