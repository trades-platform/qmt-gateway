/* 任务：规则、下次触发、正在执行与等待的运行，以及对单个任务的操作。 */

import type { ReactNode } from "react";
import { Link } from "react-router-dom";

import type { WorkerRunView, WorkerTaskView } from "../../api/workers";
import { Button } from "../../ui/Button";
import { Tag } from "../../ui/Tag";

import { nextText, RunOutcome } from "./parts";
import { durationText, runReasonText, runStateOf, sourceText, timeText } from "./texts";
import { useWorkers, taskTitle, workerPath } from "./workersContext";
import type { WorkerTabProps } from "./WorkerDetailPage";

function Progress({ run }: { run: WorkerRunView }): ReactNode {
  const p = run.progress;
  if (!p) return null;
  const share = p.current !== null && p.total ? Math.min(1, p.current / p.total) : null;
  return (
    <div className="wk-text">
      {p.message}
      {p.current !== null && (
        <span className="muted mono">
          {" "}
          {p.current}
          {p.total !== null && `/${p.total}`}
        </span>
      )}
      {share !== null && <progress className="wk-progress" value={share} aria-label="进度" />}
    </div>
  );
}

function TaskCard({ w, data, t }: WorkerTabProps & { t: WorkerTaskView }): ReactNode {
  const { busy, blocked, runNow, enableTask, confirm, editTask } = useWorkers();
  const { timezone: tz, now_us: now } = data;
  const { active, queued, last } = t;
  const cancel = (run: WorkerRunView): ReactNode => (
    <Button size="sm" disabled={busy} onClick={() => confirm(w, { type: "cancel", task: t.task, runId: run.run_id })}>
      取消本次
    </Button>
  );
  const logs = (run: WorkerRunView): ReactNode => (
    <Link className="btn btn-sm" to={workerPath(w.worker_id, { tab: "logs", run: run.run_id })}>
      日志
    </Link>
  );
  return (
    <section className="panel wk-task" aria-label={`任务 ${t.title}`}>
      <div className="b10-actions wk-task-head">
        <strong>{t.title}</strong>
        <span className="muted mono">{t.task}</span>
        {t.missing ? <Tag tone="warn">代码中已移除</Tag> : <Tag tone={t.enabled ? "ok" : "default"}>{t.enabled ? "已启用" : "已停用"}</Tag>}
        <span className="b10-grow" />
        {!w.archived && (
          <>
            <Button
              size="sm"
              variant="primary"
              disabled={busy || blocked !== null || t.missing || w.state !== "RUNNING" || active !== null}
              title={w.state !== "RUNNING" ? "服务运行中才能执行" : active ? "正在执行" : undefined}
              onClick={() => runNow(w, t)}
            >
              立即运行
            </Button>
            <Button size="sm" onClick={() => editTask(w, t)}>
              编辑
            </Button>
            {t.enabled ? (
              <Button size="sm" disabled={busy} onClick={() => confirm(w, { type: "disable", task: t.task })}>
                停用任务
              </Button>
            ) : (
              <Button size="sm" disabled={busy || t.missing} onClick={() => enableTask(w, t)}>
                启用任务
              </Button>
            )}
          </>
        )}
      </div>
      <dl className="wk-facts">
        <dt>规则</dt>
        <dd>
          {t.rule_texts.length === 0 && <span className="muted">无</span>}
          {t.rule_texts.map((r, i) => (
            <div key={i}>{r}</div>
          ))}
        </dd>
        <dt>下次</dt>
        <dd>{nextText(w, t, tz, now)}</dd>
        {active && (
          <>
            <dt>正在执行</dt>
            <dd>
              <div className="b10-actions">
                <Tag tone={runStateOf(active.state).tone}>{runStateOf(active.state).label}</Tag>
                <span>
                  {sourceText(active)}
                  {active.attempt > 1 && `，第 ${active.attempt} 次尝试`}
                  {active.started_us !== null ? `，已执行 ${durationText(now - active.started_us)}` : "，等待服务开始"}
                </span>
                {logs(active)}
                {active.state === "RUNNING" && cancel(active)}
              </div>
              <Progress run={active} />
              {active.cancel_unanswered && (
                <div className="banner banner-warn wk-alert" role="alert">
                  任务没有响应取消，可能无法中途停止。要立即结束它只能重启服务，同服务其他正在执行的任务也会中断。{" "}
                  <Button size="sm" variant="danger" disabled={busy} onClick={() => confirm(w, { type: "restart" })}>
                    重启服务
                  </Button>
                </div>
              )}
            </dd>
          </>
        )}
        {queued && (
          <>
            <dt>等待中</dt>
            <dd>
              <div className="b10-actions">
                <span>
                  {sourceText(queued)}
                  {queued.slot_us !== null && ` ${timeText(queued.slot_us, tz, now)}`}
                  {queued.waits_for === "retry"
                    ? `，${timeText(queued.not_before_us, tz, now)} 重试（第 ${queued.attempt} 次尝试）`
                    : queued.waits_for && `，${runReasonText(queued.waits_for)}`}
                  {(queued.blocked_by?.length ?? 0) > 0 &&
                    `：${queued.blocked_by!.map((name) => `「${taskTitle(w, name)}」`).join("、")}`}
                  ，最晚 {timeText(queued.deadline_us, tz, now)} 开始
                </span>
                {cancel(queued)}
              </div>
            </dd>
          </>
        )}
        <dt>最近一次</dt>
        <dd>
          {last ? (
            <div className="wk-last">
              <span>{timeText(last.finished_us, tz, now)}</span>
              <div className="wk-outcome">
                <RunOutcome run={last} />
              </div>
              {last.started_us !== null && logs(last)}
            </div>
          ) : (
            <span className="muted">还没有运行过</span>
          )}
        </dd>
      </dl>
    </section>
  );
}

export function TasksTab(props: WorkerTabProps): ReactNode {
  const { w } = props;
  return (
    <>
      {w.tasks.length === 0 && <div className="banner">这个服务没有任务，只有常驻循环。</div>}
      {w.tasks.map((t) => (
        <TaskCard key={t.task} {...props} t={t} />
      ))}
      {w.tasks.length > 0 && (
        <details className="b10-section">
          <summary className="b10-section-title">四种停止方式有什么不同</summary>
          <ul className="b10-list">
            <li>取消本次：只结束正在执行或等待的这一次，之后照常触发。</li>
            <li>停用任务：这一个任务不再自动触发，其他任务不受影响。</li>
            <li>暂停定时：全部任务不再自动触发，进程继续运行，仍可手动运行。</li>
            <li>停止服务：结束进程，正在执行的任务会被中断。</li>
          </ul>
        </details>
      )}
    </>
  );
}
