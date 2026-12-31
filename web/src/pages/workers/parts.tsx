/* 列表页与详情页共用的小块：全局提示、状态、进程操作按钮、运行结果。 */

import type { ReactNode } from "react";

import type { WorkerRunView, WorkerTaskView, WorkerView } from "../../api/workers";
import { fmtDate8 } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Tag } from "../../ui/Tag";

import { runReasonText, runStateOf, timeText, workerStatus } from "./texts";
import { useWorkers, workerControls } from "./workersContext";

export function Notices(): ReactNode {
  const { data, pollError, actionError, blocked } = useWorkers();
  return (
    <>
      {pollError && (
        <div className="banner banner-danger" role="alert">
          刷新失败{data && "，下面是之前的内容"}：{pollError}
        </div>
      )}
      {actionError && (
        <div className="banner banner-danger" role="alert">
          {actionError}
        </div>
      )}
      {blocked && <div className="banner banner-warn">{blocked}</div>}
      {data?.calendar.closed_days_missing && (
        <div className="banner banner-warn">
          {data.calendar.day.slice(0, 4)} 年没有配置休市日，节假日将无法识别为休市，依赖交易日历的任务当天不会执行。请在
          gateway.yaml 的 <code className="mono">calendar.closed_days</code> 中写入当年的休市日并重启网关。
        </div>
      )}
    </>
  );
}

export function CalendarTag(): ReactNode {
  const { data } = useWorkers();
  if (!data) return null;
  const { day, trading_day: open } = data.calendar;
  return (
    <Tag tone={open === null ? "warn" : "default"}>
      {fmtDate8(day)} {open === null ? "是否开市未知" : open ? "交易日" : "休市"}
    </Tag>
  );
}

export function WorkerStatus({ w }: { w: WorkerView }): ReactNode {
  const status = workerStatus(w);
  return (
    <>
      <span className={`b10-status b10-status-${status.tone}`}>{status.label}</span>
      {!w.archived && w.sched_paused && <Tag tone="warn">定时已暂停</Tag>}
      {!w.archived && w.unapplied_changes && (
        <Tag tone="warn" title={`生效版本 ${w.effective_rev}，最新版本 ${w.current_rev}`}>
          {w.proc_id === null ? "参数修改将在启动后生效" : "参数修改待重启生效"}
        </Tag>
      )}
      {status.detail && <div className="b10-hint b10-status-detail">{status.detail}</div>}
    </>
  );
}

export function ProcessActions({ w, all = false }: { w: WorkerView; all?: boolean }): ReactNode {
  const { blocked, busy, start, confirm } = useWorkers();
  const can = workerControls(w);
  return (
    <>
      {can.start && (
        <Button size="sm" variant="primary" disabled={busy || blocked !== null} onClick={() => start(w)}>
          启动
        </Button>
      )}
      {can.stop && (
        <Button size="sm" variant="danger" disabled={busy} onClick={() => confirm(w, { type: "stop" })}>
          停止服务
        </Button>
      )}
      {all && can.restart && (
        <Button size="sm" disabled={busy || blocked !== null} onClick={() => confirm(w, { type: "restart" })}>
          重启
        </Button>
      )}
      {can.kill && (
        <Button size="sm" variant="danger" disabled={busy} onClick={() => confirm(w, { type: "kill" })}>
          强制终止
        </Button>
      )}
      {all && can.archive && (
        <Button size="sm" disabled={busy} onClick={() => confirm(w, { type: "archive" })}>
          归档
        </Button>
      )}
    </>
  );
}

/** 状态、原因与结果摘要；内容都来自服务，只按纯文本显示。 */
export function RunOutcome({ run }: { run: WorkerRunView }): ReactNode {
  const state = runStateOf(run.state);
  const text = [run.reason && runReasonText(run.reason), run.result?.error, run.result?.summary].filter(Boolean).join("；");
  return (
    <>
      <Tag tone={state.tone}>{state.label}</Tag>
      {run.skip_count > 1 && <span className="muted"> 连续 {run.skip_count} 次</span>}
      {text && <div className="b10-hint wk-text">{text}</div>}
      {run.result?.failed_accounts && (
        <div className="b10-hint warn">日终对账未成功的账户：{run.result.failed_accounts.join("、")}</div>
      )}
      {run.result?.data_dropped && <div className="b10-hint warn">结果数据过大或无法转成 JSON，已丢弃</div>}
    </>
  );
}

/** 下次触发，或为什么不会触发。 */
export function nextText(w: WorkerView, t: WorkerTaskView, tz: string, nowUs: number): string {
  if (w.archived) return "服务已归档";
  if (t.missing) return "服务代码中已没有该任务";
  if (!t.enabled) return "已停用，不会自动执行";
  if (w.sched_paused) return "定时已暂停";
  if (w.desired === "stopped") return "服务已停止";
  if (t.waiting_calendar_until_us !== null) {
    return `正在等待交易日历确认 ${timeText(t.next_fire_us, tz, nowUs)}，最晚到 ${timeText(t.waiting_calendar_until_us, tz, nowUs)}`;
  }
  if (t.next_fire_us === null) return "没有触发规则，只能手动运行";
  return `${timeText(t.next_fire_us, tz, nowUs)}${t.next_confirmed ? "" : "（待确认是否开市）"}`;
}
