/* 列表页与详情页共用的数据、操作与弹窗，由 WorkersLayout 提供。 */

import { createContext, useContext } from "react";

import type { WorkerEntriesResp, WorkersResp, WorkerTaskView, WorkerView } from "../../api/workers";

export type ConfirmAction =
  | { type: "stop" | "restart" | "kill" | "archive" | "pause" }
  | { type: "disable"; task: string }
  | { type: "cancel"; task: string; runId: string };

export interface WorkerEntriesState {
  data: WorkerEntriesResp | null;
  loading: boolean;
  error: string | null;
}

export interface WorkersState {
  data: WorkersResp | null;
  /** 最近一次刷新失败的原因；成功后自动消失 */
  pollError: string | null;
  actionError: string | null;
  /** 现在不能启动、修改服务的原因 */
  blocked: string | null;
  busy: boolean;
  entries: WorkerEntriesState;
  /** 每次读取都会在网关启动一个子进程，因此只在需要时调用 */
  loadEntries: (force?: boolean) => void;
  refresh: () => void;
  start: (w: WorkerView) => void;
  resume: (w: WorkerView) => void;
  enableTask: (w: WorkerView, t: WorkerTaskView) => void;
  runNow: (w: WorkerView, t: WorkerTaskView) => void;
  confirm: (w: WorkerView, action: ConfirmAction) => void;
  editTask: (w: WorkerView, t: WorkerTaskView) => void;
  openCreate: () => void;
}

export const WorkersContext = createContext<WorkersState | null>(null);

export function useWorkers(): WorkersState {
  const ctx = useContext(WorkersContext);
  if (!ctx) throw new Error("useWorkers 必须在 WorkersLayout 内使用");
  return ctx;
}

export const workerPath = (workerId: string, query?: Record<string, string>): string =>
  `/workers/${encodeURIComponent(workerId)}${query ? `?${new URLSearchParams(query).toString()}` : ""}`;

export const workerName = (w: WorkerView): string => w.display_name?.trim() || w.worker_id;
export const activeTasks = (w: WorkerView): WorkerTaskView[] => w.tasks.filter((t) => t.active !== null);
export const taskTitle = (w: WorkerView, task: string): string => w.tasks.find((t) => t.task === task)?.title ?? task;

/** 各状态下可用的进程操作，见 doc/background-workers.md §6。 */
export function workerControls(w: WorkerView): Record<"start" | "stop" | "restart" | "kill" | "archive", boolean> {
  const live = !w.archived;
  const up = w.state === "STARTING" || w.state === "RUNNING" || w.state === "UNHEALTHY";
  return {
    start: live && (w.state === "STOPPED" || w.state === "BACKOFF" || w.state === "FAILED"),
    // 停止中也可以点：取消随后的重启
    stop: live && w.desired === "running" && w.state !== "STOPPED",
    restart: live && up,
    kill: live && w.state === "STOPPING",
    archive: live && w.state === "STOPPED" && w.desired === "stopped",
  };
}
