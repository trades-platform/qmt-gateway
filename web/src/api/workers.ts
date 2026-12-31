/* 后台服务接口：类型与请求。字段含义见 doc/background-workers.md §11。 */

import { request } from "./client";
import { newRequestId, type LogItemView, type StrategyEntrySchema } from "./strategies";

export type WorkerState = "STOPPED" | "STARTING" | "RUNNING" | "UNHEALTHY" | "STOPPING" | "BACKOFF" | "FAILED";
export type RunState =
  | "QUEUED"
  | "RUNNING"
  | "CANCELLING"
  | "SUCCEEDED"
  | "FAILED"
  | "TIMED_OUT"
  | "CANCELLED"
  | "INTERRUPTED"
  | "SKIPPED";
export type RuleDays = "all" | "trading" | "closed";

interface RuleDates {
  days: RuleDays;
  weekdays: number[];
  month_days: number[];
}
export type TimesRule = RuleDates & { kind: "times"; times: string[] };
export type EveryRule = RuleDates & { kind: "every"; every_s: number; windows: [string, string][] };
/** 交易日日终对账后，没有时刻与日期条件 */
export type EodRule = { kind: "eod" };
export type TriggerRule = TimesRule | EveryRule | EodRule;

export interface TaskSettings {
  triggers: TriggerRule[];
  timeout_s: number;
  start_deadline_s: number;
  max_attempts: number;
  retry_interval_s: number;
  params: Record<string, unknown>;
}

export interface WorkerRunView {
  run_id: string;
  worker_id: string;
  task: string;
  source: "TIMES" | "EVERY" | "EVENT" | "MANUAL";
  state: RunState;
  reason: string | null;
  slot_us: number | null;
  last_slot_us: number | null;
  skip_count: number;
  attempt: number;
  catch_up: boolean;
  not_before_us: number;
  deadline_us: number;
  queued_us: number;
  started_us: number | null;
  finished_us: number | null;
  actor: string;
  /** `failed_accounts`：日终对账后触发时，没有对账成功的账户 */
  result: { summary?: string; error?: string; data?: unknown; data_dropped?: boolean; failed_accounts?: string[] } | null;
  progress?: { message: string; current: number | null; total: number | null } | null;
  /** 取消已发出 10 秒仍未结束，只能重启服务 */
  cancel_unanswered?: boolean;
  waits_for?: string | null;
  blocked_by?: string[];
}

export interface WorkerTaskView {
  task: string;
  title: string;
  enabled: boolean;
  /** 服务代码中已没有该任务 */
  missing: boolean;
  version: number;
  settings: TaskSettings;
  rule_texts: string[];
  next_fire_us: number | null;
  next_confirmed: boolean;
  waiting_calendar_until_us: number | null;
  active: WorkerRunView | null;
  queued: WorkerRunView | null;
  last: WorkerRunView | null;
}

export interface WorkerView {
  worker_id: string;
  display_name: string | null;
  archived: boolean;
  desired: "running" | "stopped";
  state: WorkerState;
  reason: string | null;
  detail: string | null;
  proc_id: string | null;
  pid: number | null;
  /** 服务进程自身的常驻内存，随心跳更新；没有进程或读不到时为 null */
  rss_bytes: number | null;
  started_us: number | null;
  ready_us: number | null;
  restart_in_s: number | null;
  crashes: number;
  bad_messages: number;
  max_parallel: number | null;
  entry: string;
  params: Record<string, unknown>;
  env_passthrough: string[];
  /** 参数中声明的只读访问范围；null 表示不访问网关数据 */
  gateway_access: { accounts: string[]; allow_download: boolean } | null;
  current_rev: number;
  effective_rev: number | null;
  unapplied_changes: boolean;
  sched_paused: boolean;
  tasks: WorkerTaskView[];
}

export interface WorkersResp {
  available: boolean;
  unavailable_reason: string | null;
  restore_pending: boolean;
  now_us: number;
  timezone: string;
  calendar: { day: string; trading_day: boolean | null; closed_days_missing: boolean };
  items: WorkerView[];
}

export type ParamsOwner = Pick<StrategyEntrySchema, "params_schema" | "secret_ref_fields">;

export interface WorkerEntry extends ParamsOwner {
  title: string;
  doc: string;
  max_parallel: number;
  tasks: (ParamsOwner & { name: string; title: string; doc: string })[];
}

export interface WorkerEntriesResp {
  entries: Record<string, WorkerEntry>;
  /** 无法加载的文件：模块名 → 原因 */
  errors: Record<string, string>;
  env_allowlist: string[];
}

export interface SchedulePreview {
  summaries: string[];
  day: string | null;
  day_count: number;
  upcoming: { slot_us: number; source: "TIMES" | "EVERY"; confirmed: boolean }[];
  warnings: string[];
}

export interface WorkerProcView {
  proc_id: string;
  rev: number;
  pid: number | null;
  start_reason: "user" | "boot" | "recover";
  actor: string;
  started_us: number;
  ready_us: number | null;
  exited_us: number | null;
  exit_code: number | null;
  exit_reason: string | null;
}

export interface HistoryPage<T> {
  items: T[];
  next_before: number | null;
}

export interface WorkerLogsPage {
  items: LogItemView[];
  next_cursor: string | null;
  prev_cursor: string | null;
  has_more: boolean;
  truncated: boolean;
  available_days: string[];
  /** 只在查看某次运行时返回：该时段的日志已被轮转删除 */
  pruned?: boolean;
}

export interface WorkerLogsQuery {
  stream?: "app" | "stderr";
  level?: string | null;
  day?: string | null;
  run_id?: string | null;
  cursor?: string | null;
}

type Query = Record<string, string | number | null | undefined>;

function withQuery(path: string, query: Query): string {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(query)) if (v !== null && v !== undefined && v !== "") qs.set(k, String(v));
  const text = qs.toString();
  return text ? `${path}?${text}` : path;
}

const at = (workerId: string, rest = ""): string => `/workers/${encodeURIComponent(workerId)}${rest}`;

const get = <T>(path: string, signal?: AbortSignal): Promise<T> =>
  request<T>("GET", path, undefined, signal).then((r) => r.data);

/** 每次点击一个新的请求标识：重复送达不会重复执行。 */
const write = <T>(method: "POST" | "PUT", path: string, body: object = {}): Promise<T> =>
  request<T>(method, path, { ...body, request_id: newRequestId("worker") }).then((r) => r.data);

export const workersApi = {
  list: (signal?: AbortSignal) => get<WorkersResp>("/workers", signal),
  entries: () => get<WorkerEntriesResp>("/worker-entries"),
  preview: (body: { triggers: TriggerRule[]; timeout_s: number | null }, signal?: AbortSignal) =>
    request<SchedulePreview>("POST", "/worker-schedule/preview", body, signal).then((r) => r.data),

  create: (body: {
    worker_id: string;
    display_name: string | null;
    entry: string;
    params: Record<string, unknown>;
    env_passthrough: string[];
  }) => write<WorkerView>("POST", "/workers", body),
  action: (workerId: string, action: "start" | "archive" | "pause" | "resume") =>
    write<WorkerView>("POST", at(workerId, `/${action}`)),
  /** `procId` 为用户所见的进程；进程已更换时返回 409 */
  processAction: (workerId: string, action: "stop" | "restart" | "kill", procId: string | null) =>
    write<WorkerView>("POST", at(workerId, `/${action}`), { expected_proc_id: procId }),
  saveParams: (
    workerId: string,
    body: { base_rev: number; params: Record<string, unknown>; env_passthrough: string[] },
  ) => write<WorkerView>("PUT", at(workerId, "/params"), body),
  saveTask: (
    workerId: string,
    task: string,
    body: { base_version: number; enabled?: boolean; settings?: TaskSettings },
  ) => write<WorkerTaskView>("PUT", at(workerId, `/tasks/${encodeURIComponent(task)}`), body),
  runNow: (workerId: string, task: string) =>
    write<WorkerRunView>("POST", at(workerId, `/tasks/${encodeURIComponent(task)}/run`)),
  cancelRun: (workerId: string, runId: string) =>
    write<WorkerRunView>("POST", at(workerId, `/runs/${encodeURIComponent(runId)}/cancel`)),

  runs: (workerId: string, query: { task?: string; state?: string; day?: string; before?: number | null }, signal?: AbortSignal) =>
    get<HistoryPage<WorkerRunView>>(withQuery(at(workerId, "/runs"), query), signal),
  procs: (workerId: string, query: { before?: number | null }, signal?: AbortSignal) =>
    get<HistoryPage<WorkerProcView>>(withQuery(at(workerId, "/procs"), query), signal),
  logs: (workerId: string, query: WorkerLogsQuery, signal?: AbortSignal) =>
    get<WorkerLogsPage>(withQuery(at(workerId, "/logs"), { direction: "backward", limit: 200, ...query }), signal),
  logsStreamUrl: (workerId: string, query: Omit<WorkerLogsQuery, "day">): string =>
    `/api/v1${withQuery(at(workerId, "/logs/stream"), { ...query })}`,
};
