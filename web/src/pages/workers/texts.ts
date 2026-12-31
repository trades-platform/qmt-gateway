/* 状态、原因与错误的中文说明；没有收录的代码原样显示。 */

import { ApiHttpError } from "../../api/client";
import type { LogItemView } from "../../api/strategies";
import type { RunState, WorkerProcView, WorkerRunView, WorkerState, WorkerView } from "../../api/workers";
import type { TagTone } from "../../ui/Tag";

const PROC_STATES: Record<WorkerState, { label: string; tone: string }> = {
  STOPPED: { label: "已停止", tone: "muted" },
  STARTING: { label: "启动中", tone: "accent" },
  RUNNING: { label: "运行中", tone: "ok" },
  UNHEALTHY: { label: "异常", tone: "warn" },
  STOPPING: { label: "停止中", tone: "warn" },
  BACKOFF: { label: "等待重启", tone: "warn" },
  FAILED: { label: "失败，不再自动重启", tone: "danger" },
};

const PROC_REASONS: Record<string, string> = {
  user: "用户启动",
  boot: "网关启动时拉起",
  recover: "自动重启",
  user_stop: "用户停止",
  user_restart: "用户重启",
  gateway_stop: "网关停止",
  gateway_stopped: "网关停止",
  gateway_crashed: "网关异常退出",
  start_timeout: "启动超时",
  start_error: "启动时出错",
  spawn_failed: "进程无法创建",
  config_error: "配置错误，请修正入口、参数或环境变量后启动",
  no_local_northbound: "参数要求访问网关，但网关没有本机北向监听",
  identity_conflict: "连接网关所用的名称与已有策略冲突",
  crash_loop: "短时间内多次异常退出",
  crashed: "进程异常退出",
  exited: "进程自行退出",
  locked: "同一数据目录已有进程在运行",
  unresponsive: "长时间无响应，已强制重启",
  task_stuck: "任务超时后仍不结束，已强制重启",
  stderr_flood: "标准错误文件过大，已重启",
  no_heartbeat: "没有收到心跳",
  loop_blocked: "事件循环被占住",
  self_reported: "服务自报异常",
};

const RUN_REASONS: Record<string, string> = {
  missed: "网关没有运行，错过了该时刻",
  busy: "上次还没有结束",
  already_queued: "已有一次在等待",
  parallel_limit: "同时执行的任务数已满",
  superseded: "被更新的时刻或手动运行取代",
  calendar_unknown: "到截止时间仍不知道当天是否开市",
  service_unavailable: "服务没有就绪",
  service_failed: "服务为失败状态",
  dispatch_timeout: "服务没有在限期内开始",
  not_dispatched: "网关没有在截止时间前派发",
  rule_changed: "触发规则已修改",
  task_disabled: "任务已停用",
  sched_paused: "定时已暂停",
  task_missing: "服务代码中已没有该任务",
  user_cancel: "用户取消",
  cancelled_before_start: "开始前已取消",
  timeout: "执行超时",
  service_stopped: "用户停止了服务",
  service_restarted: "用户重启了服务",
  service_crashed: "服务进程异常退出",
  service_unresponsive: "服务无响应，被网关重启",
  service_task_stuck: "有任务超时后不结束，服务被网关重启",
  service_stderr_flood: "标准错误文件过大，服务被网关重启",
  service_start_timeout: "服务启动超时",
  gateway_stopped: "网关停止",
  gateway_crashed: "网关异常退出",
  restored: "来自恢复的备份，不再执行",
  retry: "等待重试",
};

const UNAVAILABLE: Record<string, string> = {
  disabled_by_config: "配置 worker_runner.enabled 为 false。",
  memory_db: "网关使用内存数据库，无法保存服务与运行记录。",
  store_unavailable: "数据库中的后台服务表无法使用，请查看网关日志。策略与交易不受影响。",
};

const RUN_STATES: Record<RunState, { label: string; tone: TagTone }> = {
  QUEUED: { label: "等待中", tone: "accent" },
  RUNNING: { label: "执行中", tone: "accent" },
  CANCELLING: { label: "正在取消", tone: "warn" },
  SUCCEEDED: { label: "成功", tone: "ok" },
  FAILED: { label: "失败", tone: "danger" },
  TIMED_OUT: { label: "超时", tone: "danger" },
  CANCELLED: { label: "已取消", tone: "default" },
  INTERRUPTED: { label: "被中断", tone: "warn" },
  SKIPPED: { label: "已跳过", tone: "default" },
};

export const RUN_STATE_OPTIONS = Object.entries(RUN_STATES).map(([value, { label }]) => ({ value, label }));

const SOURCES: Record<WorkerRunView["source"], string> = {
  TIMES: "定点",
  EVERY: "周期",
  EVENT: "日终对账后",
  MANUAL: "手动",
};

export const runStateOf = (state: RunState): { label: string; tone: TagTone } =>
  RUN_STATES[state] ?? { label: state, tone: "unknown" };
export const sourceText = (run: WorkerRunView): string => SOURCES[run.source] ?? run.source;
export const runReasonText = (reason: string): string => RUN_REASONS[reason] ?? reason;
export const unavailableText = (reason: string): string => UNAVAILABLE[reason] ?? reason;

export function workerStatus(w: WorkerView): { label: string; tone: string; detail: string | null } {
  if (w.archived) return { label: "已归档", tone: "muted", detail: null };
  const { label, tone } = PROC_STATES[w.state] ?? { label: w.state, tone: "unknown" };
  // 正常状态下的原因（谁启动、谁停止）不需要占用列表
  const quiet = w.reason === null || w.state === "RUNNING" || w.state === "STARTING" || w.state === "STOPPED";
  const parts = quiet ? [] : [PROC_REASONS[w.reason!] ?? w.reason!, w.detail];
  if (w.state === "BACKOFF" && w.restart_in_s !== null) parts.unshift(`${Math.ceil(w.restart_in_s)} 秒后重启`);
  return { label, tone, detail: parts.filter(Boolean).join("：") || null };
}

export function accessText({ gateway_access: a }: WorkerView): string {
  if (a === null) return "不访问网关数据";
  return `只读访问 ${a.accounts.join("、")}，${a.allow_download ? "可" : "不可"}下载历史数据`;
}

export const memoryText = (bytes: number): string => `${(bytes / 1024 / 1024).toFixed(1)} MB`;

/** `exit_reason` 为「原因: 细节」。 */
export function exitReasonText(proc: WorkerProcView): string {
  if (proc.exited_us === null) return "仍在运行";
  if (!proc.exit_reason) return "--";
  const cut = proc.exit_reason.indexOf(": ");
  const code = cut < 0 ? proc.exit_reason : proc.exit_reason.slice(0, cut);
  const text = PROC_REASONS[code] ?? code;
  return cut < 0 ? text : `${text}：${proc.exit_reason.slice(cut + 2)}`;
}
export const startReasonText = (proc: WorkerProcView): string => PROC_REASONS[proc.start_reason] ?? proc.start_reason;

// ---------------------------------------------------------------- 错误

const CONFLICTS: Record<string, string> = {
  stale_rev: "内容已被他人修改，请重新加载后再保存。",
  stale_proc: "服务进程已经更换（例如刚自动重启过），请确认当前状态后重试。",
  already_active: "服务已在运行或正在停止，请等待当前操作完成。",
  not_running: "服务没有在运行，请使用启动。",
  not_stopping: "服务不在停止过程中。",
  not_stopped: "请先停止服务再归档。",
  archived: "服务已归档，不能再操作。",
  exists: "服务标识已被使用（包括已归档的服务，不区分大小写）。",
  too_many_workers: "后台服务数量已达上限，请先归档不用的服务。",
  service_not_running: "服务没有运行，不能立即执行任务。",
  task_missing: "服务代码中已没有该任务。",
  busy: "该任务还在执行，请等待结束或先取消。",
  already_queued: "该任务已在等待执行。",
  run_ended: "该次运行已经结束。",
  request_id_reused: "请求标识重复，请重试。",
  shutting_down: "网关正在停止。",
  restore_pending: "网关处于恢复锁定，请先在「备份恢复清单」中解锁。",
  safe_mode: "网关处于 SAFE_MODE，暂不能启动或修改。",
  store_failed: "运行记录暂时无法写入数据库，请稍后重试。",
  check_timeout: "服务代码加载超时，请检查导入时是否有耗时操作。",
  sse_sid_limit: "每个服务最多同时打开 2 个实时日志，请关闭其他日志页面后重新开启跟随。",
  sse_global_limit: "同时打开的实时日志太多（最多 4 个），请关闭其他日志页面后重新开启跟随。",
};

export function errorReason(err: unknown): string | null {
  const data = err instanceof ApiHttpError ? (err.data as { reason?: unknown } | null) : null;
  return typeof data?.reason === "string" ? data.reason : null;
}

const RULE_MESSAGES: readonly [RegExp, string][] = [
  [/expected a time as HH:MM/, "时刻应写成 HH:MM，从 00:00 到 23:59"],
  [/needs 1 to (\d+) times/, "请填写 1～$1 个时刻"],
  [/must be (\d+) to (\d+) seconds/, "间隔须为 $1～$2 秒"],
  [/must start before it ends/, "开始须早于结束，且不能跨过零点"],
  [/windows must not overlap or touch/, "时段不能重叠，也不能首尾相接"],
  [/never fires within the next \d+ days/, "这条规则永远不会触发，请检查日期条件（例如仅交易日却只选了周六）"],
  [/at most (\d+) (?:windows|rules)/, "最多 $1 条"],
  [/must be (\d+) to (\d+)$/, "须为 $1～$2"],
];
const FIELD_NAMES: Record<string, string> = {
  times: "时刻",
  windows: "时段",
  every_s: "间隔",
  timeout_s: "执行超时",
  start_deadline_s: "启动截止时间",
  max_attempts: "总尝试次数",
  retry_interval_s: "重试间隔",
  worker_id: "服务标识",
  entry: "服务入口",
  env_passthrough: "环境变量",
};

function invalidText(field: string, message: string): string {
  const rule = /^triggers\[(\d+)\](?:\.(\w+)(?:\[(\d+)\])?)?/.exec(field);
  const name = rule ? rule[2] : field;
  const where = [
    rule && `第 ${Number(rule[1]) + 1} 条规则`,
    name && (FIELD_NAMES[name] ?? name) + (rule?.[3] ? ` ${Number(rule[3]) + 1}` : ""),
  ].filter(Boolean);
  const raw = message.startsWith(`${field}: `) ? message.slice(field.length + 2) : message;
  const known = RULE_MESSAGES.find(([re]) => re.test(raw));
  const text = known ? raw.match(known[0])![0].replace(known[0], known[1]) : raw;
  return `${where.join("，")}：${text}`;
}

export function workerErrorText(err: unknown): string {
  if (!(err instanceof ApiHttpError)) return err instanceof Error ? err.message : String(err);
  const reason = errorReason(err);
  const data = err.data as { field?: unknown; retry_after_s?: unknown } | null;
  if (reason === "rate_limited") return `操作太频繁，请 ${String(data?.retry_after_s ?? 60)} 秒后重试。`;
  if (reason !== null && CONFLICTS[reason]) return CONFLICTS[reason];
  if (reason !== null && UNAVAILABLE[reason]) return UNAVAILABLE[reason];
  if (err.status === 422 && typeof data?.field === "string") return invalidText(data.field, err.message);
  return `${err.code} (${err.status}): ${err.message}`;
}

// ---------------------------------------------------------------- 时间

const formats = new Map<string, Intl.DateTimeFormat>();

/** 网关时区的 [YYYY-MM-DD, HH:MM:SS]。 */
function zoned(ms: number, tz: string): [string, string] {
  let fmt = formats.get(tz);
  if (!fmt) {
    const opts: Intl.DateTimeFormatOptions = {
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
      hour: "2-digit",
      minute: "2-digit",
      second: "2-digit",
      hourCycle: "h23",
    };
    fmt = new Intl.DateTimeFormat("en-CA", { ...opts, timeZone: tz });
    formats.set(tz, fmt);
  }
  const p = Object.fromEntries(fmt.formatToParts(ms).map((x) => [x.type, x.value]));
  return [`${p.year}-${p.month}-${p.day}`, `${p.hour}:${p.minute}:${p.second}`];
}

export const zonedDay = (ms: number, tz: string): string => zoned(ms, tz)[0].replaceAll("-", "");

/** 网关时区的时刻；与 `nowUs` 同一天时省略日期。 */
export function timeText(us: number | null, tz: string, nowUs?: number): string {
  if (us === null) return "--";
  const [day, time] = zoned(us / 1000, tz);
  return nowUs !== undefined && zoned(nowUs / 1000, tz)[0] === day ? time : `${day} ${time}`;
}

export function durationText(us: number): string {
  const s = Math.max(0, Math.floor(us / 1e6));
  if (s < 60) return `${s} 秒`;
  if (s < 3600) return `${Math.floor(s / 60)} 分 ${s % 60} 秒`;
  if (s < 86_400) return `${Math.floor(s / 3600)} 小时 ${Math.floor((s % 3600) / 60)} 分`;
  return `${Math.floor(s / 86_400)} 天 ${Math.floor((s % 86_400) / 3600)} 小时`;
}

const LOG_META = new Set(["ts_us", "level", "ev", "msg", "run_id", "cursor", "stream", "worker_id", "task", "seq"]);

export function workerLogLine(item: LogItemView, tz: string): string {
  const time = typeof item.ts_us === "number" ? zoned(item.ts_us / 1000, tz).join(" ") : null;
  const extra = Object.entries(item)
    .filter(([k]) => !LOG_META.has(k))
    .map(([k, v]) => `${k}=${typeof v === "string" ? v : JSON.stringify(v)}`);
  return [time, item.level && `[${item.level}]`, item.msg ?? "", ...extra].filter(Boolean).join(" ");
}
