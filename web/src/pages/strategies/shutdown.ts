/* 停机状态分级：能否停机只认后端 `safe`，这里只决定阻因怎样显示。
 * 认不出的 code 或读不懂的 data 一律按「需要处理」显示，不能漏掉。 */

import type { ShutdownBlockerView, StrategiesListResp, StrategySummaryView } from "../../api/strategies";

import { formatStrategyLabel } from "./helpers";

export interface ShutdownItem {
  /** 策略、账户等对象；无法对应到具体对象时为 null */
  who: string | null;
  text: string;
  /** 后端原始 code，供悬停溯源 */
  codes: string[];
}

export interface ShutdownStatus {
  state: "unknown" | "safe" | "running" | "blocked";
  /** 异常或尚未收尾，需要处理或等待 */
  attention: ShutdownItem[];
  /** 策略正常运行带来的占用 */
  normal: ShutdownItem[];
  blockers: ShutdownBlockerView[];
}

const PROC_ATTENTION: Readonly<Record<string, string>> = {
  STOPPING: "正在停止，等待进程退出",
  RESTART_WAIT: "等待旧进程退出和撤单完成后重启",
  BACKOFF: "异常退出，等待自动重启",
};

const ACTION_ATTENTION: Readonly<Record<string, string>> = {
  switch_wait: "等待切换配置",
  apply: "正在应用新配置",
  restart: "等待重启",
  restart_wait: "等待重启",
};

const JOB_KIND: Readonly<Record<string, string>> = {
  STOP: "停止撤单",
  PAUSE: "风控暂停撤单",
  TAKEOVER: "接管超时撤单",
  DISCONNECT: "断线撤单",
};

const JOB_STATE: Readonly<Record<string, string>> = {
  OPEN: "正在撤单",
  WAITING_BROKER: "等待柜台确认，禁撤时段内会延后",
};

/** code 已知但 data 读不懂时的说明 */
const FALLBACK_TEXT: Readonly<Record<string, string>> = {
  managed_process_active: "有策略进程尚未退出",
  pending_strategy_intent: "有策略应当运行或正在切换",
  open_orders: "有策略挂单未完成",
  active_cancel_jobs: "有撤单任务未完成",
  takeover_deadline_active: "有策略等待确认接管",
  disconnect_grace_active: "有策略处于断线或启动宽限期",
  pending_stagger_restore: "有策略排队等待启动",
};

/** 同一策略的进程、运行意图与排队启动，合并成一项显示 */
interface RunFacts {
  proc?: string;
  action?: string;
  queued?: boolean;
  codes: string[];
}

type Rec = Record<string, unknown>;

function isRec(v: unknown): v is Rec {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/** 非空且每一项都符合要求才返回，否则为 null */
function listOf<T>(v: unknown, ok: (x: unknown) => x is T): T[] | null {
  return Array.isArray(v) && v.length > 0 && v.every(ok) ? v : null;
}

const isStr = (v: unknown): v is string => typeof v === "string";
const isProc = (v: unknown): v is { sid: string; state: string } => isRec(v) && isStr(v.sid) && isStr(v.state);
const isIntent = (v: unknown): v is { sid: string; action: string } => isRec(v) && isStr(v.sid) && isStr(v.action);
const isJob = (v: unknown): v is { kind: string; scope: string; scope_id: string; state: string } =>
  isRec(v) && isStr(v.kind) && isStr(v.scope) && isStr(v.scope_id) && isStr(v.state);

const isUp = (proc: string | undefined): boolean => proc === "RUNNING" || proc === "STARTING";

function describeRun(run: RunFacts, row: StrategySummaryView | undefined): { text: string; normal: boolean } {
  const issues: string[] = [];
  if (run.proc !== undefined && !isUp(run.proc)) issues.push(PROC_ATTENTION[run.proc] ?? "进程状态无法识别");
  if (run.action !== undefined && run.action !== "none" && run.action !== "start" && run.proc !== "RESTART_WAIT") {
    issues.push(ACTION_ATTENTION[run.action] ?? "有操作尚未完成");
  }
  if (issues.length > 0) return { text: issues.join("；"), normal: false };

  const proc = run.proc ?? row?.proc_state;
  if (isUp(proc)) return { text: proc === "STARTING" ? "启动中" : "运行中", normal: true };
  if (run.queued) return { text: "排队等待启动", normal: true };
  if (row && row.kind !== "managed" && row.connected) return { text: "运行中（外部进程已连接）", normal: true };
  return {
    text: proc === "FAILED" ? "应当运行，但启动失败或已异常退出" : "应当运行，但当前没有运行",
    normal: false,
  };
}

function describeOrders(
  count: number,
  proc: string | undefined,
  row: StrategySummaryView | undefined,
): { text: string; normal: boolean } {
  const left = `仍有 ${count} 笔挂单未完成`;
  if (!row) return { text: left, normal: false };
  if (row.kind === "managed" && !isUp(proc)) {
    return { text: `${proc === "STOPPED" ? "已停止" : "没有正常运行"}，${left}`, normal: false };
  }
  // 进程还在但已断线时，挂单同样无人看管
  if (!row.connected) return { text: `未连接网关，${left}`, normal: false };
  return { text: `有 ${count} 笔挂单`, normal: true };
}

export function shutdownStatus(data: StrategiesListResp | null, pollFailed: boolean): ShutdownStatus {
  const report = data?.safe_to_shutdown;
  const status: ShutdownStatus = { state: "unknown", attention: [], normal: [], blockers: [] };
  if (pollFailed || !data || typeof report?.safe !== "boolean") return status;
  if (report.safe) return { ...status, state: "safe" };

  const blockers = report.blockers ?? [];
  const rows = new Map(data.items.map((s) => [s.sid, s]));
  const nameOf = (sid: string): string => formatStrategyLabel(sid, rows.get(sid)?.display_name);
  const add = (who: string | null, d: { text: string; normal: boolean }, codes: string[]): void => {
    (d.normal ? status.normal : status.attention).push({ who, text: d.text, codes });
  };

  const runs = new Map<string, RunFacts>();
  const noteRun = (sid: string, code: string, facts: Partial<RunFacts>): void => {
    const prev = runs.get(sid);
    runs.set(sid, { ...prev, ...facts, codes: [...(prev?.codes ?? []), code] });
  };
  const rest: ShutdownBlockerView[] = [];
  for (const b of blockers) {
    const list = b.data?.strategies;
    const procs = b.code === "managed_process_active" ? listOf(list, isProc) : null;
    const intents = b.code === "pending_strategy_intent" ? listOf(list, isIntent) : null;
    const queued = b.code === "pending_stagger_restore" ? listOf(list, isStr) : null;
    procs?.forEach((p) => noteRun(p.sid, b.code, { proc: p.state }));
    intents?.forEach((p) => noteRun(p.sid, b.code, { action: p.action }));
    queued?.forEach((sid) => noteRun(sid, b.code, { queued: true }));
    if (!procs && !intents && !queued) rest.push(b);
  }
  for (const [sid, run] of runs) add(nameOf(sid), describeRun(run, rows.get(sid)), run.codes);

  for (const b of rest) {
    const attention = (who: string | null, text: string): void => add(who, { text, normal: false }, [b.code]);
    if (b.code === "open_orders" && isRec(b.data?.by_strategy)) {
      const counts = Object.entries(b.data.by_strategy);
      if (counts.length > 0 && counts.every(([, n]) => typeof n === "number")) {
        for (const [sid, n] of counts) {
          const row = rows.get(sid);
          add(nameOf(sid), describeOrders(n as number, runs.get(sid)?.proc ?? row?.proc_state, row), [b.code]);
        }
        continue;
      }
    }
    const jobs = b.code === "active_cancel_jobs" ? listOf(b.data?.jobs, isJob) : null;
    if (jobs) {
      for (const j of jobs) {
        const who =
          j.scope === "STRATEGY" ? nameOf(j.scope_id) : j.scope === "ACCOUNT" ? `账户 ${j.scope_id}` : "全部策略";
        attention(who, `${JOB_KIND[j.kind] ?? "撤单任务"}：${JOB_STATE[j.state] ?? "尚未完成"}`);
      }
      continue;
    }
    const waiting =
      b.code === "takeover_deadline_active"
        ? "等待策略确认接管，超时将自动撤单"
        : b.code === "disconnect_grace_active"
          ? "处于断线或启动宽限期，等待策略连接"
          : null;
    const sids = waiting ? listOf(b.data?.strategies, isStr) : null;
    if (waiting && sids) {
      for (const sid of sids) attention(nameOf(sid), waiting);
      continue;
    }
    attention(null, FALLBACK_TEXT[b.code] ?? "网关报告了未识别的停机阻因，请查看技术详情");
  }

  if (status.attention.length === 0 && status.normal.length === 0) {
    add(null, { text: "网关未给出不能停机的原因", normal: false }, []);
  }
  return { ...status, state: status.attention.length > 0 ? "blocked" : "running", blockers };
}
