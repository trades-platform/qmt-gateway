/* API 客户端：Bearer 鉴权、错误包络解析、rawText 保留（§7.2）。 */

import type {
  AccountView,
  AgentView,
  BenchStartReq,
  BenchView,
  CleanupResp,
  DebtsResp,
  HealthView,
  LoopStartReq,
  LoopView,
  PrefillResp,
  ProbeDef,
  ProbeReq,
  ProbeResp,
} from "./types";

const TOKEN_KEY = "qgw.token";
const BASE = "/api/v1";

export function getToken(): string | null {
  try {
    return sessionStorage.getItem(TOKEN_KEY);
  } catch {
    return null;
  }
}

const tokenListeners = new Set<() => void>();

/** 每次存入令牌后调用，包括失效后重新登录。 */
export function onTokenSet(fn: () => void): () => void {
  tokenListeners.add(fn);
  return () => {
    tokenListeners.delete(fn);
  };
}

export function setToken(token: string): void {
  try {
    sessionStorage.setItem(TOKEN_KEY, token);
  } catch {
    /* sessionStorage 不可用时忽略 */
  }
  for (const fn of tokenListeners) fn();
}

export function captureHashToken(): void {
  const hash = window.location.hash.replace(/^#/, "");
  if (!hash) return;
  const m = /(?:^|&)token=([^&]+)/.exec(hash);
  if (m && m[1]) {
    setToken(decodeURIComponent(m[1]));
    history.replaceState(null, "", window.location.pathname + window.location.search);
  }
}

type UnauthorizedListener = () => void;
const unauthListeners = new Set<UnauthorizedListener>();

export function onUnauthorized(fn: UnauthorizedListener): () => void {
  unauthListeners.add(fn);
  return () => {
    unauthListeners.delete(fn);
  };
}

export function notifyUnauthorized(): void {
  for (const fn of unauthListeners) fn();
}

export function authHeaders(): Record<string, string> {
  const token = getToken();
  return token ? { Authorization: `Bearer ${token}` } : {};
}

export class ApiHttpError extends Error {
  readonly status: number;
  readonly code: string;
  readonly data: unknown | null;
  readonly rawText: string;

  constructor(status: number, code: string, msg: string, data: unknown | null, rawText: string) {
    super(msg);
    this.name = "ApiHttpError";
    this.status = status;
    this.code = code;
    this.data = data;
    this.rawText = rawText;
  }
}

export interface ApiResult<T> {
  data: T;
  raw: string;
}

export async function request<T>(
  method: string,
  path: string,
  body?: unknown,
  signal?: AbortSignal,
): Promise<ApiResult<T>> {
  const headers: Record<string, string> = { ...authHeaders() };
  if (body !== undefined) headers["Content-Type"] = "application/json";
  const res = await fetch(`${BASE}${path}`, {
    method,
    headers,
    body: body === undefined ? undefined : JSON.stringify(body),
    signal,
  });
  const raw = await res.text();
  if (!res.ok) {
    if (res.status === 401) notifyUnauthorized();
    let code = "E_INTERNAL";
    let msg = res.statusText || `HTTP ${res.status}`;
    let data: unknown | null = null;
    try {
      const env = JSON.parse(raw) as { error?: { code?: string; msg?: string; data?: unknown } };
      if (env.error) {
        code = typeof env.error.code === "string" ? env.error.code : code;
        msg = typeof env.error.msg === "string" ? env.error.msg : msg;
        data = env.error.data ?? null;
      }
    } catch {
      /* 非 JSON 错误体，保留默认 */
    }
    throw new ApiHttpError(res.status, code, msg, data, raw);
  }
  return { data: JSON.parse(raw) as T, raw };
}

async function getJson<T>(path: string, signal?: AbortSignal): Promise<T> {
  return (await request<T>("GET", path, undefined, signal)).data;
}

async function postJson<T>(path: string, body: unknown): Promise<T> {
  return (await request<T>("POST", path, body)).data;
}

export const api = {
  health: () => getJson<HealthView>("/health"),
  agents: () => getJson<{ agents: AgentView[] }>("/agents"),
  accounts: () => getJson<{ accounts: AccountView[] }>("/accounts"),
  debts: (accountId: string, opts?: { refresh?: boolean; signal?: AbortSignal }) =>
    getJson<DebtsResp>(
      `/debts?account_id=${encodeURIComponent(accountId)}&refresh=${opts?.refresh ? 1 : 0}`,
      opts?.signal,
    ),
  /** `pending` 中的代码稍后再问会有新结果；两处都没有的代码没有名称。 */
  instrumentNames: (codes: readonly string[]) =>
    getJson<{ names: Record<string, string>; pending: string[] }>(
      `/instruments/names?symbols=${encodeURIComponent(codes.join(","))}`,
    ),
  cleanup: (accountId: string | null) => postJson<CleanupResp>("/workbench/cleanup", { account_id: accountId }),
  probes: () => getJson<{ probes: ProbeDef[] }>("/workbench/probes"),
  /** 保留 raw 供「原始 JSON」查看器展示收到的原文。 */
  probe: (req: ProbeReq) => request<ProbeResp>("POST", "/workbench/probe", req),
  prefill: (accountId: string, symbol: string) =>
    getJson<PrefillResp>(
      `/workbench/order-loop/prefill?account_id=${encodeURIComponent(accountId)}&symbol=${encodeURIComponent(symbol)}`,
    ),
  startLoop: (req: LoopStartReq) => request<LoopView>("POST", "/workbench/order-loop", req),
  getLoop: (runId: string) => getJson<LoopView>(`/workbench/order-loop/${encodeURIComponent(runId)}`),
  cancelLoop: (runId: string) =>
    request<LoopView>("POST", `/workbench/order-loop/${encodeURIComponent(runId)}/cancel`, {}),
  startBench: (req: BenchStartReq) => request<BenchView>("POST", "/workbench/bench", req),
  getBench: (benchId: string) => getJson<BenchView>(`/workbench/bench/${encodeURIComponent(benchId)}`),
  abortBench: (benchId: string) =>
    request<BenchView>("POST", `/workbench/bench/${encodeURIComponent(benchId)}/abort`, {}),
};
