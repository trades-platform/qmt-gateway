/* API 客户端：Bearer 鉴权、错误包络解析、rawText 保留（§7.2）。 */

import type {
  AccountMappingsResp,
  AccountMappingView,
  AccountView,
  AgentView,
  ApproveDiscoveredReq,
  ApproveResp,
  AuditListResp,
  BenchStartReq,
  BenchView,
  CleanupResp,
  DebtsResp,
  DecisionReq,
  DiscoveredAccountDetailResp,
  DiscoveredAccountView,
  DiscoveryListResp,
  HealthView,
  LoopStartReq,
  LoopView,
  ModifyMappingReq,
  PrefillResp,
  ProbeDef,
  ProbeReq,
  ProbeResp,
  RevokeMappingReq,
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

export function setToken(token: string): void {
  try {
    sessionStorage.setItem(TOKEN_KEY, token);
  } catch {
    /* sessionStorage 不可用时忽略 */
  }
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
  accountDiscovery: (opts?: { status?: string; agentId?: string; signal?: AbortSignal }) => {
    const qs = new URLSearchParams();
    if (opts?.status) qs.set("status", opts.status);
    if (opts?.agentId) qs.set("agent_id", opts.agentId);
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return getJson<DiscoveryListResp>(`/account-discovery${suffix}`, opts?.signal);
  },
  accountDiscoveryDetail: (discoveryId: number, signal?: AbortSignal) =>
    getJson<DiscoveredAccountDetailResp>(`/account-discovery/${discoveryId}`, signal),
  approveDiscoveredAccount: (discoveryId: number, req: ApproveDiscoveredReq) =>
    postJson<ApproveResp>(`/account-discovery/${discoveryId}/approve`, req),
  ignoreDiscoveredAccount: (discoveryId: number, req: DecisionReq) =>
    postJson<DiscoveredAccountView>(`/account-discovery/${discoveryId}/ignore`, req),
  unignoreDiscoveredAccount: (discoveryId: number, req: DecisionReq) =>
    postJson<DiscoveredAccountView>(`/account-discovery/${discoveryId}/unignore`, req),
  accountMappings: (signal?: AbortSignal) => getJson<AccountMappingsResp>("/account-mappings", signal),
  modifyAccountMapping: (accountId: string, req: ModifyMappingReq) =>
    postJson<AccountMappingView>(`/account-mappings/${encodeURIComponent(accountId)}/modify`, req),
  revokeAccountMapping: (accountId: string, req: RevokeMappingReq) =>
    postJson<AccountMappingView>(`/account-mappings/${encodeURIComponent(accountId)}/revoke`, req),
  accountMappingAudit: (opts?: { target?: string; limit?: number; signal?: AbortSignal }) => {
    const qs = new URLSearchParams();
    if (opts?.target) qs.set("target", opts.target);
    if (opts?.limit !== undefined) qs.set("limit", String(opts.limit));
    const suffix = qs.toString() ? `?${qs.toString()}` : "";
    return getJson<AuditListResp>(`/account-mappings/audit${suffix}`, opts?.signal);
  },
};
