/* 系统设置接口（≡ web/api_system_settings.py）。密钥只写不读：读取仅返回 has_api_key 与掩码。 */

import { request } from "./client";
import type { QuoteFallbackHealth, Us } from "./types";

export interface TickflowConfig {
  enabled: boolean;
  base_url: string;
  request_timeout_ms: number;
  poll_interval_ms: number;
  batch_size: number;
  link_down_debounce_ms: number;
  stall_timeout_ms: number;
  recover_stable_ms: number;
}

export interface TickflowSettings {
  section: string;
  version: number;
  updated_us: Us | null;
  updated_by: string | null;
  config: TickflowConfig;
  /** false：已存设置损坏，后端按默认值（停用）处理。 */
  config_valid: boolean;
  has_api_key: boolean;
  api_key_mask: string | null;
}

export interface TickflowUpdateReq {
  expected_version: number;
  config: TickflowConfig;
  api_key?: string;
  clear_api_key?: boolean;
  confirm_disable_active?: boolean;
}

export interface FallbackStatus extends QuoteFallbackHealth {
  off_reason: string | null;
  active_source: string | null;
  primary_agent_id: string | null;
  reason: string | null;
  recover_remaining_ms: number | null;
  last_error: string | null;
  last_ok_us: Us | null;
  consecutive_errors: number;
  covered: number;
  desired: number;
  depth_available: boolean;
  webhook_count: number;
  server_us: Us;
}

export interface TickflowTestReq {
  base_url: string;
  api_key?: string;
  request_timeout_ms?: number;
}

/** TickFlow 行情与同标的 QMT 行情对照；QMT 无数据时为 null。 */
export interface TickflowSample {
  symbol: string;
  exch_ts_ms: number;
  last_e4: number;
  amount_e4: number | null;
  raw_volume: number | null;
  bid_px_e4: number[];
  ask_px_e4: number[];
  qmt_last_e4: number | null;
  qmt_amount_e4: number | null;
  qmt_volume: number | null;
}

export interface TickflowTestResult {
  ok: boolean;
  latency_ms: number;
  quotes: { ok: boolean; error: string | null };
  depth: { ok: boolean; error: string | null };
  sample: TickflowSample | null;
}

const TICKFLOW = "/system-settings/quote_fallback.tickflow";

export const systemSettingsApi = {
  getTickflow: async (signal?: AbortSignal) =>
    (await request<TickflowSettings>("GET", TICKFLOW, undefined, signal)).data,
  updateTickflow: async (req: TickflowUpdateReq) => (await request<TickflowSettings>("PUT", TICKFLOW, req)).data,
  tickflowStatus: async (signal?: AbortSignal) =>
    (await request<FallbackStatus>("GET", `${TICKFLOW}/status`, undefined, signal)).data,
  testTickflow: async (req: TickflowTestReq) =>
    (await request<TickflowTestResult>("POST", `${TICKFLOW}/test`, req)).data,
};
