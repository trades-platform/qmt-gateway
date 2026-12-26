/* TickFlow 连通性与延时测试（≡ web/api_tickflow_bench.py）。使用已保存的设置向 TickFlow 发送真实请求。 */

import { request } from "./client";
import type { TickflowSample } from "./systemSettings";
import type { BenchStats, Us } from "./types";

export interface TickflowBenchReq {
  symbols: string[];
  rounds: number;
  interval_ms: number;
}

export interface TickflowCallStats {
  ok_count: number;
  error_count: number;
  samples_us: number[] /* 仅成功请求 */;
  stats: BenchStats | null;
}

export interface TickflowBenchView {
  symbols: string[];
  rounds: number;
  interval_ms: number;
  started_us: Us;
  wall_us: number;
  stop_reason: string | null;
  quotes: TickflowCallStats;
  depth: TickflowCallStats;
  errors: { i: number; api: "quotes" | "depth"; kind: string }[];
  samples: TickflowSample[];
}

export async function runTickflowBench(req: TickflowBenchReq, signal: AbortSignal): Promise<TickflowBenchView> {
  return (await request<TickflowBenchView>("POST", "/workbench/tickflow-bench", req, signal)).data;
}
