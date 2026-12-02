import type { ProbeDef } from "../api/types";

/** 一键只读自检只运行 selftest=true 的探针，保持目录顺序。 */
export function selftestDefs(defs: readonly ProbeDef[]): ProbeDef[] {
  return defs.filter((d) => d.selftest);
}

export function hintText(def: ProbeDef): string {
  return def.params_hint ? JSON.stringify(def.params_hint, null, 2) : "";
}

export type ProbeParamsResult =
  | { ok: true; params: Record<string, unknown> | null }
  | { ok: false; error: string };

export function parseProbeParams(def: ProbeDef, text: string | undefined): ProbeParamsResult {
  if (!def.params_hint) return { ok: true, params: null };
  const src = (text ?? hintText(def)).trim();
  if (src === "") return { ok: true, params: null };
  let v: unknown;
  try {
    v = JSON.parse(src);
  } catch (e) {
    return { ok: false, error: `params JSON 解析失败：${e instanceof Error ? e.message : String(e)}` };
  }
  if (typeof v !== "object" || v === null || Array.isArray(v)) return { ok: false, error: "params 必须是 JSON 对象" };
  return { ok: true, params: v as Record<string, unknown> };
}
