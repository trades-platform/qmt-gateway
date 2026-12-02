import type { ReactNode } from "react";

export type DotTone = "ok" | "warn" | "danger" | "muted" | "unknown" | "accent" | "idle" | "skip";

/** 状态色点。状态一律「色点+文字」双编码，配合旁边的文字使用。 */
export function Dot({ tone }: { tone: DotTone }): ReactNode {
  return <span className={`dot dot-${tone}`} aria-hidden="true" />;
}
