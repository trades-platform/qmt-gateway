import type { ReactNode } from "react";

export function Tag({ children, tone }: { children: ReactNode; tone?: "default" | "accent" | "warn" }): ReactNode {
  const cls = ["tag", tone === "accent" ? "tag-accent" : "", tone === "warn" ? "tag-warn" : ""]
    .filter(Boolean)
    .join(" ");
  return <span className={cls}>{children}</span>;
}
