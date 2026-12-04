import type { ReactNode } from "react";

export function Tag({
  children,
  tone,
}: {
  children: ReactNode;
  tone?: "default" | "accent" | "warn" | "danger";
}): ReactNode {
  const cls = [
    "tag",
    tone === "accent" ? "tag-accent" : "",
    tone === "warn" ? "tag-warn" : "",
    tone === "danger" ? "tag-danger" : "",
  ]
    .filter(Boolean)
    .join(" ");
  return <span className={cls}>{children}</span>;
}
