import type { ReactNode } from "react";

export type TagTone = "default" | "accent" | "warn" | "danger" | "ok" | "unknown";

export function Tag({
  children,
  tone,
  title,
}: {
  children: ReactNode;
  tone?: TagTone;
  /** 悬停溯源（原始码值 / 协议键） */
  title?: string;
}): ReactNode {
  const cls = tone && tone !== "default" ? `tag tag-${tone}` : "tag";
  return (
    <span className={cls} title={title}>
      {children}
    </span>
  );
}
