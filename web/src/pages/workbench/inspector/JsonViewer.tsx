import { useState, type ReactNode } from "react";

import { Button } from "../../../ui/Button";

/** 原始 JSON 查看器：展示收到的原文 + 复制。 */
export function JsonViewer({ raw }: { raw: string }): ReactNode {
  const [copied, setCopied] = useState(false);

  const copy = (): void => {
    void navigator.clipboard
      .writeText(raw)
      .then(() => {
        setCopied(true);
        window.setTimeout(() => setCopied(false), 1500);
      })
      .catch(() => setCopied(false));
  };

  return (
    <div className="json-viewer">
      <Button size="sm" variant="ghost" className="copy-btn" onClick={copy}>
        {copied ? "已复制" : "复制"}
      </Button>
      <pre>{raw}</pre>
    </div>
  );
}
