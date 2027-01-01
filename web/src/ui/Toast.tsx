import { useEffect, useState, type ReactNode } from "react";

import { SymbolText } from "./SymbolLabel";

export type ToastKind = "info" | "ok" | "warn" | "danger";

interface ToastItem {
  id: number;
  kind: ToastKind;
  text: string;
}

let pushToast: ((item: Omit<ToastItem, "id">) => void) | null = null;

/** 任意模块可调用的全局 Toast。 */
export function toast(text: string, kind: ToastKind = "info"): void {
  pushToast?.({ text, kind });
}

const KIND_TEXT: Record<ToastKind, string> = { info: "提示", ok: "成功", warn: "警告", danger: "错误" };

/** 挂在 App 根部一次。 */
export function ToastHost(): ReactNode {
  const [items, setItems] = useState<ToastItem[]>([]);

  useEffect(() => {
    let nextId = 1;
    pushToast = (item) => {
      const id = nextId++;
      setItems((prev) => [...prev, { ...item, id }]);
      window.setTimeout(() => {
        setItems((prev) => prev.filter((t) => t.id !== id));
      }, 4000);
    };
    return () => {
      pushToast = null;
    };
  }, []);

  return (
    <div className="toast-host" aria-live="polite">
      {items.map((t) => (
        <div key={t.id} className={`toast toast-${t.kind}`} role="status">
          <span className="muted">{KIND_TEXT[t.kind]}</span>
          <SymbolText>{t.text}</SymbolText>
        </div>
      ))}
    </div>
  );
}
