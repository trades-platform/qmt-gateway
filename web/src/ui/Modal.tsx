import { useCallback, useEffect, type MouseEvent, type ReactNode } from "react";

import { Button } from "./Button";

export type ModalSize = "md" | "wide" | "xl";

export interface ModalProps {
  title: ReactNode;
  ariaLabel?: string;
  size?: ModalSize;
  /** 提交中禁止通过 ESC、遮罩点击或右上角关闭按钮误关闭。 */
  busy?: boolean;
  onClose: () => void;
  children: ReactNode;
}

export function shouldCloseModalOnKey(key: string, busy: boolean): boolean {
  return key === "Escape" && !busy;
}

export function shouldCloseModalOnBackdrop(isSelf: boolean, busy: boolean): boolean {
  return isSelf && !busy;
}

/** 通用居中模态对话框：半透明遮罩、ESC/点击遮罩关闭、busy 保护、超长内容内部滚动。 */
export function Modal({
  title,
  ariaLabel,
  size = "md",
  busy = false,
  onClose,
  children,
}: ModalProps): ReactNode {
  const tryClose = useCallback(() => {
    if (!busy) onClose();
  }, [busy, onClose]);

  useEffect(() => {
    const onKey = (e: KeyboardEvent): void => {
      if (shouldCloseModalOnKey(e.key, busy)) onClose();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [busy, onClose]);

  const handleMaskClick = (e: MouseEvent<HTMLDivElement>): void => {
    if (shouldCloseModalOnBackdrop(e.target === e.currentTarget, busy)) {
      onClose();
    }
  };

  const cardCls = ["modal-card", size === "wide" ? "modal-wide" : size === "xl" ? "modal-xl" : ""]
    .filter(Boolean)
    .join(" ");

  return (
    <div
      className="modal-mask"
      role="dialog"
      aria-modal="true"
      aria-label={ariaLabel ?? (typeof title === "string" ? title : undefined)}
      onClick={handleMaskClick}
    >
      <div className={cardCls}>
        <div className="modal-head">
          <h3 className="title">{title}</h3>
          <Button size="sm" variant="ghost" aria-label="关闭" disabled={busy} onClick={tryClose}>
            ✕
          </Button>
        </div>
        {children}
      </div>
    </div>
  );
}
