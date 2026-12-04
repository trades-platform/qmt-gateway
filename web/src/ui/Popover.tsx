import { useEffect, useRef, type ReactNode } from "react";

export interface PopoverProps {
  open: boolean;
  onClose: () => void;
  /** 面板对齐触发元素的哪一侧 */
  align?: "left" | "right";
  /** 浮层无障碍名称（role="dialog" 的 aria-label） */
  ariaLabel?: string;
  children: ReactNode;
}

/**
 * 轻量锚定浮层：父元素需 `position: relative`（`.popover-wrap`）。
 * 点击外部或 Esc 关闭。
 */
export function Popover({ open, onClose, align = "left", ariaLabel, children }: PopoverProps): ReactNode {
  const ref = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    const onMouseDown = (e: MouseEvent): void => {
      const panel = ref.current;
      if (panel && !panel.contains(e.target as Node)) {
        // 触发按钮在 wrap 内但面板外：交给按钮自身的 onClick 处理开关
        const wrap = panel.parentElement;
        if (wrap && wrap.contains(e.target as Node)) return;
        onClose();
      }
    };
    const onKey = (e: KeyboardEvent): void => {
      if (e.key === "Escape") onClose();
    };
    document.addEventListener("mousedown", onMouseDown);
    document.addEventListener("keydown", onKey);
    return () => {
      document.removeEventListener("mousedown", onMouseDown);
      document.removeEventListener("keydown", onKey);
    };
  }, [open, onClose]);

  if (!open) return null;
  return (
    <div
      ref={ref}
      className={`popover-panel${align === "right" ? " right" : ""}`}
      role="dialog"
      aria-label={ariaLabel}
    >
      {children}
    </div>
  );
}
