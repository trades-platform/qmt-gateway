import { useEffect, useRef, type ReactNode } from "react";

/**
 * 数值单元格：等宽字体 + tabular-nums + 右对齐。
 * 值变化时 300ms 底色闪烁（prefers-reduced-motion 下由 CSS 关闭）。
 */
export function NumCell({ value, className }: { value: ReactNode; className?: string }): ReactNode {
  const ref = useRef<HTMLSpanElement>(null);
  const prev = useRef(value);

  useEffect(() => {
    const el = ref.current;
    if (el && prev.current !== value) {
      el.classList.remove("flash");
      void el.offsetWidth; // 重启动画
      el.classList.add("flash");
    }
    prev.current = value;
  }, [value]);

  return (
    <span ref={ref} className={["num", className ?? ""].filter(Boolean).join(" ")}>
      {value}
    </span>
  );
}
