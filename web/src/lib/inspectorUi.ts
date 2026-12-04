/* 模式 1 右栏 UI 纯逻辑（零 React/DOM 依赖，纯 Node 可测）：结果 / 闭环布局按钮规格 + 异步请求代数守卫。 */

export type RightLayout = "split" | "result-max" | "loop-max";

export interface LayoutButton {
  label: string;
  ariaLabel: string;
  title: string;
  next: RightLayout;
}

const RESTORE_SPLIT: LayoutButton = {
  label: "恢复双栏",
  ariaLabel: "恢复双栏布局",
  title: "恢复结果 / 闭环双栏",
  next: "split",
};

/** 结果面板头部按钮：双栏 → 最大化自身；结果独占 → 恢复双栏；被收起（闭环独占）→ 展开。 */
export function resultLayoutButton(layout: RightLayout): LayoutButton {
  switch (layout) {
    case "split":
      return { label: "最大化 ⤢", ariaLabel: "最大化结果面板", title: "收起下方闭环面板，最大化点测结果", next: "result-max" };
    case "result-max":
      return RESTORE_SPLIT;
    case "loop-max":
      return { label: "展开 ▴", ariaLabel: "展开结果面板", title: "展开结果面板，恢复结果 / 闭环双栏", next: "split" };
  }
}

/** 闭环面板头部按钮：双栏 → 收起 + 最大化；被收起（结果独占）→ 展开；闭环独占 → 恢复双栏。 */
export function loopLayoutButtons(layout: RightLayout): LayoutButton[] {
  switch (layout) {
    case "split":
      return [
        { label: "收起 ▾", ariaLabel: "收起闭环面板", title: "收起闭环面板（不中断运行），结果面板独占右栏", next: "result-max" },
        { label: "最大化 ⤢", ariaLabel: "最大化闭环面板", title: "收起上方结果面板，最大化闭环面板", next: "loop-max" },
      ];
    case "result-max":
      return [{ label: "展开 ▴", ariaLabel: "展开闭环面板", title: "展开闭环面板，恢复结果 / 闭环双栏", next: "split" }];
    case "loop-max":
      return [RESTORE_SPLIT];
  }
}

/** 与 React useRef<number> 结构兼容的代数计数器。 */
export interface SeqRef {
  current: number;
}

/** 开启新一代请求，返回「该请求是否仍为最新」判定；其后任何 beginSeq / bumpSeq 都会令其过期。 */
export function beginSeq(ref: SeqRef): () => boolean {
  ref.current += 1;
  const mine = ref.current;
  return () => ref.current === mine;
}

/** 输入上下文（账户 / 标的）变化：令全部在途请求过期，其响应与报错一律丢弃。 */
export function bumpSeq(ref: SeqRef): void {
  ref.current += 1;
}
