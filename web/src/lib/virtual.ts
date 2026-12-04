/* 定高虚拟滚动窗口（DataTable 内置，零依赖）。 */

export const VT_ROW_H = 28;
export const VT_OVERSCAN = 15;
export const VT_THRESHOLD = 200;

/**
 * 虚拟滚动 scrollTop 状态归约（供 setState 函数式更新）：仅跨行才换新值，同一行内保持原引用避免逐像素重渲。
 * 必须与「上一次已归约的值」比较而非渲染闭包里的旧 state，否则同一批次内快滚离开再滚回会被吞掉、视口留白。
 */
export function nextScrollTop(prev: number, top: number, rowH = VT_ROW_H): number {
  return Math.floor(top / rowH) === Math.floor(prev / rowH) ? prev : top;
}

/** 定高虚拟窗口：返回渲染区间 [start, end) 与上下占位高度。 */
export function virtualWindow(
  total: number,
  scrollTop: number,
  viewH: number,
  rowH = VT_ROW_H,
  overscan = VT_OVERSCAN,
): { start: number; end: number; padTop: number; padBottom: number } {
  const maxTop = Math.max(0, total * rowH - viewH);
  const top = Math.min(Math.max(0, scrollTop), maxTop);
  const start = Math.max(0, Math.floor(top / rowH) - overscan);
  const end = Math.min(total, start + Math.ceil(viewH / rowH) + overscan * 2);
  return { start, end, padTop: start * rowH, padBottom: Math.max(0, (total - end) * rowH) };
}
