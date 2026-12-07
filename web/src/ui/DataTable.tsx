import { useEffect, useRef, useState, type CSSProperties, type ReactNode, type UIEvent } from "react";

import { nextScrollTop, virtualWindow, VT_THRESHOLD } from "../lib/virtual";

export type SortDirection = "asc" | "desc";

export interface TableSort {
  key: string;
  dir: SortDirection;
}

export interface Column<T> {
  key: string;
  title: ReactNode;
  /** 表头悬停说明（原始协议键），中文表头必填 */
  titleTooltip?: string;
  /** 数值列：等宽 + tabular-nums + 右对齐 */
  numeric?: boolean;
  mono?: boolean;
  width?: number | string;
  /** 冻结首列（横向滚动时保持可见） */
  sticky?: "left";
  /** 长文本列：允许换行（存在换行列时不启用虚拟滚动）；width 仅作最小宽度，其余空间由换行列吸收 */
  wrap?: boolean;
  /** 允许点击表头排序 */
  sortable?: boolean;
  render?: (row: T, index: number) => ReactNode;
}

export interface DataTableProps<T> {
  columns: readonly Column<T>[];
  rows: readonly T[];
  rowKey: (row: T, index: number) => string | number;
  /** 返回 true 时整行高亮（如 remark 命中本会话 broker_tag） */
  highlight?: (row: T) => boolean;
  empty?: ReactNode;
  /** false 强制关闭；缺省在 >200 行且无换行列时启用定高虚拟滚动 */
  virtualize?: boolean;
  /** 当前激活的排序列与方向（null / undefined = 默认顺序） */
  sort?: TableSort | null;
  /** 点击可排序表头回调 */
  onSort?: (key: string) => void;
}

const FALLBACK_VIEW_H = 420;

function cellClass(c: { numeric?: boolean; mono?: boolean; sticky?: "left"; wrap?: boolean }): string {
  return [c.numeric ? "num" : "", c.mono && !c.numeric ? "mono" : "", c.sticky === "left" ? "sticky-left" : "", c.wrap ? "cell-wrap" : ""]
    .filter(Boolean)
    .join(" ");
}

/** 显式列宽同时写 width + min-width，虚拟窗口切换可见行时列宽不随内容抖动；换行列仅保底 min-width。 */
function headStyle(c: { width?: number | string; wrap?: boolean }): CSSProperties {
  if (c.width === undefined) return {};
  return c.wrap ? { minWidth: c.width } : { width: c.width, minWidth: c.width };
}

/**
 * 自带滚动视口的数据表：`.table-scroll` 单容器同时承担 X/Y 双轴滚动，表头 sticky 吸顶、首列可冻结。
 * 大数组（K 线 / 板块 / 交易日 / 成份股）走定高虚拟窗口，thead 仍原生 sticky。
 */
export function DataTable<T>({ columns, rows, rowKey, highlight, empty, virtualize, sort, onSort }: DataTableProps<T>): ReactNode {
  const scrollRef = useRef<HTMLDivElement | null>(null);
  const [scrollTop, setScrollTop] = useState(0);
  const [viewH, setViewH] = useState(FALLBACK_VIEW_H);
  const hasWrap = columns.some((c) => c.wrap);
  const virt = virtualize !== false && rows.length > VT_THRESHOLD && !hasWrap;

  useEffect(() => {
    const el = scrollRef.current;
    if (!el || !virt) return;
    const measure = (): void => setViewH(el.clientHeight > 0 ? el.clientHeight : FALLBACK_VIEW_H);
    measure();
    if (typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(measure);
    ro.observe(el);
    return () => ro.disconnect();
  }, [virt]);

  // 数据集变化（检索 / 筛选 / 排序 / 新结果）→ 回到顶部，避免越界空白
  useEffect(() => {
    const el = scrollRef.current;
    if (el) el.scrollTop = 0;
    setScrollTop(0);
  }, [rows]);

  const onScroll = virt
    ? (e: UIEvent<HTMLDivElement>): void => {
        const top = e.currentTarget.scrollTop;
        // 函数式更新：与最新归约值比较（非闭包旧 state），仅跨行时重渲
        setScrollTop((prev) => nextScrollTop(prev, top));
      }
    : undefined;

  if (rows.length === 0) {
    return (
      <div className="table-scroll" ref={scrollRef}>
        <div className="table-empty">{empty ?? "无数据"}</div>
      </div>
    );
  }

  const win = virt ? virtualWindow(rows.length, scrollTop, viewH) : { start: 0, end: rows.length, padTop: 0, padBottom: 0 };
  const visible = rows.slice(win.start, win.end);

  return (
    <div className="table-scroll" ref={scrollRef} onScroll={onScroll}>
      <table className={hasWrap ? "data-table has-wrap" : "data-table"}>
        <thead>
          <tr>
            {columns.map((c) => {
              const canSort = Boolean(c.sortable && onSort);
              const dir = canSort && sort?.key === c.key ? sort.dir : null;
              const cls = [cellClass(c), canSort ? "sortable" : "", dir ? "sorted" : ""].filter(Boolean).join(" ");
              if (!canSort) {
                return (
                  <th key={c.key} className={cls} style={headStyle(c)} title={c.titleTooltip}>
                    {c.title}
                  </th>
                );
              }
              return (
                <th
                  key={c.key}
                  className={cls}
                  style={headStyle(c)}
                  title={c.titleTooltip}
                  aria-sort={dir === "asc" ? "ascending" : dir === "desc" ? "descending" : "none"}
                >
                  <button type="button" className="th-sort-btn" onClick={() => onSort!(c.key)}>
                    <span className="th-sort-label">{c.title}</span>
                    <span className="th-sort-icon" aria-hidden="true">
                      {dir === "asc" ? "↑" : dir === "desc" ? "↓" : "↕"}
                    </span>
                  </button>
                </th>
              );
            })}
          </tr>
        </thead>
        <tbody>
          {win.padTop > 0 && (
            <tr className="vt-spacer" aria-hidden="true">
              <td colSpan={columns.length} style={{ height: win.padTop }} />
            </tr>
          )}
          {visible.map((row, j) => {
            const i = win.start + j;
            return (
              <tr key={rowKey(row, i)} className={highlight?.(row) ? "highlight" : undefined}>
                {columns.map((c) => (
                  <td key={c.key} className={cellClass(c)}>
                    {c.render ? c.render(row, i) : null}
                  </td>
                ))}
              </tr>
            );
          })}
          {win.padBottom > 0 && (
            <tr className="vt-spacer" aria-hidden="true">
              <td colSpan={columns.length} style={{ height: win.padBottom }} />
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
}
