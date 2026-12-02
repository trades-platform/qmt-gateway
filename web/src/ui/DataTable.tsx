import type { CSSProperties, ReactNode } from "react";

export interface Column<T> {
  key: string;
  title: ReactNode;
  /** 数值列：等宽 + tabular-nums + 右对齐 */
  numeric?: boolean;
  width?: number | string;
  render?: (row: T, index: number) => ReactNode;
}

export interface DataTableProps<T> {
  columns: readonly Column<T>[];
  rows: readonly T[];
  rowKey: (row: T, index: number) => string | number;
  /** 返回 true 时整行高亮（如 remark 命中本会话 broker_tag） */
  highlight?: (row: T) => boolean;
  empty?: ReactNode;
}

export function DataTable<T>({ columns, rows, rowKey, highlight, empty }: DataTableProps<T>): ReactNode {
  if (rows.length === 0) {
    return <div className="table-empty">{empty ?? "无数据"}</div>;
  }
  return (
    <table className="data-table">
      <thead>
        <tr>
          {columns.map((c) => {
            const style: CSSProperties = {};
            if (c.width !== undefined) style.width = c.width;
            return (
              <th key={c.key} className={c.numeric ? "num" : ""} style={style}>
                {c.title}
              </th>
            );
          })}
        </tr>
      </thead>
      <tbody>
        {rows.map((row, i) => (
          <tr key={rowKey(row, i)} className={highlight?.(row) ? "highlight" : ""}>
            {columns.map((c) => (
              <td key={c.key} className={c.numeric ? "num" : ""}>
                {c.render ? c.render(row, i) : null}
              </td>
            ))}
          </tr>
        ))}
      </tbody>
    </table>
  );
}
