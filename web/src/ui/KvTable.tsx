import type { ReactNode } from "react";

export interface KvRow {
  k: ReactNode;
  v: ReactNode;
}

/** 键值表：键左值右，值列等宽 + tabular-nums。 */
export function KvTable({ rows }: { rows: readonly KvRow[] }): ReactNode {
  return (
    <table className="kv-table">
      <tbody>
        {rows.map((r, i) => (
          <tr key={i}>
            <td className="k">{r.k}</td>
            <td className="v">{r.v}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
