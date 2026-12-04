import type { ReactNode } from "react";

export interface KvRow {
  k: ReactNode;
  v: ReactNode;
  /** 键悬停溯源：原始协议键 */
  title?: string;
}

export interface KvGroup {
  id?: string;
  title?: ReactNode;
  /** 分组头悬停说明 */
  titleTooltip?: string;
  rows: readonly KvRow[];
}

function KvBody({ rows }: { rows: readonly KvRow[] }): ReactNode {
  return (
    <tbody>
      {rows.map((r, i) => (
        <tr key={i}>
          <td className="k" title={r.title}>
            {r.k}
          </td>
          <td className="v">{r.v}</td>
        </tr>
      ))}
    </tbody>
  );
}

/**
 * 键值表：键左值右，值列等宽 + tabular-nums。
 * 传 groups 时每组一张表、组头 sticky 吸顶（滚出本组自然让位给下一组）。
 */
export function KvTable({ rows, groups }: { rows?: readonly KvRow[]; groups?: readonly KvGroup[] }): ReactNode {
  if (groups) {
    return (
      <>
        {groups.map((g, gi) => (
          <table className="kv-table" key={g.id ?? gi}>
            {g.title !== undefined && (
              <thead>
                <tr>
                  <th colSpan={2} title={g.titleTooltip}>
                    {g.title}
                  </th>
                </tr>
              </thead>
            )}
            <KvBody rows={g.rows} />
          </table>
        ))}
      </>
    );
  }
  return (
    <table className="kv-table">
      <KvBody rows={rows ?? []} />
    </table>
  );
}
