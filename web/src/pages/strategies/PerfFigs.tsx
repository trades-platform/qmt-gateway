/* 业绩数字的排版：组合面板和历史回看共用。 */

import type { ReactNode } from "react";

import type { PerfCell } from "./perf";

export const noteText = (cell: PerfCell): string => cell.notes.map((n) => n.text).join(" · ");

export function Fig({ label, cell, className }: { label: string; cell: PerfCell; className?: string }): ReactNode {
  return (
    <div className={className} title={cell.title}>
      <dt>{label}</dt>
      <dd>
        {cell.amount && <span className={`perf-val ${cell.amount.cls}`}>{cell.amount.text}</span>}
        {cell.lines.map((l, i) =>
          l.plain ? (
            <div key={i} className="perf-sub">
              {l.text}
            </div>
          ) : (
            <span key={i} className={`perf-rate ${l.cls}`}>
              {l.text}
            </span>
          ),
        )}
        {cell.notes.length > 0 && <div className="perf-sub">{noteText(cell)}</div>}
      </dd>
    </div>
  );
}

export function Block({ caption, className, children }: { caption: string; className?: string; children: ReactNode }): ReactNode {
  return (
    <section className={className ? `perf-block ${className}` : "perf-block"}>
      <h3 className="perf-cap">{caption}</h3>
      <dl className="perf-dl">{children}</dl>
    </section>
  );
}
