/* 业绩数字的排版：组合面板和历史回看共用。 */

import type { ReactNode } from "react";

import { SymbolText } from "../../ui/SymbolLabel";

import type { PerfCell, PerfLine } from "./perf";

/** 数字行的类名；带灰字时允许在灰字前换行。 */
export const rateClass = (base: string, l: PerfLine): string =>
  [base, l.cls, l.remark && "perf-wrap"].filter(Boolean).join(" ");

export const noteText = (cell: PerfCell): string => cell.notes.map((n) => n.text).join(" · ");

/** 一行的标签、数字和后面的灰字。 */
export function LineText({ line: l }: { line: PerfLine }): ReactNode {
  const main = <SymbolText>{l.label ? `${l.label} ${l.text}` : l.text}</SymbolText>;
  if (!l.remark) return main;
  return (
    <>
      <span className="perf-nowrap">{main}</span> <span className="perf-remark">{l.remark}</span>
    </>
  );
}

export function Fig({ label, cell, className }: { label: string; cell: PerfCell; className?: string }): ReactNode {
  return (
    <div className={className} title={cell.title}>
      <dt>{label}</dt>
      <dd>
        {cell.amount && <span className={`perf-val ${cell.amount.cls}`}>{cell.amount.text}</span>}
        {cell.lines.map((l, i) =>
          l.plain ? (
            <div key={i} className="perf-sub">
              <LineText line={l} />
            </div>
          ) : (
            <span key={i} className={rateClass("perf-rate", l)}>
              <LineText line={l} />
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
