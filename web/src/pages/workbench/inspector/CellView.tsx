import { useState, type ReactNode } from "react";

import type { Cell, StatItem, Tone } from "../../../lib/inspectorSchema";
import { Dot, type DotTone } from "../../../ui/Dot";
import { SymbolText } from "../../../ui/SymbolLabel";
import { Tag, type TagTone } from "../../../ui/Tag";

/** 芯片超过该数量时折叠其余（活跃订阅标的等长列表）。 */
const CHIP_FOLD = 12;

function tagTone(t: Tone | undefined): TagTone {
  switch (t) {
    case "ok":
    case "warn":
    case "danger":
    case "accent":
    case "unknown":
      return t;
    default:
      return "default";
  }
}

function dotTone(t: Tone | undefined): DotTone {
  switch (t) {
    case "ok":
    case "warn":
    case "danger":
    case "accent":
    case "unknown":
    case "muted":
      return t;
    default:
      return "muted";
  }
}

function cellText(c: Cell): ReactNode {
  return c.codes ? <SymbolText>{c.text}</SymbolText> : c.text;
}

function ChipList({ cell }: { cell: Cell }): ReactNode {
  // 原生折叠仍会挂载内容；压测时有数百个代码，展开后才渲染，避免全部查名
  const [open, setOpen] = useState(false);
  const chips = cell.chips ?? [];
  const head = chips.slice(0, CHIP_FOLD);
  const rest = chips.slice(CHIP_FOLD);
  const render = (c: Cell, i: number): ReactNode => (
    <Tag key={i} tone={tagTone(c.tone)} title={c.title}>
      {cellText(c)}
    </Tag>
  );
  return (
    <span className="chip-list">
      <span className="chip-count">{cell.text}</span>
      {head.map(render)}
      {rest.length > 0 && (
        <details className="chip-more" onToggle={(e) => setOpen(e.currentTarget.open)}>
          <summary>展开其余 {rest.length} 个</summary>
          {open && <span className="chip-list">{rest.map(render)}</span>}
        </details>
      )}
    </span>
  );
}

/** 视图模型单元格渲染：文本（语义色）/ 徽章 / 色点 + 文字 / 芯片组。 */
export function CellView({ cell }: { cell: Cell | undefined }): ReactNode {
  if (!cell) return <span className="tone-muted">--</span>;
  if (cell.chips) return <ChipList cell={cell} />;
  if (cell.as === "tag") {
    return (
      <Tag tone={tagTone(cell.tone)} title={cell.title}>
        {cell.text}
      </Tag>
    );
  }
  if (cell.as === "dot") {
    return (
      <span className="status-inline" title={cell.title}>
        <Dot tone={dotTone(cell.tone)} />
        <span>{cell.text}</span>
      </span>
    );
  }
  const cls = [cell.tone ? `tone-${cell.tone}` : "", cell.mono ? "mono" : ""].filter(Boolean).join(" ");
  return (
    <span className={cls || undefined} title={cell.title}>
      {cellText(cell)}
    </span>
  );
}

/** KPI / 工具栏统计条：中文标签（title=原始键）+ 值。 */
export function StatStrip({ items, className = "kpi-strip" }: { items: readonly StatItem[]; className?: string }): ReactNode {
  if (items.length === 0) return null;
  return (
    <div className={className}>
      {items.map((it, i) => (
        <span className="kpi" key={`${it.rawKey}:${i}`}>
          <span className="kpi-k" title={it.rawKey}>
            {it.label}
          </span>
          <span className="kpi-v">
            <CellView cell={it.value} />
          </span>
        </span>
      ))}
    </div>
  );
}
