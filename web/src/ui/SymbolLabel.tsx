import type { ReactNode } from "react";

import { codesIn, namesToAdd, useSymbolNames } from "../lib/symbolNames";

/** 证券代码和名称；名称未知时只有代码。`name` 为接口已返回的名称，传入后不再查询。 */
export function SymbolLabel({ symbol, name }: { symbol: string; name?: string | null }): ReactNode {
  const nameOf = useSymbolNames(name ? [] : [symbol]);
  const shown = name || nameOf(symbol);
  return (
    <span className="sym-label" title={shown ? `${symbol} ${shown}` : undefined}>
      <span className="mono">{symbol}</span>
      {shown && (
        <>
          {" "}
          <span className="sym-name">{shown}</span>
        </>
      )}
    </span>
  );
}

/** 一段文字，其中的证券代码后面补上名称；原文已有该名称时不补。 */
export function SymbolText({ children: text }: { children: string }): ReactNode {
  const nameOf = useSymbolNames(codesIn(text));
  const out: ReactNode[] = [];
  let at = 0;
  for (const { end, name } of namesToAdd(text, nameOf)) {
    out.push(
      text.slice(at, end),
      " ",
      <span key={end} className="sym-name">
        {name}
      </span>,
    );
    at = end;
  }
  // 外层 span：放进 flex 容器时仍是一个整体
  return (
    <span>
      {out}
      {text.slice(at)}
    </span>
  );
}

/** 输入框下方回显名称。查不到不代表代码错误，因此不提示，也不阻止提交。 */
export function SymbolEcho({ value }: { value: string }): ReactNode {
  const codes = codesIn(value.toUpperCase()).slice(0, 1);
  const name = useSymbolNames(codes)(codes[0] ?? "");
  return name ? <span className="b10-hint">{name}</span> : null;
}

const MENTIONED_MAX = 20;

/** 原始 JSON 上方的说明行，不改动 JSON 本身。 */
export function SymbolsMentioned({ text }: { text: string }): ReactNode {
  const codes = codesIn(text);
  if (codes.length === 0) return null;
  const more = codes.length > MENTIONED_MAX ? ` 等 ${codes.length} 个` : "";
  return (
    <div className="b10-hint">
      <SymbolText>{`涉及标的：${codes.slice(0, MENTIONED_MAX).join("、")}${more}`}</SymbolText>
    </div>
  );
}
