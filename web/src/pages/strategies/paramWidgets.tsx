/* 策略参数控件注册表：由 Schema 的 `x-qgw-widget` 选择控件；未注册或类型不符时返回 null，由通用控件渲染。 */

import { useEffect, useState, type ClipboardEvent, type KeyboardEvent, type ReactNode } from "react";

import type { ParamsFieldSchema } from "../../api/strategies";
import type { AccountView } from "../../api/types";
import { Button } from "../../ui/Button";
import { Segmented } from "../../ui/Segmented";
import { SymbolEcho, SymbolLabel, SymbolText } from "../../ui/SymbolLabel";
import { Tag } from "../../ui/Tag";

import { fmtInt } from "../../lib/format";
import { useAnnotate } from "../../lib/symbolNames";

import { isAccountField } from "./helpers";
import type { HeldSymbol } from "./linkage";
import {
  checkSymbol,
  MAX_SYMBOL_LIST,
  normalizeSymbolText,
  parseSymbolPaste,
  splitSymbolText,
  type SymbolPaste,
} from "./symbolInput";

export interface ParamWidgetProps {
  label: string;
  base: ParamsFieldSchema;
  value: unknown;
  onChange: (next: unknown) => void;
  /** 有尚未提交到 `value` 的输入时上报原因，阻止保存；null 表示没有 */
  onPending: (message: string | null) => void;
  /** 数组字段出错的下标 */
  invalidItems: ReadonlySet<number>;
  allowedAccounts: readonly string[];
  /** 可供选择的未分配持仓；没有启用分账的账户时为空 */
  heldSymbols: readonly HeldSymbol[];
  /** `allowedAccounts` 中账户的名称与类型；没有时只显示标识 */
  accountInfos: readonly AccountView[];
}

interface ParamWidget {
  supports: (base: ParamsFieldSchema) => boolean;
  render: (props: ParamWidgetProps) => ReactNode;
}

const isString = (b: ParamsFieldSchema): boolean => b.type === "string" && !hasEnum(b);
const hasEnum = (b: ParamsFieldSchema): boolean => Array.isArray(b.enum) && b.enum.length > 0;

export const WIDGET_REGISTRY: Readonly<Record<string, ParamWidget>> = {
  symbol: { supports: isString, render: (p) => <SymbolField {...p} /> },
  "symbol-list": {
    supports: (b) => b.type === "array" && b.items?.type === "string",
    render: (p) => <SymbolListInput {...p} />,
  },
  period: { supports: hasEnum, render: (p) => <ChoiceInput {...p} style="auto" labels={PERIOD_LABELS} /> },
  segmented: { supports: hasEnum, render: (p) => <ChoiceInput {...p} style="segmented" /> },
  select: { supports: hasEnum, render: (p) => <ChoiceInput {...p} style="select" /> },
  account: { supports: isString, render: (p) => <AccountSelect {...p} /> },
  "account-list": {
    supports: (b) => b.type === "array" && b.items?.type === "string",
    render: (p) => <AccountListSelect {...p} />,
  },
};

export function findWidget(key: string, base: ParamsFieldSchema): ParamWidget | null {
  const name = isAccountField(key, base) ? "account" : base["x-qgw-widget"];
  if (name !== undefined && Object.prototype.hasOwnProperty.call(WIDGET_REGISTRY, name)) {
    const widget = WIDGET_REGISTRY[name]!;
    if (widget.supports(base)) return widget;
  }
  return hasEnum(base) ? WIDGET_REGISTRY.select! : null;
}

export const PERIOD_LABELS: Readonly<Record<string, string>> = {
  tick: "逐笔",
  "1m": "1 分钟",
  "5m": "5 分钟",
  "15m": "15 分钟",
  "30m": "30 分钟",
  "60m": "60 分钟",
  "1d": "日线",
  "1w": "周线",
  "1mon": "月线",
  "1q": "季线",
  "1hy": "半年线",
  "1y": "年线",
};

interface Choice {
  raw: unknown;
  key: string;
  label: string;
  hint?: string;
}

/** 取值以 `enum` 为准；`x-qgw-options` 只提供顺序、文案与说明。 */
export function choicesOf(base: ParamsFieldSchema, labels: Readonly<Record<string, string>> = {}): Choice[] {
  const allowed = base.enum ?? [];
  const options = (base["x-qgw-options"] ?? []).filter((o) => allowed.includes(o.value));
  const listed = new Set(options.map((o) => o.value));
  return [
    ...options.map((o) => ({ raw: o.value, key: String(o.value), label: o.label, hint: o.hint })),
    ...allowed
      .filter((v) => !listed.has(v))
      .map((v) => ({ raw: v, key: String(v), label: labels[String(v)] ?? String(v) })),
  ];
}

const MAX_SEGMENTS = 6;

function ChoiceInput({
  label,
  base,
  value,
  onChange,
  style,
  labels,
}: ParamWidgetProps & {
  style: "segmented" | "select" | "auto";
  labels?: Readonly<Record<string, string>>;
}): ReactNode {
  const choices = choicesOf(base, labels);
  const current = choices.find((c) => c.raw === value);
  const pick = (key: string): void => {
    const c = choices.find((x) => x.key === key);
    if (c) onChange(c.raw);
  };
  const segmented = style === "segmented" || (style === "auto" && choices.length <= MAX_SEGMENTS);
  return (
    <>
      {segmented ? (
        <div className="b10-segments">
          <Segmented
            ariaLabel={label}
            options={choices.map((c) => ({ value: c.key, label: c.label }))}
            value={current?.key ?? null}
            onChange={pick}
          />
        </div>
      ) : (
        <select aria-label={label} value={current?.key ?? ""} onChange={(e) => pick(e.target.value)}>
          {!current && <option value="">请选择...</option>}
          {choices.map((c) => (
            <option key={c.key} value={c.key}>
              {c.label}
            </option>
          ))}
        </select>
      )}
      {current?.hint && <span className="b10-hint">{current.hint}</span>}
    </>
  );
}

function AccountSelect({ label, base, value, onChange, allowedAccounts }: ParamWidgetProps): ReactNode {
  const current = typeof value === "string" ? value : "";
  if (allowedAccounts.length === 0) {
    return (
      <input
        type="text"
        aria-label={label}
        placeholder={base["x-qgw-placeholder"]}
        value={current}
        onChange={(e) => onChange(e.target.value)}
      />
    );
  }
  const options = current && !allowedAccounts.includes(current) ? [current, ...allowedAccounts] : allowedAccounts;
  return (
    <select aria-label={label} value={current} onChange={(e) => onChange(e.target.value)}>
      <option value="">请选择授权账户...</option>
      {options.map((acc) => (
        <option key={acc} value={acc}>
          {acc}
        </option>
      ))}
    </select>
  );
}

const ACCOUNT_TYPE_TEXT = { CREDIT: "信用账户", STOCK: "普通账户" } as const;

/** 从网关账户中选择添加；已选但不在列表中的账户保留，由用户决定是否移除。 */
function AccountListSelect({
  label,
  base,
  value,
  onChange,
  invalidItems,
  allowedAccounts,
  accountInfos,
}: ParamWidgetProps): ReactNode {
  const selected = Array.isArray(value) ? value.map(String) : [];
  const onlyType = base["x-qgw-account-type"];
  const infoOf = new Map(accountInfos.map((a) => [a.account_id, a]));
  const fits = (id: string): boolean => !onlyType || (infoOf.get(id)?.account_type ?? onlyType) === onlyType;
  const usable = allowedAccounts.filter(fits);
  const rest = usable.filter((id) => !selected.includes(id));

  const describe = (id: string): string => {
    const info = infoOf.get(id);
    return info ? `${id} · ${info.broker_account_mask} · ${ACCOUNT_TYPE_TEXT[info.account_type]}（${info.account_type}）` : id;
  };
  const problemOf = (id: string): string | null => {
    if (allowedAccounts.length === 0) return null;
    if (!allowedAccounts.includes(id)) return "不在网关中";
    return onlyType && !fits(id) ? `不是${ACCOUNT_TYPE_TEXT[onlyType]}` : null;
  };

  return (
    <>
      {selected.length > 0 && (
        <div className="b10-actions">
          {selected.map((id, idx) => {
            const problem = problemOf(id);
            return (
              <Tag key={`${id}-${idx}`} tone={invalidItems.has(idx) ? "danger" : problem ? "warn" : "default"}>
                <span className="mono">{describe(id)}</span>
                {problem && `（${problem}）`}{" "}
                <button
                  type="button"
                  className="b10-tag-remove"
                  aria-label={`移除 ${id}`}
                  onClick={() => onChange(selected.filter((_, i) => i !== idx))}
                >
                  ×
                </button>
              </Tag>
            );
          })}
        </div>
      )}
      <select
        aria-label={`添加 ${label}`}
        value=""
        disabled={rest.length === 0}
        onChange={(e) => {
          if (e.target.value) onChange([...selected, e.target.value]);
        }}
      >
        <option value="">
          {rest.length > 0 ? "+ 选择要添加的账户..." : usable.length > 0 ? "可用账户均已添加" : "没有可选账户"}
        </option>
        {rest.map((id) => (
          <option key={id} value={id}>
            {describe(id)}
          </option>
        ))}
      </select>
      {allowedAccounts.length === 0 ? (
        <span className="b10-hint warn">暂无网关账户，请稍候或检查配置</span>
      ) : (
        usable.length === 0 &&
        onlyType && (
          <span className="b10-hint warn">
            网关中没有{ACCOUNT_TYPE_TEXT[onlyType]}
          </span>
        )
      )}
    </>
  );
}

/** 输入法组字期间保持原文，否则改写内容会打断输入。 */
function typedSymbolText(e: { nativeEvent: Event; target: { value: string } }): string {
  return (e.nativeEvent as InputEvent).isComposing ? e.target.value : e.target.value.toUpperCase();
}

export function SymbolInput({
  label,
  value,
  placeholder = "如 600519.SH",
  onChange,
}: {
  label: string;
  value: string;
  placeholder?: string;
  onChange: (next: string) => void;
}): ReactNode {
  const check = checkSymbol(value);
  return (
    <>
      <input
        type="text"
        className="mono"
        aria-label={label}
        placeholder={placeholder}
        autoComplete="off"
        spellCheck={false}
        value={value}
        onChange={(e) => onChange(typedSymbolText(e))}
        onBlur={() => {
          const text = normalizeSymbolText(value);
          if (text !== value) onChange(text);
        }}
        onKeyDown={(e) => {
          if (e.key === "Enter" && check.kind === "suggest") {
            e.preventDefault();
            onChange(check.symbol);
          }
        }}
      />
      {check.kind === "suggest" && (
        <div className="b10-actions">
          <Button size="sm" onClick={() => onChange(check.symbol)}>
            <SymbolText>{`使用 ${check.symbol}`}</SymbolText>
          </Button>
          <span className="b10-hint">{check.message}</span>
        </div>
      )}
      <SymbolEcho value={value} />
    </>
  );
}

function describeHeld(h: HeldSymbol): string {
  return h.holdings
    .map((x) => `${x.account_id} ${fmtInt(x.total_qty)} 股（可卖 ${fmtInt(x.sellable_qty)}）`)
    .join("、");
}

function SymbolField({ label, base, value, onChange, heldSymbols }: ParamWidgetProps): ReactNode {
  const current = typeof value === "string" ? value : "";
  const annotate = useAnnotate(heldSymbols.map((h) => h.symbol));
  return (
    <>
      <SymbolInput label={label} value={current} placeholder={base["x-qgw-placeholder"]} onChange={onChange} />
      {heldSymbols.length > 0 && (
        <select
          aria-label={`从未分配持仓选择 ${label}`}
          value={heldSymbols.some((h) => h.symbol === current) ? current : ""}
          onChange={(e) => {
            if (e.target.value) onChange(e.target.value);
          }}
        >
          <option value="">从未分配持仓选择...</option>
          {heldSymbols.map((h) => (
            <option key={h.symbol} value={h.symbol}>
              {annotate(`${h.symbol} · ${describeHeld(h)}`)}
            </option>
          ))}
        </select>
      )}
    </>
  );
}

/** 勾选即加入列表，取消勾选即移除。 */
function HeldSymbolPicker({
  heldSymbols,
  symbols,
  room,
  onChange,
}: {
  heldSymbols: readonly HeldSymbol[];
  symbols: readonly string[];
  room: number;
  onChange: (next: string[]) => void;
}): ReactNode {
  const missing = heldSymbols.filter((h) => !symbols.includes(h.symbol)).map((h) => h.symbol);
  return (
    <details className="b10-section">
      <summary>从未分配持仓选择（{heldSymbols.length} 个代码）</summary>
      <div className="b10-held-list">
        {heldSymbols.map((h) => {
          const checked = symbols.includes(h.symbol);
          return (
            <label key={h.symbol} className="b10-check">
              <input
                type="checkbox"
                checked={checked}
                disabled={!checked && room <= 0}
                onChange={() => onChange(checked ? symbols.filter((s) => s !== h.symbol) : [...symbols, h.symbol])}
              />
              <SymbolLabel symbol={h.symbol} />
              <span className="muted">{describeHeld(h)}</span>
            </label>
          );
        })}
      </div>
      <Button
        size="sm"
        disabled={missing.length === 0 || missing.length > room}
        onClick={() => onChange([...symbols, ...missing])}
      >
        {missing.length > room ? `全选将超出上限 ${missing.length - room} 个` : "全选"}
      </Button>
    </details>
  );
}

const COLLAPSED_SYMBOLS = 30;

export function SymbolListInput({
  label,
  base,
  value,
  onChange,
  onPending,
  invalidItems,
  heldSymbols,
}: ParamWidgetProps): ReactNode {
  const symbols = Array.isArray(value) ? value.map(String) : [];
  const limit = Math.min(base.maxItems ?? MAX_SYMBOL_LIST, MAX_SYMBOL_LIST);
  const [draft, setDraft] = useState("");
  const [pasteText, setPasteText] = useState<string | null>(null);
  const [notice, setNotice] = useState<string | null>(null);
  const [showAll, setShowAll] = useState(false);
  const [confirmClear, setConfirmClear] = useState(false);

  const pending = pasteText !== null ? "请先加入或取消识别到的代码" : draft.trim() ? "输入框中还有未添加的代码" : null;
  useEffect(() => {
    onPending(pending);
    // 字段改为「不设置」等情况会卸载控件，不能留下无处可改的阻塞
    return () => onPending(null);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 只在内容变化时上报
  }, [pending]);

  const check = checkSymbol(draft);
  const isSingle = splitSymbolText(draft).length <= 1;

  function commitDraft(): void {
    if (!isSingle) {
      setPasteText(draft);
      setDraft("");
      return;
    }
    if (check.kind === "empty") return;
    if (check.kind === "invalid") {
      setNotice(check.message);
    } else if (symbols.includes(check.symbol)) {
      setNotice(`${check.symbol} 已在列表中`);
      setDraft("");
    } else if (symbols.length >= limit) {
      setNotice(`最多 ${limit} 个，请先删减`);
    } else {
      setNotice(null);
      setDraft("");
      onChange([...symbols, check.symbol]);
    }
  }

  function handlePaste(e: ClipboardEvent<HTMLInputElement>): void {
    // 单行输入框会丢弃换行，把两行代码粘成一串，所以直接读取剪贴板原文
    const text = e.clipboardData.getData("text");
    if (splitSymbolText(text).length < 2) return;
    e.preventDefault();
    setNotice(null);
    setPasteText(`${draft} ${text}`);
    setDraft("");
  }

  function handleKeyDown(e: KeyboardEvent<HTMLInputElement>): void {
    if (e.key !== "Enter" || e.nativeEvent.isComposing) return;
    e.preventDefault();
    commitDraft();
  }

  // 出错的代码始终可见
  const visible = symbols
    .map((symbol, idx) => ({ symbol, idx }))
    .filter(({ idx }) => showAll || idx < COLLAPSED_SYMBOLS || invalidItems.has(idx));
  const hiddenCount = symbols.length - visible.length;

  return (
    <div className="b10-symbol-list">
      <div className="b10-actions">
        <span className="b10-hint">
          已添加 {symbols.length} / {limit}
        </span>
        {symbols.length > 0 && (
          <Button
            size="sm"
            variant="ghost"
            onBlur={() => setConfirmClear(false)}
            onClick={() => {
              if (confirmClear) onChange([]);
              setConfirmClear(!confirmClear);
            }}
          >
            {confirmClear ? `确认清空 ${symbols.length} 个？` : "清空"}
          </Button>
        )}
      </div>
      {symbols.length > 0 && (
        <div className="b10-actions">
          {visible.map(({ symbol, idx }) => (
            <Tag key={`${symbol}-${idx}`} tone={invalidItems.has(idx) ? "danger" : "default"}>
              <SymbolLabel symbol={symbol} />{" "}
              <button
                type="button"
                className="b10-tag-remove"
                aria-label={`移除 ${symbol}`}
                onClick={() => onChange(symbols.filter((_, i) => i !== idx))}
              >
                ×
              </button>
            </Tag>
          ))}
          {hiddenCount > 0 && (
            <Button size="sm" variant="ghost" onClick={() => setShowAll(true)}>
              显示其余 {hiddenCount} 个
            </Button>
          )}
        </div>
      )}
      {pasteText !== null ? (
        <SymbolPastePreview
          paste={parseSymbolPaste(pasteText, symbols)}
          room={limit - symbols.length}
          onCancel={() => setPasteText(null)}
          onAccept={(paste) => {
            setPasteText(null);
            setDraft(paste.invalid.join(" "));
            setNotice(paste.invalid.length > 0 ? "无法识别的代码留在输入框中，请修改后再添加" : null);
            if (paste.additions.length > 0) onChange([...symbols, ...paste.additions]);
          }}
        />
      ) : (
        <>
          <div className="b10-actions">
            <input
              type="text"
              className="mono b10-grow"
              aria-label={`添加 ${label}`}
              placeholder="输入代码后回车，或粘贴多个（逗号、空格、换行分隔）"
              autoComplete="off"
              spellCheck={false}
              value={draft}
              onChange={(e) => {
                setNotice(null);
                setDraft(typedSymbolText(e));
              }}
              onPaste={handlePaste}
              onKeyDown={handleKeyDown}
            />
            <Button size="sm" disabled={!draft.trim()} onClick={commitDraft}>
              <SymbolText>{isSingle && check.kind === "suggest" ? `添加 ${check.symbol}` : "添加"}</SymbolText>
            </Button>
          </div>
          {notice ? (
            <span className="b10-hint warn">
              <SymbolText>{notice}</SymbolText>
            </span>
          ) : (
            isSingle &&
            (check.kind === "suggest" ? <span className="b10-hint">{check.message}</span> : <SymbolEcho value={draft} />)
          )}
        </>
      )}
      {heldSymbols.length > 0 && (
        <HeldSymbolPicker
          heldSymbols={heldSymbols}
          symbols={symbols}
          room={limit - symbols.length}
          onChange={onChange}
        />
      )}
    </div>
  );
}

export function SymbolPastePreview({
  paste,
  room,
  onAccept,
  onCancel,
}: {
  paste: SymbolPaste;
  /** 还能加入的数量 */
  room: number;
  onAccept: (paste: SymbolPaste) => void;
  onCancel: () => void;
}): ReactNode {
  const { additions, suggested, duplicates, invalid } = paste;
  const over = additions.length - room;
  const ready = additions.filter((s) => !suggested.some((x) => x.symbol === s));
  return (
    <div className="b10-section" role="group" aria-label="粘贴预览">
      {ready.length > 0 && (
        <div>
          可直接加入 {ready.length} 个：
          <span className="mono">
            <SymbolText>{ready.join("、")}</SymbolText>
          </span>
        </div>
      )}
      {suggested.length > 0 && (
        <div>
          待确认后缀 {suggested.length} 个：
          <span className="mono">
            <SymbolText>{suggested.map((s) => `${s.raw} → ${s.symbol}`).join("、")}</SymbolText>
          </span>
        </div>
      )}
      {duplicates.length > 0 && (
        <div className="muted">
          重复，将跳过 {duplicates.length} 个：
          <span className="mono">
            <SymbolText>{duplicates.join("、")}</SymbolText>
          </span>
        </div>
      )}
      {invalid.length > 0 && (
        <div className="b10-hint warn">
          无法识别 {invalid.length} 个：<span className="mono">{invalid.join("、")}</span>
        </div>
      )}
      {over > 0 && <div className="b10-hint warn">超出上限 {over} 个，请先删减</div>}
      <div className="b10-actions">
        <Button size="sm" variant="primary" disabled={over > 0} onClick={() => onAccept(paste)}>
          {additions.length > 0 ? `加入 ${additions.length} 个` : "返回修改"}
        </Button>
        <Button size="sm" onClick={onCancel}>
          取消
        </Button>
      </div>
    </div>
  );
}
