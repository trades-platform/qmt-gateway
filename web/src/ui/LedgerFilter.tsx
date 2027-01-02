/* 台账类页面共用的范围页签、快捷筛选与搜索框（策略列表、共享成员台账）。 */

import type { KeyboardEvent, ReactNode, RefObject } from "react";

export interface LedgerOption<T extends string> {
  id: T;
  label: string;
  count: number;
  title?: string;
  /** 数量大于 0 时加红点 */
  alert?: boolean;
  disabled?: boolean;
}

interface OptionsProps<T extends string> {
  ariaLabel: string;
  options: readonly LedgerOption<T>[];
  value: T;
  onChange: (id: T) => void;
}

function OptionButtons<T extends string>({
  className,
  ariaLabel,
  options,
  value,
  onChange,
}: OptionsProps<T> & { className: string }): ReactNode {
  return (
    <div className={className} role="group" aria-label={ariaLabel}>
      {options.map(({ id, label, count, title, alert, disabled }) => (
        <button
          key={id}
          type="button"
          title={title}
          disabled={disabled}
          aria-pressed={value === id}
          data-alert={(alert && count > 0) || undefined}
          onClick={() => onChange(id)}
        >
          {label} <span className="ledger-count">{count}</span>
        </button>
      ))}
    </div>
  );
}

export function ScopeTabs<T extends string>(props: OptionsProps<T>): ReactNode {
  return <OptionButtons className="ledger-scope" {...props} />;
}

export function QuickFilters<T extends string>(props: OptionsProps<T>): ReactNode {
  return <OptionButtons className="ledger-quick" {...props} />;
}

export function LedgerSearch({
  value,
  onChange,
  inputRef,
  ariaLabel,
  placeholder,
}: {
  value: string;
  onChange: (v: string) => void;
  inputRef: RefObject<HTMLInputElement>;
  ariaLabel: string;
  placeholder: string;
}): ReactNode {
  function clear(): void {
    onChange("");
    inputRef.current?.focus();
  }

  function onKeyDown(e: KeyboardEvent<HTMLInputElement>): void {
    // 输入法组字时 Esc 用来取消组字
    if (e.key !== "Escape" || e.nativeEvent.isComposing || value === "") return;
    e.stopPropagation();
    clear();
  }

  return (
    <span className="ledger-filter-search">
      <svg
        viewBox="0 0 16 16"
        width="14"
        height="14"
        fill="none"
        stroke="currentColor"
        strokeWidth="1.4"
        aria-hidden="true"
      >
        <circle cx="7" cy="7" r="4.5" />
        <path d="m10.5 10.5 3 3" />
      </svg>
      <input
        ref={inputRef}
        type="text"
        inputMode="search"
        autoComplete="off"
        aria-label={ariaLabel}
        placeholder={placeholder}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        onKeyDown={onKeyDown}
      />
      {value !== "" && (
        <button type="button" className="ledger-filter-clear" aria-label="清空搜索" onClick={clear}>
          ×
        </button>
      )}
    </span>
  );
}
