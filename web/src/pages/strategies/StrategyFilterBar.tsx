/* 策略列表的范围页签与筛选栏。选中的条件在原位变蓝并出现 ×，不另起一行重复显示。 */

import type { KeyboardEvent, MouseEvent, ReactNode, RefObject } from "react";

import { Button } from "../../ui/Button";
import { Select, type SelectOption } from "../../ui/Select";

import { STRATEGY_KIND_SHORT, STRATEGY_MODE_OPTIONS } from "./helpers";
import {
  DEFAULT_STRATEGY_FILTER,
  hasActiveFilter,
  UNASSIGNED_ACCOUNT,
  withScope,
  type StrategyFilter,
  type StrategyFilterMeta,
  type StrategyScope,
} from "./strategyFilter";

const SCOPES: readonly { id: StrategyScope; label: string }[] = [
  { id: "active", label: "使用中" },
  { id: "archived", label: "已归档" },
  { id: "all", label: "全部" },
];

const STATUSES: readonly { id: StrategyFilter["status"]; label: string; alert?: boolean }[] = [
  { id: "", label: "全部" },
  { id: "running", label: "运行中" },
  { id: "idle", label: "未运行" },
  { id: "problem", label: "异常", alert: true },
  { id: "risk_paused", label: "风控已暂停", alert: true },
];

const ALL_OPTION: SelectOption = { value: "", label: "全部" };

interface FilterProps {
  filter: StrategyFilter;
  meta: StrategyFilterMeta;
  onChange: (f: StrategyFilter) => void;
}

export function StrategyScopeTabs({ filter, meta, onChange }: FilterProps): ReactNode {
  return (
    <div className="strategy-scope" role="group" aria-label="范围">
      {SCOPES.map(({ id, label }) => (
        <button
          key={id}
          type="button"
          aria-pressed={filter.scope === id}
          onClick={() => onChange(withScope(filter, id))}
        >
          {label} <span className="strategy-count">{meta.scope[id]}</span>
        </button>
      ))}
    </div>
  );
}

function FilterSelect({
  label,
  value,
  options,
  onChange,
}: {
  label: string;
  value: string;
  options: readonly SelectOption[];
  onChange: (v: string) => void;
}): ReactNode {
  // 轮询后已选的值可能不再存在：保留并标明，不悄悄改成全部
  const known = options.some((o) => o.value === value);

  function clear(e: MouseEvent<HTMLButtonElement>): void {
    e.currentTarget.parentElement?.querySelector("select")?.focus();
    onChange("");
  }

  return (
    <span className="strategy-filter-select" data-active={value !== "" || undefined}>
      <span aria-hidden="true">{label}</span>
      <Select
        ariaLabel={`按${label}筛选`}
        options={known ? options : [...options, { value, label: `${value}（无匹配）` }]}
        value={value}
        onChange={onChange}
      />
      {value !== "" && (
        <button type="button" className="strategy-filter-clear" aria-label={`清除${label}筛选`} onClick={clear}>
          ×
        </button>
      )}
    </span>
  );
}

export function StrategyFilterBar({
  filter,
  meta,
  shown,
  searchRef,
  onChange,
  onReset,
}: FilterProps & {
  /** 当前显示的策略数 */
  shown: number;
  searchRef: RefObject<HTMLInputElement>;
  onReset: () => void;
}): ReactNode {
  const set = (patch: Partial<StrategyFilter>): void => onChange({ ...filter, ...patch });

  const modeOptions = [ALL_OPTION, ...STRATEGY_MODE_OPTIONS.map(({ value, label }) => ({ value, label }))];
  if (meta.modes.has("none") || filter.mode === "none") modeOptions.push({ value: "none", label: "未指定" });

  const kindOptions = [ALL_OPTION, ...Object.entries(STRATEGY_KIND_SHORT).map(([value, label]) => ({ value, label }))];
  if (meta.kinds.has("none") || filter.kind === "none") kindOptions.push({ value: "none", label: "未配置" });

  const accountOptions = [
    ALL_OPTION,
    ...[...meta.accounts]
      .filter((a) => a !== UNASSIGNED_ACCOUNT)
      .sort((a, b) => a.localeCompare(b, "zh-CN", { numeric: true }))
      .map((a) => ({ value: a, label: a })),
  ];
  if (meta.accounts.has(UNASSIGNED_ACCOUNT) || filter.account === UNASSIGNED_ACCOUNT) {
    accountOptions.push({ value: UNASSIGNED_ACCOUNT, label: "未分配账户" });
  }

  function clearQuery(): void {
    set({ query: "" });
    searchRef.current?.focus();
  }

  function onSearchKeyDown(e: KeyboardEvent<HTMLInputElement>): void {
    // 输入法组字时 Esc 用来取消组字
    if (e.key !== "Escape" || e.nativeEvent.isComposing || filter.query === "") return;
    e.stopPropagation();
    clearQuery();
  }

  return (
    <div className="strategy-filter-bar">
      <div className="strategy-filter-status">
        {filter.scope === "archived" ? (
          <span className="muted">归档策略保留配置与收益，可在详情页取消归档</span>
        ) : (
          <div className="strategy-status-group" role="group" aria-label="运行状态">
            {STATUSES.filter(
              ({ id }) => id !== "risk_paused" || meta.status.risk_paused > 0 || filter.status === "risk_paused",
            ).map(({ id, label, alert }) => (
              <button
                key={id}
                type="button"
                aria-pressed={filter.status === id}
                data-alert={(alert && meta.status[id] > 0) || undefined}
                onClick={() => set({ status: id })}
              >
                {label} <span className="strategy-count">{meta.status[id]}</span>
              </button>
            ))}
          </div>
        )}
        {meta.hiddenProblems > 0 && (
          <Button
            size="sm"
            variant="danger"
            onClick={() => onChange({ ...DEFAULT_STRATEGY_FILTER, status: "problem" })}
          >
            {meta.hiddenProblems} 个异常策略未显示
          </Button>
        )}
      </div>
      <div className="strategy-filter-query" role="search" aria-label="筛选策略">
        {hasActiveFilter(filter) && (
          <>
            <span className="strategy-filter-result" aria-live="polite">
              {shown} / {meta.scope[filter.scope]}
            </span>
            <Button size="sm" variant="ghost" onClick={onReset}>
              重置筛选
            </Button>
          </>
        )}
        <span className="strategy-filter-search">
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
            ref={searchRef}
            type="text"
            inputMode="search"
            autoComplete="off"
            aria-label="搜索策略"
            placeholder="搜索名称、ID 或策略入口"
            value={filter.query}
            onChange={(e) => set({ query: e.target.value })}
            onKeyDown={onSearchKeyDown}
          />
          {filter.query !== "" && (
            <button type="button" className="strategy-filter-clear" aria-label="清空搜索" onClick={clearQuery}>
              ×
            </button>
          )}
        </span>
        <FilterSelect
          label="模式"
          value={filter.mode}
          options={modeOptions}
          onChange={(v) => set({ mode: v as StrategyFilter["mode"] })}
        />
        {(meta.kinds.size > 1 || filter.kind !== "") && (
          <FilterSelect
            label="托管方式"
            value={filter.kind}
            options={kindOptions}
            onChange={(v) => set({ kind: v as StrategyFilter["kind"] })}
          />
        )}
        {(meta.accounts.size > 1 || filter.account !== "") && (
          <FilterSelect
            label="账户"
            value={filter.account}
            options={accountOptions}
            onChange={(v) => set({ account: v })}
          />
        )}
      </div>
    </div>
  );
}
