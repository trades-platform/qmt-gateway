/* 触发规则编辑：0～8 条规则。定点与周期各自带日期条件，日终对账后没有其他设置。 */

import { Fragment, type ReactNode } from "react";

import type { RuleDays } from "../../api/workers";
import { Button } from "../../ui/Button";
import { Segmented } from "../../ui/Segmented";
import { Select } from "../../ui/Select";

import {
  addTime,
  HOURS,
  MAX_RULES,
  MINUTES,
  newRule,
  nextTime,
  nextWindow,
  normalizeTime,
  sameWindows,
  splitTime,
  type DateMode,
  type IntervalUnit,
  type RuleDraft,
  type TimeWindow,
} from "./ruleDraft";

const KINDS = [
  { value: "times" as const, label: "定点" },
  { value: "every" as const, label: "周期" },
  { value: "eod" as const, label: "日终对账后" },
];
const UNITS = [
  { value: "s", label: "秒" },
  { value: "m", label: "分钟" },
  { value: "h", label: "小时" },
];
const DAYS = [
  { value: "all", label: "每天" },
  { value: "trading", label: "仅交易日" },
  { value: "closed", label: "仅休市日" },
];
const DATE_MODES = [
  { value: "any", label: "不限日期" },
  { value: "weekdays", label: "每周几" },
  { value: "month_days", label: "每月几号" },
];
const WEEKDAYS = [..."一二三四五六日"].map((c, i) => ({ value: i + 1, label: `周${c}` }));
const MONTH_DAYS = [...Array.from({ length: 31 }, (_, i) => ({ value: i + 1, label: String(i + 1) })), { value: -1, label: "月末" }];

const TIME_PRESETS = [
  { label: "盘前", time: "09:15" },
  { label: "开盘", time: "09:30" },
  { label: "午休", time: "11:35" },
  { label: "尾盘", time: "14:55" },
  { label: "盘后", time: "15:05" },
  { label: "收盘巡检", time: "15:45" },
];
const WINDOW_PRESETS: readonly { label: string; range?: string; title: string; windows: TimeWindow[] }[] = [
  { label: "A 股交易时段", title: "时段设为 09:30–11:30、13:00–15:00", windows: [["09:30", "11:30"], ["13:00", "15:00"]] },
  { label: "盘中连续", range: "09:30–15:00", title: "时段设为 09:30–15:00，含午间休市", windows: [["09:30", "15:00"]] },
  { label: "盘后", range: "15:05–17:00", title: "时段设为 15:05–17:00", windows: [["15:05", "17:00"]] },
  { label: "全天", title: "清空时段", windows: [] },
];

const optionsOf = (values: readonly string[]): { value: string; label: string }[] =>
  values.map((v) => ({ value: v, label: v }));
const HOUR_OPTIONS = optionsOf(HOURS);
const MINUTE_OPTIONS = optionsOf(MINUTES);
const UNSET = { value: "", label: "--" };

interface TimeField {
  label: string;
  value: string;
  onChange: (v: string) => void;
}

/** 24 小时制的「时 : 分」，不受浏览器语言影响。 */
function TimeSelect({ label, value, onChange }: TimeField): ReactNode {
  const [h, m] = splitTime(value);
  const pick = (hour: string, minute: string): void => onChange(`${hour || "00"}:${minute || "00"}`);
  return (
    <span className="wk-clock" role="group" aria-label={label}>
      <Select
        ariaLabel={`${label} 时`}
        options={h ? HOUR_OPTIONS : [UNSET, ...HOUR_OPTIONS]}
        value={h}
        onChange={(v) => pick(v, m)}
      />
      <span className="wk-colon">:</span>
      <Select
        ariaLabel={`${label} 分`}
        options={m ? MINUTE_OPTIONS : [UNSET, ...MINUTE_OPTIONS]}
        value={m}
        onChange={(v) => pick(h, v)}
      />
    </span>
  );
}

/** 一个时刻，或一个时段的开始与结束，连同删除按钮合成一个控件。 */
function TimeCapsule({
  fields,
  removeLabel,
  onRemove,
}: {
  fields: readonly TimeField[];
  removeLabel: string;
  onRemove: () => void;
}): ReactNode {
  const bad = fields.filter((f) => splitTime(f.value).includes(""));
  return (
    <span className="wk-item">
      <span className="wk-cap mono" data-invalid={bad.length > 0 || undefined}>
        {fields.map((f, i) => (
          <Fragment key={f.label}>
            {i > 0 && (
              <span className="wk-arrow" aria-hidden="true">
                →
              </span>
            )}
            <TimeSelect {...f} />
          </Fragment>
        ))}
        <button type="button" className="wk-remove" aria-label={removeLabel} title={removeLabel} onClick={onRemove}>
          ×
        </button>
      </span>
      {bad.map((f) => (
        <span key={f.label} className="b10-hint warn">
          {f.value ? `「${f.value}」无效，请重新选择` : "请选择时间"}
        </span>
      ))}
    </span>
  );
}

function Row({ label, children }: { label: string; children: ReactNode }): ReactNode {
  return (
    <>
      <span className="wk-label">{label}</span>
      <div className="wk-line">{children}</div>
    </>
  );
}

function Presets({
  label,
  items,
}: {
  label: string;
  items: readonly { label: string; time?: string; title: string; on: boolean; apply: () => void }[];
}): ReactNode {
  return (
    <div className="wk-chips" role="group" aria-label={label}>
      {items.map((p) => (
        <button
          key={p.label}
          type="button"
          title={p.title}
          // 不用 disabled，否则点击后会丢失键盘焦点
          aria-disabled={p.on || undefined}
          className={p.on ? "active" : undefined}
          onClick={() => {
            if (!p.on) p.apply();
          }}
        >
          {p.label}
          {p.time && <> <span className="mono">{p.time}</span></>}
        </button>
      ))}
    </div>
  );
}

function DayPicker({
  options,
  value,
  onChange,
  label,
  className,
}: {
  options: readonly { value: number; label: string }[];
  value: readonly number[];
  onChange: (next: number[]) => void;
  label: string;
  className: string;
}): ReactNode {
  return (
    <div className={`wk-days ${className}`} role="group" aria-label={label}>
      {options.map((o) => {
        const on = value.includes(o.value);
        return (
          <button
            key={o.value}
            type="button"
            aria-pressed={on}
            className={on ? "active" : undefined}
            onClick={() => onChange(on ? value.filter((v) => v !== o.value) : [...value, o.value])}
          >
            {o.label}
          </button>
        );
      })}
    </div>
  );
}

function RuleRow({
  rule,
  index,
  onChange,
  onRemove,
}: {
  rule: RuleDraft;
  index: number;
  onChange: (next: RuleDraft) => void;
  onRemove: () => void;
}): ReactNode {
  const set = (patch: Partial<RuleDraft>): void => onChange({ ...rule, ...patch });
  const setWindow = (i: number, side: 0 | 1, v: string): void =>
    set({ windows: rule.windows.map((w, j) => (j !== i ? w : side === 0 ? [v, w[1]] : [w[0], v])) });
  const name = `规则 ${index + 1}`;
  return (
    <fieldset className="wk-rule" aria-label={`第 ${index + 1} 条规则`}>
      <div className="wk-rule-head">
        <span className="wk-no">{name}</span>
        <Segmented ariaLabel={`${name} 触发方式`} options={KINDS} value={rule.kind} onChange={(kind) => set({ kind })} />
        <button type="button" className="wk-remove-rule" onClick={onRemove}>
          删除规则
        </button>
      </div>
      <div className="wk-rule-body">
        {rule.kind === "eod" && (
          <Row label="说明">
            <span className="b10-hint">交易日的日终对账完成且至少一个账户成功后触发，每天最多一次</span>
          </Row>
        )}
        {rule.kind === "times" && (
          <>
            <Row label="时刻">
              {rule.times.map((t, i) => (
                <TimeCapsule
                  key={i}
                  fields={[
                    {
                      label: `${name} 时刻 ${i + 1}`,
                      value: t,
                      onChange: (v) => set({ times: rule.times.map((x, j) => (j === i ? v : x)) }),
                    },
                  ]}
                  removeLabel={`删除时刻 ${t || i + 1}`}
                  onRemove={() => set({ times: rule.times.filter((_, j) => j !== i) })}
                />
              ))}
              <button type="button" className="wk-add" onClick={() => set({ times: [...rule.times, nextTime(rule.times)] })}>
                + 时刻
              </button>
            </Row>
            <Row label="快捷">
              <Presets
                label={`${name} 快捷添加时刻`}
                items={TIME_PRESETS.map(({ label, time }) => {
                  const on = rule.times.some((t) => normalizeTime(t) === time);
                  return {
                    label,
                    time,
                    title: on ? "已添加" : `添加 ${time}`,
                    on,
                    apply: () => set({ times: addTime(rule.times, time) }),
                  };
                })}
              />
            </Row>
          </>
        )}
        {rule.kind === "every" && (
          <>
            <Row label="频率">
              <span className="wk-cap">
                <span className="wk-prefix">每</span>
                <input
                  type="text"
                  inputMode="numeric"
                  className="mono"
                  aria-label={`${name} 间隔`}
                  value={rule.every}
                  onChange={(e) => set({ every: e.target.value })}
                />
                <Select
                  ariaLabel={`${name} 间隔单位`}
                  options={UNITS}
                  value={rule.unit}
                  onChange={(unit) => set({ unit: unit as IntervalUnit })}
                />
              </span>
              <span className="b10-hint">从时段起点推算；没有时段时为全天</span>
            </Row>
            <Row label="时段">
              {rule.windows.map(([a, b], i) => (
                <TimeCapsule
                  key={i}
                  fields={[
                    { label: `${name} 时段 ${i + 1} 开始`, value: a, onChange: (v) => setWindow(i, 0, v) },
                    { label: `${name} 时段 ${i + 1} 结束`, value: b, onChange: (v) => setWindow(i, 1, v) },
                  ]}
                  removeLabel={`删除时段 ${i + 1}`}
                  onRemove={() => set({ windows: rule.windows.filter((_, j) => j !== i) })}
                />
              ))}
              <button
                type="button"
                className="wk-add"
                onClick={() => set({ windows: [...rule.windows, nextWindow(rule.windows)] })}
              >
                + 时段
              </button>
            </Row>
            <Row label="常用">
              <Presets
                label={`${name} 常用时段，替换已有时段`}
                items={WINDOW_PRESETS.map((p) => ({
                  label: p.label,
                  time: p.range,
                  title: p.title,
                  on: sameWindows(rule.windows, p.windows),
                  apply: () => set({ windows: p.windows }),
                }))}
              />
            </Row>
          </>
        )}
        {rule.kind !== "eod" && (
          <Row label="日期">
            <span className="wk-cap">
              <Select
                ariaLabel={`${name} 交易日条件`}
                options={DAYS}
                value={rule.days}
                onChange={(days) => set({ days: days as RuleDays })}
              />
              <Select
                ariaLabel={`${name} 日期条件`}
                options={DATE_MODES}
                value={rule.dateMode}
                onChange={(m) => set({ dateMode: m as DateMode })}
              />
            </span>
            {rule.dateMode === "weekdays" && (
              <DayPicker
                label="周几"
                className="wk-week"
                options={WEEKDAYS}
                value={rule.weekdays}
                onChange={(weekdays) => set({ weekdays })}
              />
            )}
            {rule.dateMode === "month_days" && (
              <DayPicker
                label="几号"
                className="wk-month"
                options={MONTH_DAYS}
                value={rule.monthDays}
                onChange={(monthDays) => set({ monthDays })}
              />
            )}
          </Row>
        )}
      </div>
    </fieldset>
  );
}

export function RulesEditor({
  rules,
  onChange,
}: {
  rules: readonly RuleDraft[];
  onChange: (next: RuleDraft[]) => void;
}): ReactNode {
  return (
    <div className="sd-stack">
      {rules.length === 0 && <div className="b10-hint">没有触发规则，任务只能手动运行。</div>}
      {rules.map((r, i) => (
        <RuleRow
          key={r.key}
          rule={r}
          index={i}
          onChange={(next) => onChange(rules.map((x) => (x.key === r.key ? next : x)))}
          onRemove={() => onChange(rules.filter((x) => x.key !== r.key))}
        />
      ))}
      <div className="b10-actions">
        <Button size="sm" disabled={rules.length >= MAX_RULES} onClick={() => onChange([...rules, newRule()])}>
          + 添加规则
        </Button>
        <span className="b10-hint">最多 {MAX_RULES} 条，可混用定点与周期；同一时刻只执行一次</span>
      </div>
    </div>
  );
}
