/* 概览用的核心参数：标的代码、标记为 primary 的参数，以及周期。 */

import type { ParamsFieldSchema, StrategyEntrySchema } from "../../../api/strategies";
import {
  configValueText,
  isSecretFieldSchema,
  partitionParamsByGroup,
  resolveParamsSchema,
  unwrapFieldSchema,
} from "../helpers";
import { choicesOf, PERIOD_LABELS } from "../paramWidgets";

/** 策略没有声明控件类型，或策略定义还没加载出来时，按常用字段名识别。 */
const SYMBOL_NAMES = ["symbol", "symbols", "code", "codes", "code_list", "stock_code", "stock_codes"];
const PERIOD_NAME = "period";

export interface CoreParam {
  key: string;
  label: string;
  /** 标的字段逐个列出代码；其他参数为 null */
  symbols: string[] | null;
  text: string;
}

function symbolsOf(key: string, base: ParamsFieldSchema, value: unknown): string[] | null {
  const widget = base["x-qgw-widget"];
  if (widget !== "symbol" && widget !== "symbol-list" && !SYMBOL_NAMES.includes(key)) return null;
  const list = Array.isArray(value) ? value : [value];
  return list.every((v): v is string => typeof v === "string" && v !== "") ? [...new Set(list)] : null;
}

function paramText(base: ParamsFieldSchema, isPeriod: boolean, value: unknown): string {
  const choice = choicesOf(base, isPeriod ? PERIOD_LABELS : {}).find((c) => c.raw === value);
  const text = choice?.label ?? (isPeriod ? PERIOD_LABELS[String(value)] : undefined) ?? configValueText(value);
  return base["x-qgw-unit"] && text !== "-" ? `${text} ${base["x-qgw-unit"]}` : text;
}

/** 按「标的在前、其余按声明顺序」返回；配置里没有的参数用策略定义中的默认值。 */
export function coreParams(config: Record<string, unknown>, entry: StrategyEntrySchema | undefined): CoreParam[] {
  const raw = config.params;
  const params = raw && typeof raw === "object" ? (raw as Record<string, unknown>) : {};
  const schema = resolveParamsSchema(entry?.params_schema);
  const secrets = new Set(entry?.secret_ref_fields ?? []);
  const baseOf = (key: string): ParamsFieldSchema => unwrapFieldSchema(schema.properties[key], schema.defs).base;
  const isPeriod = (key: string): boolean => key === PERIOD_NAME || baseOf(key)["x-qgw-widget"] === "period";

  const all = [...new Set([...Object.keys(schema.properties), ...Object.keys(params)])];
  const picked = new Set([
    ...partitionParamsByGroup(schema).primary,
    ...all.filter((k) => SYMBOL_NAMES.includes(k) || isPeriod(k)),
  ]);
  const out: CoreParam[] = [];
  for (const key of picked) {
    const base = baseOf(key);
    const value = params[key] ?? schema.properties[key]?.default;
    if (value === undefined || isSecretFieldSchema(key, schema.properties[key], secrets)) continue;
    out.push({
      key,
      label: schema.properties[key]?.title ?? base.title ?? key,
      symbols: symbolsOf(key, base, value),
      text: paramText(base, isPeriod(key), value),
    });
  }
  return out.sort((a, b) => Number(b.symbols !== null) - Number(a.symbols !== null));
}
