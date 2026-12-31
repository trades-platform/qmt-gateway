/* Schema 驱动的策略参数双模表单（表单模式 / JSON 源码双向切换，含秘钥引用、可空、嵌套对象与未知字段清理）。 */

import { Fragment, useEffect, useRef, useState, type FocusEvent, type ReactNode } from "react";

import type { ParamsFieldSchema, StrategyEntrySchema } from "../../api/strategies";
import type { AccountView } from "../../api/types";
import { Button } from "../../ui/Button";
import { Tag } from "../../ui/Tag";

import {
  extractEnvVarName,
  formatEnvRef,
  isSecretFieldSchema,
  isValidEnvVarName,
  partitionParamsByGroup,
  resolveParamsSchema,
  unwrapFieldSchema,
  validateParamsAgainstSchema,
  type ParamGroup,
} from "./helpers";
import type { HeldSymbol } from "./linkage";
import { findWidget } from "./paramWidgets";

export interface ParamsFormProps {
  entrySchema: StrategyEntrySchema | undefined;
  value: Record<string, unknown>;
  rawJsonText: string;
  mode: "form" | "json";
  allowedAccounts: string[];
  envPassthrough: string[];
  isEditMode: boolean;
  onModeChange: (nextMode: "form" | "json") => void;
  onChangeValue: (nextVal: Record<string, unknown>, nextJson: string) => void;
  onChangeRawJson: (nextJson: string) => void;
  onDraftErrorsChange?: (hasErrors: boolean) => void;
  externalErrors?: Record<string, string>;
  switchNotice?: string | null;
  /** 只渲染这些分区；其余分区由调用方用 `ParamsFields` 放在别处 */
  groups?: readonly ParamGroup[];
  /** 点过提交后显示所有字段的错误，此前只显示离开过的字段 */
  submitAttempted?: boolean;
  heldSymbols?: readonly HeldSymbol[];
  followedAccount?: FollowedAccount | null;
  /** 账户的名称与类型，供账户列表控件显示和筛选 */
  accountInfos?: readonly AccountView[];
  /** 参数属于什么，用于界面文字 */
  subject?: string;
}

/** 自动跟随唯一授权账户的字段，只读显示。 */
export interface FollowedAccount {
  key: string;
  account: string;
  /** 已保存的旧值，与授权账户不同时提示将被替换 */
  replaces: string | null;
}

function suffixUnitHint(fieldName: string, description: string | undefined, unit: string | undefined): string | null {
  if (unit) return `单位：${unit}`;
  const desc = description ?? "";
  if (fieldName.endsWith("_e4") && !desc.includes("万分之一") && !desc.includes("10000")) {
    return "单位提示：万分之一元（10000 表示 1.0000 元）";
  }
  if (fieldName.endsWith("_us") && !desc.includes("微秒")) {
    return "单位提示：微秒（1000000 表示 1 秒）";
  }
  if (fieldName.endsWith("_bp") && !desc.includes("基点")) {
    return "单位提示：基点（10000 表示 100%）";
  }
  if (fieldName.endsWith("_ppm") && !desc.includes("百万分比")) {
    return "单位提示：百万分比（100 表示万分之 1）";
  }
  return null;
}

function parseStrictNumericInput(
  raw: string,
  kind: "integer" | "number",
  nullable: boolean,
  optionalWithDefault = false,
): { ok: true; value: number | null | undefined } | { ok: false; error: string } {
  const t = raw.trim();
  if (t === "") {
    if (nullable) return { ok: true, value: null };
    if (optionalWithDefault) return { ok: true, value: undefined };
    return { ok: false, error: kind === "integer" ? "该项为必填整数，请输入有效整数" : "该项为必填数值，请输入有效数字" };
  }
  if (kind === "integer") {
    if (!/^-?\d+$/.test(t)) {
      return { ok: false, error: "请输入有效整数（不支持小数或非数字字符）" };
    }
    const n = Number(t);
    if (!Number.isSafeInteger(n)) {
      return { ok: false, error: "整数超出安全范围" };
    }
    return { ok: true, value: n };
  }
  const n = Number(t);
  if (!Number.isFinite(n)) {
    return { ok: false, error: "请输入有效数值" };
  }
  return { ok: true, value: n };
}

function defaultNonNullValue(
  rawSpec: ParamsFieldSchema,
  defs: Record<string, ParamsFieldSchema>,
  isSecret: boolean,
): unknown {
  const { base } = unwrapFieldSchema(rawSpec, defs);
  if (rawSpec.default !== undefined && rawSpec.default !== null) return rawSpec.default;
  if (isSecret) return "";
  if (Array.isArray(base.enum) && base.enum.length > 0) return base.enum[0];
  if (base.type === "integer" || base.type === "number") return 0;
  if (base.type === "boolean") return false;
  if (base.type === "array") return [];
  if (base.type === "object") return {};
  return "";
}

export interface ParamsFieldsProps {
  entrySchema: StrategyEntrySchema | undefined;
  value: Record<string, unknown>;
  groups: readonly ParamGroup[];
  allowedAccounts: string[];
  envPassthrough: string[];
  isEditMode: boolean;
  onChange: (next: Record<string, unknown>) => void;
  onDraftErrorsChange?: (hasErrors: boolean) => void;
  externalErrors?: Record<string, string>;
  submitAttempted?: boolean;
  /** 所选账户的未分配持仓，供代码控件选择 */
  heldSymbols?: readonly HeldSymbol[];
  followedAccount?: FollowedAccount | null;
  /** 账户的名称与类型，供账户列表控件显示和筛选 */
  accountInfos?: readonly AccountView[];
  subject?: string;
}

function without(map: Record<string, string>, key: string): Record<string, string> {
  if (!(key in map)) return map;
  const next = { ...map };
  delete next[key];
  return next;
}

/** 渲染 Schema 中指定分区的字段；Schema 没有声明的字段不会出现。 */
export function ParamsFields({
  entrySchema,
  value,
  groups,
  allowedAccounts,
  envPassthrough,
  isEditMode,
  onChange,
  onDraftErrorsChange,
  externalErrors = {},
  submitAttempted = false,
  heldSymbols = [],
  followedAccount = null,
  accountInfos = [],
  subject = "策略",
}: ParamsFieldsProps): ReactNode {
  const resolved = resolveParamsSchema(entrySchema?.params_schema);
  const partition = partitionParamsByGroup(resolved);
  const secretFields = new Set(entrySchema?.secret_ref_fields ?? []);

  const [numDrafts, setNumDrafts] = useState<Record<string, string>>({});
  const [arrayInputs, setArrayInputs] = useState<Record<string, string>>({});
  const [jsonFieldDrafts, setJsonFieldDrafts] = useState<Record<string, string>>({});
  // 尚未写入 value 的无效输入，会阻止提交
  const [draftErrors, setDraftErrors] = useState<Record<string, string>>({});
  const [pendingInputs, setPendingInputs] = useState<Record<string, string>>({});
  const [arrayErrors, setArrayErrors] = useState<Record<string, string>>({});
  // 重置字段时重建控件，清掉其内部未提交的输入，避免界面上还有内容却不再阻止提交
  const [resetSeq, setResetSeq] = useState<Record<string, number>>({});
  const [advancedOpen, setAdvancedOpen] = useState(false);
  const [touchedPaths, setTouchedPaths] = useState<ReadonlySet<string>>(new Set());

  const reportRef = useRef(onDraftErrorsChange);
  reportRef.current = onDraftErrorsChange;
  const hasDraftErrors = Object.keys(draftErrors).length > 0 || Object.keys(pendingInputs).length > 0;
  useEffect(() => {
    reportRef.current?.(hasDraftErrors);
  }, [hasDraftErrors]);
  useEffect(() => () => reportRef.current?.(false), []);

  const { errors: liveErrors, envWarnings } = validateParamsAgainstSchema(value, entrySchema, envPassthrough);

  function setDraftError(path: string, msg: string | null): void {
    setDraftErrors((prev) => (msg === null ? without(prev, path) : { ...prev, [path]: msg }));
  }

  function renderField(
    key: string,
    rawSpec: ParamsFieldSchema,
    containerObj: Record<string, unknown>,
    onUpdateContainer: (nextObj: Record<string, unknown>) => void,
    requiredSet: ReadonlySet<string>,
    pathPrefix: string,
  ): ReactNode {
    const path = pathPrefix ? `${pathPrefix}.${key}` : key;
    const { base, nullable, isComplexUnion } = unwrapFieldSchema(rawSpec, resolved.defs);
    const label = base.title || rawSpec.title || key;
    const description = base.description || rawSpec.description;
    const isRequired = requiredSet.has(key) && !nullable;
    const isSecret = isSecretFieldSchema(key, rawSpec, secretFields);
    const curVal = containerObj[key];
    // 固定值不需要用户填写；已有的值不同时仍然显示
    if (base.const !== undefined && (curVal === undefined || curVal === base.const)) return null;
    const isUnsetNull = nullable && (curVal === null || curVal === undefined);
    const hasDefault = rawSpec.default !== undefined;
    const revealed = isEditMode || submitAttempted || touchedPaths.has(path);
    const shownErrors = revealed ? { ...liveErrors, ...externalErrors } : externalErrors;
    // 数组元素没有自己的输入框，错误汇总到所属字段
    const itemErrors =
      base.type === "array"
        ? Object.entries(shownErrors).flatMap(([p, msg]) => {
            const m = p.startsWith(`${path}[`) ? /^\[(\d+)\](.*)$/.exec(p.slice(path.length)) : null;
            return m ? [{ index: Number(m[1]), rest: m[2]!.replace(/^\./, ""), msg }] : [];
          })
        : [];
    const fieldErr =
      draftErrors[path] ??
      (submitAttempted ? pendingInputs[path] : undefined) ??
      arrayErrors[path] ??
      shownErrors[path];
    const envWarn = envWarnings[path];
    const unitHint = suffixUnitHint(key, description, base["x-qgw-unit"]);
    const placeholder = base["x-qgw-placeholder"];

    const setFieldValue = (nextVal: unknown): void => {
      if (nextVal === undefined) {
        const nextContainer = { ...containerObj };
        delete nextContainer[key];
        onUpdateContainer(nextContainer);
      } else {
        const nextContainer = { ...containerObj, [key]: nextVal };
        onUpdateContainer(nextContainer);
      }
    };

    const clearDrafts = (): void => {
      setNumDrafts((prev) => without(prev, path));
      setJsonFieldDrafts((prev) => without(prev, path));
      setDraftError(path, null);
      setPendingInputs((prev) => without(prev, path));
      setArrayErrors((prev) => without(prev, path));
      setResetSeq((prev) => ({ ...prev, [path]: (prev[path] ?? 0) + 1 }));
    };

    // 判断是否为基础数组（string / integer / number）
    const unwrappedItem =
      base.type === "array" && base.items ? unwrapFieldSchema(base.items, resolved.defs) : null;
    const isPrimitiveArray =
      base.type === "array" &&
      unwrappedItem !== null &&
      !unwrappedItem.isComplexUnion &&
      (unwrappedItem.base.type === "string" ||
        unwrappedItem.base.type === "integer" ||
        unwrappedItem.base.type === "number");

    // 嵌套具名对象（递归折叠分组）
    const isNestedObject =
      !isComplexUnion &&
      base.type === "object" &&
      base.properties !== undefined &&
      Object.keys(base.properties).length > 0;

    if (isNestedObject) {
      const childObj =
        curVal && typeof curVal === "object" && !Array.isArray(curVal)
          ? (curVal as Record<string, unknown>)
          : {};
      const childReq = new Set<string>(Array.isArray(base.required) ? base.required : []);
      return (
        <details key={path} open className="panel" style={{ marginBottom: 8 }}>
          <summary className="panel-head" style={{ cursor: "pointer" }}>
            <span className="title">
              {label}
              {isRequired && <strong className="b10-hint warn"> *</strong>}{" "}
              <code className="mono muted">{key}</code>
            </span>
            {nullable && (
              <label
                className="b10-check"
                style={{ marginLeft: 12 }}
                onClick={(ev) => ev.stopPropagation()}
              >
                <input
                  type="checkbox"
                  checked={isUnsetNull}
                  onChange={(e) => {
                    if (e.target.checked) {
                      setFieldValue(null);
                    } else {
                      setFieldValue(defaultNonNullValue(rawSpec, resolved.defs, false));
                    }
                  }}
                />
                <span>不设置</span>
              </label>
            )}
          </summary>
          <div className="panel-body">
            {description && <div className="b10-hint">{description}</div>}
            {isUnsetNull ? (
              <div className="b10-hint">当前未设置（将提交为 null）</div>
            ) : (
              Object.entries(base.properties!).map(([ck, cspec]) =>
                renderField(
                  ck,
                  cspec,
                  childObj,
                  (nextChild) => setFieldValue(nextChild),
                  childReq,
                  path,
                ),
              )
            )}
          </div>
        </details>
      );
    }

    let control: ReactNode = null;
    // 秘钥字段优先，不能被控件声明覆盖
    const widget = isSecret || isComplexUnion ? null : findWidget(key, base);
    const isFollowing = followedAccount?.key === path && followedAccount.account === curVal;

    if (isUnsetNull) {
      control = <div className="b10-hint">当前未设置（将提交为 null）</div>;
    } else if (isSecret) {
      const varName = extractEnvVarName(curVal);
      const listId = `qgw-env-list-${path.replace(/[^A-Za-z0-9_-]/g, "_")}`;
      control = (
        <>
          <div className="b10-actions">
            <input
              type="text"
              aria-label={`${label} 环境变量名`}
              list={envPassthrough.length > 0 ? listId : undefined}
              placeholder="输入环境变量名，如 TICKFLOW_TOKEN（仅填变量名，勿填明文）"
              value={varName}
              onChange={(e) => {
                const rawName = e.target.value.trim();
                if (!rawName) {
                  setFieldValue(nullable ? null : "");
                } else {
                  setFieldValue(formatEnvRef(rawName));
                }
              }}
            />
            {varName && isValidEnvVarName(varName) && (
              <code className="mono muted">{formatEnvRef(varName)}</code>
            )}
          </div>
          {envPassthrough.length > 0 && (
            <datalist id={listId}>
              {envPassthrough.map((ev) => (
                <option key={ev} value={ev} />
              ))}
            </datalist>
          )}
        </>
      );
    } else if (isFollowing) {
      control = (
        <div className="b10-actions">
          <output className="mono" aria-label={label}>
            {followedAccount.account}
          </output>
          <span className="b10-hint">已自动跟随唯一授权账户，无需填写</span>
          {followedAccount.replaces && (
            <span className="b10-hint warn">原值 {followedAccount.replaces} 不在授权账户内，保存后将被替换</span>
          )}
        </div>
      );
    } else if (widget) {
      control = widget.render({
        label,
        base,
        value: curVal,
        onChange: setFieldValue,
        onPending: (msg) => setPendingInputs((prev) => (msg === null ? without(prev, path) : { ...prev, [path]: msg })),
        invalidItems: new Set(itemErrors.map((e) => e.index)),
        allowedAccounts,
        heldSymbols,
        accountInfos,
      });
    } else if (!isComplexUnion && base.type === "boolean") {
      control = (
        <label className="b10-check">
          <input
            type="checkbox"
            aria-label={label}
            checked={Boolean(curVal)}
            onChange={(e) => setFieldValue(e.target.checked)}
          />
          <span>{curVal ? "已开启" : "已关闭"}</span>
        </label>
      );
    } else if (!isComplexUnion && (base.type === "integer" || base.type === "number")) {
      const kind = base.type;
      const optionalWithDefault = !requiredSet.has(key) && hasDefault;
      const displayVal =
        path in numDrafts
          ? numDrafts[path]!
          : typeof curVal === "number" && Number.isFinite(curVal)
            ? String(curVal)
            : "";
      const numPlaceholder =
        optionalWithDefault && rawSpec.default !== null
          ? `留空使用默认：${String(rawSpec.default)}`
          : (placeholder ?? (kind === "integer" ? "请输入整数" : "请输入数值"));
      control = (
        <input
          type="text"
          inputMode={kind === "integer" ? "numeric" : "decimal"}
          aria-label={label}
          placeholder={numPlaceholder}
          value={displayVal}
          onChange={(e) => {
            const nextRaw = e.target.value;
            setNumDrafts((prev) => ({ ...prev, [path]: nextRaw }));
            const parsed = parseStrictNumericInput(nextRaw, kind, nullable, optionalWithDefault);
            setDraftError(path, parsed.ok ? null : parsed.error);
            // 不将空串或非法输入静默转为 0，置为 undefined 以便提交校验拦住
            setFieldValue(parsed.ok ? parsed.value : undefined);
          }}
        />
      );
    } else if (!isComplexUnion && base.type === "string") {
      control = (
        <input
          type="text"
          aria-label={label}
          placeholder={placeholder}
          value={typeof curVal === "string" ? curVal : ""}
          onChange={(e) => setFieldValue(e.target.value)}
        />
      );
    } else if (isPrimitiveArray && unwrappedItem) {
      const itemsArr = Array.isArray(curVal) ? curVal : [];
      const itemType = unwrappedItem.base.type as "string" | "integer" | "number";
      const draftInput = arrayInputs[path] ?? "";

      const handleAddTags = (): void => {
        const tokens = draftInput
          .split(/[,，\n]/)
          .map((s) => s.trim())
          .filter(Boolean);
        if (tokens.length === 0) return;
        const added: unknown[] = [];
        for (const tok of tokens) {
          if (itemType === "string") {
            added.push(tok);
          } else {
            const p = parseStrictNumericInput(tok, itemType, false);
            if (!p.ok) {
              setArrayErrors((prev) => ({ ...prev, [path]: `「${tok}」无效：${p.error}` }));
              return;
            }
            added.push(p.value);
          }
        }
        setArrayErrors((prev) => without(prev, path));
        setArrayInputs((prev) => ({ ...prev, [path]: "" }));
        setFieldValue([...itemsArr, ...added]);
      };

      control = (
        <div>
          {itemsArr.length > 0 && (
            <div className="b10-actions" style={{ flexWrap: "wrap", gap: 6, marginBottom: 6 }}>
              {itemsArr.map((it, idx) => (
                <Tag key={`${String(it)}-${idx}`} tone="default">
                  <span className="mono">{String(it)}</span>{" "}
                  <button
                    type="button"
                    aria-label={`移除 ${String(it)}`}
                    className="b10-tag-remove"
                    onClick={() => setFieldValue(itemsArr.filter((_, i) => i !== idx))}
                  >
                    ×
                  </button>
                </Tag>
              ))}
            </div>
          )}
          <div className="b10-actions">
            <input
              type="text"
              aria-label={`添加 ${label}`}
              placeholder={placeholder ?? "输入项（支持逗号分隔批量添加）"}
              value={draftInput}
              onChange={(e) => setArrayInputs((prev) => ({ ...prev, [path]: e.target.value }))}
              onPaste={(e) => {
                // 单行输入框会丢弃换行，把两行粘成一项
                const text = e.clipboardData.getData("text").trim();
                if (!/[\r\n]/.test(text)) return;
                e.preventDefault();
                setArrayInputs((prev) => ({ ...prev, [path]: `${draftInput}${text.replace(/[\r\n]+/g, ",")}` }));
              }}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  e.preventDefault();
                  handleAddTags();
                }
              }}
            />
            <Button type="button" size="sm" onClick={handleAddTags}>
              + 添加
            </Button>
          </div>
        </div>
      );
    } else {
      // 单字段 JSON 兜底（复杂联合、自由字典、对象数组等）
      const draftStr =
        path in jsonFieldDrafts
          ? jsonFieldDrafts[path]!
          : JSON.stringify(curVal ?? (base.type === "array" ? [] : {}), null, 2);
      control = (
        <textarea
          className="mono b10-textarea"
          rows={3}
          aria-label={`${label}（JSON）`}
          value={draftStr}
          onChange={(e) => {
            const rawStr = e.target.value;
            setJsonFieldDrafts((prev) => ({ ...prev, [path]: rawStr }));
            try {
              const parsed: unknown = JSON.parse(rawStr);
              setDraftError(path, null);
              setFieldValue(parsed);
            } catch (err) {
              setDraftError(path, `JSON 语法有误：${err instanceof Error ? err.message : String(err)}`);
            }
          }}
        />
      );
    }

    const hasError = fieldErr !== undefined || itemErrors.length > 0;
    return (
      <div
        key={path}
        className="b10-field"
        style={{ marginBottom: 8 }}
        data-invalid={hasError || undefined}
        onBlur={(e: FocusEvent<HTMLDivElement>) => {
          if (touchedPaths.has(path) || e.currentTarget.contains(e.relatedTarget)) return;
          setTouchedPaths((prev) => new Set(prev).add(path));
        }}
      >
        <div className="b10-actions" style={{ justifyContent: "space-between", alignItems: "center" }}>
          <span>
            {label}
            {isRequired && <strong className="b10-hint warn"> *</strong>}{" "}
            <code className="mono muted">{key}</code>
          </span>
          <div className="b10-actions">
            {nullable && (
              <label className="b10-check">
                <input
                  type="checkbox"
                  aria-label={`${label} 不设置`}
                  checked={isUnsetNull}
                  onChange={(e) => {
                    clearDrafts();
                    if (e.target.checked) {
                      setFieldValue(null);
                    } else {
                      setFieldValue(defaultNonNullValue(rawSpec, resolved.defs, isSecret));
                    }
                  }}
                />
                <span>不设置</span>
              </label>
            )}
            {hasDefault && !isFollowing && curVal !== rawSpec.default && (
              <Button
                type="button"
                size="sm"
                variant="ghost"
                onClick={() => {
                  clearDrafts();
                  setFieldValue(rawSpec.default);
                }}
              >
                恢复默认
              </Button>
            )}
          </div>
        </div>
        <Fragment key={resetSeq[path] ?? 0}>{control}</Fragment>
        {description && <span className="b10-hint">{description}</span>}
        {unitHint && <span className="b10-hint">{unitHint}</span>}
        {envWarn && <span className="b10-hint warn">{envWarn}</span>}
        {fieldErr && <span className="b10-hint warn">{fieldErr}</span>}
        {itemErrors.slice(0, MAX_ITEM_ERRORS).map((e) => (
          <span key={`${e.index}.${e.rest}`} className="b10-hint warn">
            第 {e.index + 1} 项{e.rest && ` ${e.rest}`}：{e.msg}
          </span>
        ))}
        {itemErrors.length > MAX_ITEM_ERRORS && (
          <span className="b10-hint warn">另有 {itemErrors.length - MAX_ITEM_ERRORS} 项有误</span>
        )}
      </div>
    );
  }

  const renderGroup = (group: ParamGroup): ReactNode[] =>
    partition[group].map((k) => renderField(k, resolved.properties[k]!, value, onChange, resolved.required, ""));
  const showAdvanced = groups.includes("advanced") && partition.advanced.length > 0;
  const allErrors = { ...liveErrors, ...externalErrors };
  const advancedHasError =
    submitAttempted &&
    Object.keys(allErrors).some((p) => partition.advanced.includes(p.split(/[.[]/, 1)[0]!));

  useEffect(() => {
    if (advancedHasError) setAdvancedOpen(true);
  }, [advancedHasError]);

  return (
    <>
      {groups.includes("primary") && renderGroup("primary")}
      {groups.includes("params") && renderGroup("params")}
      {showAdvanced && (
        <details
          className="b10-section"
          open={advancedOpen}
          onToggle={(e) => setAdvancedOpen(e.currentTarget.open)}
        >
          <summary className="b10-section-title">高级{subject}参数（{partition.advanced.length} 项）</summary>
          {renderGroup("advanced")}
        </details>
      )}
    </>
  );
}

const MAX_ITEM_ERRORS = 5;
const ALL_GROUPS: readonly ParamGroup[] = ["primary", "params", "advanced"];

export function ParamsForm({
  entrySchema,
  value,
  rawJsonText,
  mode,
  allowedAccounts,
  envPassthrough,
  isEditMode,
  onModeChange,
  onChangeValue,
  onChangeRawJson,
  onDraftErrorsChange,
  externalErrors,
  switchNotice = null,
  groups = ALL_GROUPS,
  submitAttempted,
  heldSymbols,
  followedAccount,
  accountInfos,
  subject = "策略",
}: ParamsFormProps): ReactNode {
  const resolved = resolveParamsSchema(entrySchema?.params_schema);
  const partition = partitionParamsByGroup(resolved);
  // 有定义但没有字段的策略也是表单模式，只是无需填写
  const hasSchema = entrySchema?.params_schema !== undefined;
  const effectiveMode: "form" | "json" = hasSchema ? mode : "json";
  const [toggleError, setToggleError] = useState<string | null>(null);

  const unknownKeys = hasSchema
    ? Object.keys(value).filter((k) => !Object.prototype.hasOwnProperty.call(resolved.properties, k))
    : [];

  function emitObject(nextObj: Record<string, unknown>): void {
    onChangeValue(nextObj, JSON.stringify(nextObj, null, 2));
  }

  function handleSwitchToForm(): void {
    setToggleError(null);
    try {
      const parsed: unknown = JSON.parse(rawJsonText || "{}");
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        setToggleError(`JSON 格式有误：${subject}参数顶层必须是 JSON 对象（例如 {}），请修正后再切换到表单模式。`);
        return;
      }
      emitObject(parsed as Record<string, unknown>);
      onModeChange("form");
    } catch (err) {
      setToggleError(
        `JSON 语法有误，无法切换到表单模式：${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }

  function handleSwitchToJson(): void {
    setToggleError(null);
    onChangeRawJson(JSON.stringify(value, null, 2));
    onModeChange("json");
  }

  function handleCleanUnknownKeys(): void {
    emitObject(
      Object.fromEntries(
        Object.entries(value).filter(([k]) => Object.prototype.hasOwnProperty.call(resolved.properties, k)),
      ),
    );
  }

  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">{subject}参数配置</span>
        <span className="spacer" />
        {hasSchema && (
          <div className="b10-actions">
            <Button
              type="button"
              size="sm"
              variant={effectiveMode === "form" ? "primary" : "ghost"}
              onClick={() => {
                if (effectiveMode !== "form") handleSwitchToForm();
              }}
            >
              表单模式
            </Button>
            <Button
              type="button"
              size="sm"
              variant={effectiveMode === "json" ? "primary" : "ghost"}
              onClick={() => {
                if (effectiveMode !== "json") handleSwitchToJson();
              }}
            >
              JSON 源码
            </Button>
          </div>
        )}
      </div>
      <div className="panel-body">
        {toggleError && <div className="banner banner-danger">{toggleError}</div>}
        {switchNotice && <div className="banner banner-warn">{switchNotice}</div>}

        {!hasSchema && (
          <div className="b10-hint" style={{ marginBottom: 6 }}>
            该{subject}入口未提供参数说明，请直接按{subject}文档以 JSON 格式填写参数（秘钥字段仅填{" "}
            <code className="mono">{"${ENV:变量名}"}</code> 引用，严禁明文）。
          </div>
        )}

        {effectiveMode === "form" ? (
          <>
            {groups.every((g) => partition[g].length === 0) && (
              <div className="b10-hint">此{subject}没有需要在这里填写的参数。</div>
            )}
            <ParamsFields
              entrySchema={entrySchema}
              value={value}
              groups={groups}
              allowedAccounts={allowedAccounts}
              envPassthrough={envPassthrough}
              isEditMode={isEditMode}
              onChange={emitObject}
              onDraftErrorsChange={onDraftErrorsChange}
              externalErrors={externalErrors}
              submitAttempted={submitAttempted}
              heldSymbols={heldSymbols}
              followedAccount={followedAccount}
              accountInfos={accountInfos}
              subject={subject}
            />

            {unknownKeys.length > 0 && (
              <div className="banner banner-warn">
                <div className="b10-actions" style={{ justifyContent: "space-between", alignItems: "center" }}>
                  <span>
                    检测到未在当前参数定义中的已有字段：
                    <code className="mono">{unknownKeys.join(", ")}</code>
                    （直接提交可能被参数校验拒绝）。
                  </span>
                  <Button type="button" size="sm" onClick={handleCleanUnknownKeys}>
                    一键清理未知字段
                  </Button>
                </div>
              </div>
            )}
          </>
        ) : (
          <label className="b10-field">
            <span>
              {subject}参数 JSON 源码（秘钥字段请仅填写引用 <code className="mono">{"${ENV:VAR_NAME}"}</code>，禁止填明文）
            </span>
            <textarea
              className="mono b10-textarea"
              rows={7}
              value={rawJsonText}
              onChange={(e) => {
                setToggleError(null);
                onChangeRawJson(e.target.value);
              }}
            />
          </label>
        )}
      </div>
    </div>
  );
}
