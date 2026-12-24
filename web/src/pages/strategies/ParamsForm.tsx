/* Schema 驱动的策略参数双模表单（表单模式 / JSON 源码双向切换，含秘钥引用、可空、嵌套对象与未知字段清理）。 */

import { useState, type ReactNode } from "react";

import type { ParamsFieldSchema, StrategyEntrySchema } from "../../api/strategies";
import { Button } from "../../ui/Button";
import { Tag } from "../../ui/Tag";

import {
  extractEnvVarName,
  formatEnvRef,
  isSecretFieldSchema,
  isValidEnvVarName,
  resolveParamsSchema,
  unwrapFieldSchema,
  validateParamsAgainstSchema,
} from "./helpers";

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
}

function suffixUnitHint(fieldName: string, description: string | undefined): string | null {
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
  externalErrors = {},
  switchNotice = null,
}: ParamsFormProps): ReactNode {
  const resolved = resolveParamsSchema(entrySchema?.params_schema);
  const propEntries = Object.entries(resolved.properties);
  const hasSchema = propEntries.length > 0;
  const secretFields = new Set(entrySchema?.secret_ref_fields ?? []);
  const effectiveMode: "form" | "json" = hasSchema ? mode : "json";

  const [toggleError, setToggleError] = useState<string | null>(null);
  const [numDrafts, setNumDrafts] = useState<Record<string, string>>({});
  const [numErrors, setNumErrors] = useState<Record<string, string>>({});
  const [arrayInputs, setArrayInputs] = useState<Record<string, string>>({});
  const [arrayErrors, setArrayErrors] = useState<Record<string, string>>({});
  const [jsonFieldDrafts, setJsonFieldDrafts] = useState<Record<string, string>>({});
  const [jsonFieldErrors, setJsonFieldErrors] = useState<Record<string, string>>({});

  const { errors: liveErrors, envWarnings } = hasSchema
    ? validateParamsAgainstSchema(value, entrySchema, envPassthrough)
    : { errors: {} as Record<string, string>, envWarnings: {} as Record<string, string> };

  const unknownKeys = hasSchema
    ? Object.keys(value).filter((k) => !Object.prototype.hasOwnProperty.call(resolved.properties, k))
    : [];

  function syncDraftErrorFlag(
    nextNumErrs: Record<string, string>,
    nextJsonErrs: Record<string, string>,
  ): void {
    const hasErr = Object.keys(nextNumErrs).length > 0 || Object.keys(nextJsonErrs).length > 0;
    onDraftErrorsChange?.(hasErr);
  }

  function emitObject(nextObj: Record<string, unknown>): void {
    onChangeValue(nextObj, JSON.stringify(nextObj, null, 2));
  }

  function handleSwitchToForm(): void {
    setToggleError(null);
    try {
      const parsed: unknown = JSON.parse(rawJsonText || "{}");
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        setToggleError("JSON 格式有误：策略参数顶层必须是 JSON 对象（例如 {}），请修正后再切换到表单模式。");
        return;
      }
      const nextObj = parsed as Record<string, unknown>;
      setNumDrafts({});
      setNumErrors({});
      setJsonFieldDrafts({});
      setJsonFieldErrors({});
      onDraftErrorsChange?.(false);
      onChangeValue(nextObj, JSON.stringify(nextObj, null, 2));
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
    const cleaned: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value)) {
      if (Object.prototype.hasOwnProperty.call(resolved.properties, k)) {
        cleaned[k] = v;
      }
    }
    emitObject(cleaned);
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
    const isUnsetNull = nullable && (curVal === null || curVal === undefined);
    const hasDefault = rawSpec.default !== undefined;
    const fieldErr =
      numErrors[path] ??
      jsonFieldErrors[path] ??
      arrayErrors[path] ??
      externalErrors[path] ??
      (isEditMode || curVal !== undefined ? liveErrors[path] : undefined);
    const envWarn = envWarnings[path];
    const unitHint = suffixUnitHint(key, description);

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

    const clearNumericDraft = (): void => {
      if (path in numDrafts) {
        const nextD = { ...numDrafts };
        delete nextD[path];
        setNumDrafts(nextD);
      }
      if (path in numErrors) {
        const nextE = { ...numErrors };
        delete nextE[path];
        setNumErrors(nextE);
        syncDraftErrorFlag(nextE, jsonFieldErrors);
      }
    };

    const clearJsonFieldDraft = (): void => {
      if (path in jsonFieldDrafts) {
        const nextD = { ...jsonFieldDrafts };
        delete nextD[path];
        setJsonFieldDrafts(nextD);
      }
      if (path in jsonFieldErrors) {
        const nextE = { ...jsonFieldErrors };
        delete nextE[path];
        setJsonFieldErrors(nextE);
        syncDraftErrorFlag(numErrors, nextE);
      }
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
    } else if (!isComplexUnion && Array.isArray(base.enum) && base.enum.length > 0) {
      const strOpts = base.enum.map((opt) => ({ raw: opt, str: String(opt) }));
      const curStr = curVal === undefined || curVal === null ? "" : String(curVal);
      control = (
        <select
          aria-label={label}
          value={curStr}
          onChange={(e) => {
            const matched = strOpts.find((o) => o.str === e.target.value);
            setFieldValue(matched ? matched.raw : e.target.value);
          }}
        >
          {!strOpts.some((o) => o.str === curStr) && <option value="">请选择...</option>}
          {strOpts.map((o) => (
            <option key={o.str} value={o.str}>
              {o.str}
            </option>
          ))}
        </select>
      );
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
          : kind === "integer"
            ? "请输入整数"
            : "请输入数值";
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
            if (parsed.ok) {
              const nextE = { ...numErrors };
              delete nextE[path];
              setNumErrors(nextE);
              syncDraftErrorFlag(nextE, jsonFieldErrors);
              setFieldValue(parsed.value);
            } else {
              const nextE = { ...numErrors, [path]: parsed.error };
              setNumErrors(nextE);
              syncDraftErrorFlag(nextE, jsonFieldErrors);
              // 不将空串或非法输入静默转为 0，置为 undefined 以便提交校验拦住
              setFieldValue(undefined);
            }
          }}
        />
      );
    } else if (!isComplexUnion && base.type === "string") {
      const isAccountField = (key === "account" || base["x-qgw-widget"] === "account") && allowedAccounts.length > 0;
      const strVal = typeof curVal === "string" ? curVal : "";
      if (isAccountField) {
        const accountOpts =
          strVal && !allowedAccounts.includes(strVal)
            ? [strVal, ...allowedAccounts]
            : allowedAccounts;
        control = (
          <select
            aria-label={label}
            value={strVal}
            onChange={(e) => setFieldValue(e.target.value)}
          >
            <option value="">请选择授权账户...</option>
            {accountOpts.map((acc) => (
              <option key={acc} value={acc}>
                {acc}
              </option>
            ))}
          </select>
        );
      } else {
        control = (
          <input
            type="text"
            aria-label={label}
            value={strVal}
            onChange={(e) => setFieldValue(e.target.value)}
          />
        );
      }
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
        setArrayErrors((prev) => {
          const n = { ...prev };
          delete n[path];
          return n;
        });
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
                    style={{
                      border: "none",
                      background: "transparent",
                      color: "inherit",
                      cursor: "pointer",
                      padding: "0 2px",
                      fontWeight: 600,
                    }}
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
              placeholder="输入项（支持逗号分隔批量添加）"
              value={draftInput}
              onChange={(e) => setArrayInputs((prev) => ({ ...prev, [path]: e.target.value }))}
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
              const nextE = { ...jsonFieldErrors };
              delete nextE[path];
              setJsonFieldErrors(nextE);
              syncDraftErrorFlag(numErrors, nextE);
              setFieldValue(parsed);
            } catch (err) {
              const nextE = {
                ...jsonFieldErrors,
                [path]: `JSON 语法有误：${err instanceof Error ? err.message : String(err)}`,
              };
              setJsonFieldErrors(nextE);
              syncDraftErrorFlag(numErrors, nextE);
            }
          }}
        />
      );
    }

    return (
      <div key={path} className="b10-field" style={{ marginBottom: 8 }}>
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
                    clearNumericDraft();
                    clearJsonFieldDraft();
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
            {hasDefault && curVal !== rawSpec.default && (
              <Button
                type="button"
                size="sm"
                variant="ghost"
                onClick={() => {
                  clearNumericDraft();
                  clearJsonFieldDraft();
                  setFieldValue(rawSpec.default);
                }}
              >
                恢复默认
              </Button>
            )}
          </div>
        </div>
        {control}
        {description && <span className="b10-hint">{description}</span>}
        {unitHint && <span className="b10-hint">{unitHint}</span>}
        {envWarn && <span className="b10-hint warn">{envWarn}</span>}
        {fieldErr && <span className="b10-hint warn">{fieldErr}</span>}
      </div>
    );
  }

  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">策略参数配置</span>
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
            该策略入口未提供参数说明，请直接按策略文档以 JSON 格式填写参数（秘钥字段仅填{" "}
            <code className="mono">{"${ENV:变量名}"}</code> 引用，严禁明文）。
          </div>
        )}

        {effectiveMode === "form" ? (
          <>
            {propEntries.map(([k, spec]) =>
              renderField(k, spec, value, emitObject, resolved.required, ""),
            )}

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
              策略参数 JSON 源码（秘钥字段请仅填写引用 <code className="mono">{"${ENV:VAR_NAME}"}</code>，禁止填明文）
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
