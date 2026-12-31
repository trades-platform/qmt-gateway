/* 服务参数与任务参数：复用策略的参数表单。 */

import { useEffect, useRef, useState, type ReactNode } from "react";

import type { ParamsOwner } from "../../api/workers";
import { useShell } from "../../shell/context";
import { pinConstFields, validateParamsAgainstSchema } from "../strategies/helpers";
import { ParamsForm } from "../strategies/ParamsForm";

export function ParamsEditor({
  owner,
  entry,
  subject,
  value,
  envNames,
  isEditMode,
  submitAttempted,
  serverErrors,
  onChange,
  onInvalid,
}: {
  /** 代码中的参数定义；没有时只能编辑 JSON */
  owner: ParamsOwner | undefined;
  entry: string;
  subject: string;
  value: Record<string, unknown>;
  envNames: string[];
  isEditMode: boolean;
  submitAttempted: boolean;
  /** 网关校验指出的字段错误 */
  serverErrors?: Record<string, string>;
  onChange: (next: Record<string, unknown>) => void;
  /** 有内容不符合定义，或还不能写入 `value` 时为 true */
  onInvalid: (invalid: boolean) => void;
}): ReactNode {
  const { accounts } = useShell();
  const [mode, setMode] = useState<"form" | "json">("form");
  const [raw, setRaw] = useState(() => JSON.stringify(value, null, 2));

  const [badJson, setBadJson] = useState(false);
  const [badDraft, setBadDraft] = useState(false);
  const entrySchema = owner && { entry, ...owner };
  const invalid = badJson || badDraft || Object.keys(validateParamsAgainstSchema(value, entrySchema, envNames).errors).length > 0;
  const reportRef = useRef(onInvalid);
  reportRef.current = onInvalid;
  useEffect(() => reportRef.current(invalid), [invalid]);

  // 代码中固定的字段不在表单中显示，已保存的其他值在打开时改正
  useEffect(() => {
    const pinned = pinConstFields(value, entrySchema, false);
    if (pinned !== value) onChange(pinned);
    // eslint-disable-next-line react-hooks/exhaustive-deps -- 只在打开时检查，之后每次修改都会固定
  }, []);
  const change = (next: Record<string, unknown>): void => onChange(pinConstFields(next, entrySchema));

  return (
    <ParamsForm
      subject={subject}
      entrySchema={entrySchema}
      value={value}
      rawJsonText={raw}
      mode={mode}
      allowedAccounts={accounts.map((a) => a.account_id)}
      accountInfos={accounts}
      envPassthrough={envNames}
      isEditMode={isEditMode}
      submitAttempted={submitAttempted}
      onModeChange={setMode}
      onChangeValue={(next, json) => {
        setRaw(json);
        setBadJson(false);
        change(next);
      }}
      onChangeRawJson={(text) => {
        setRaw(text);
        try {
          const parsed: unknown = JSON.parse(text);
          const isObject = typeof parsed === "object" && parsed !== null && !Array.isArray(parsed);
          setBadJson(!isObject);
          if (isObject) change(parsed as Record<string, unknown>);
        } catch {
          setBadJson(true);
        }
      }}
      onDraftErrorsChange={setBadDraft}
      externalErrors={serverErrors}
    />
  );
}
