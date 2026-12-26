/* 备用行情（TickFlow）设置面板：加载、轮询状态、保存与测试连接。 */

import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from "react";

import {
  systemSettingsApi,
  type FallbackStatus,
  type TickflowSettings,
  type TickflowTestResult,
} from "../../api/systemSettings";
import {
  NUMERIC_FIELDS,
  buildTestReq,
  buildUpdateReq,
  classifySaveError,
  describeError,
  isDirty,
  needsKeyReentry,
  parseForm,
  settingsToForm,
  type FormField,
  type TickflowForm,
} from "../../lib/quoteFallback";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { toast } from "../../ui/Toast";
import type { SettingsPanelProps } from "./sections";
import { TickflowStatusCard } from "./TickflowStatusCard";
import { TickflowTestReport } from "./TickflowTestReport";

const STATUS_POLL_MS = 3000;

export function TickflowPanel(props: SettingsPanelProps): ReactNode {
  const [settings, setSettings] = useState<TickflowSettings | null>(null);
  const [loadError, setLoadError] = useState<string | null>(null);
  const [status, setStatus] = useState<FallbackStatus | null>(null);
  const [statusError, setStatusError] = useState(false);

  const load = useCallback(async (signal?: AbortSignal): Promise<void> => {
    setLoadError(null);
    try {
      setSettings(await systemSettingsApi.getTickflow(signal));
    } catch (err) {
      if (!signal?.aborted) setLoadError(describeError(err));
    }
  }, []);

  const loadStatus = useCallback(async (signal?: AbortSignal): Promise<void> => {
    try {
      const next = await systemSettingsApi.tickflowStatus(signal);
      setStatus(next);
      setStatusError(false);
    } catch {
      if (!signal?.aborted) setStatusError(true);
    }
  }, []);

  useEffect(() => {
    const ctl = new AbortController();
    void load(ctl.signal);
    void loadStatus(ctl.signal);
    const timer = window.setInterval(() => {
      if (!document.hidden) void loadStatus(ctl.signal);
    }, STATUS_POLL_MS);
    return () => {
      ctl.abort();
      window.clearInterval(timer);
    };
  }, [load, loadStatus]);

  if (settings === null) {
    return (
      <div className="settings-scroll">
        {loadError === null ? (
          <div className="muted">
            <Spinner /> 正在读取设置…
          </div>
        ) : (
          <div className="banner banner-danger settings-confirm" role="alert">
            <span>设置读取失败：{loadError}</span>
            <Button size="sm" onClick={() => void load()}>
              重试
            </Button>
          </div>
        )}
      </div>
    );
  }
  return (
    <TickflowSettingsForm
      {...props}
      // 保存成功或加载最新设置后，以新版本重建表单；状态轮询不会触及正在编辑的内容
      key={settings.version}
      settings={settings}
      status={status}
      statusError={statusError}
      onSaved={(next) => {
        setSettings(next);
        void loadStatus();
      }}
      onReload={async () => {
        try {
          setSettings(await systemSettingsApi.getTickflow());
        } catch (err) {
          toast(`设置读取失败：${describeError(err)}`, "danger");
        }
      }}
    />
  );
}

export interface TickflowSettingsFormProps extends SettingsPanelProps {
  settings: TickflowSettings;
  status: FallbackStatus | null;
  statusError: boolean;
  onSaved: (next: TickflowSettings) => void;
  onReload: () => Promise<void>;
  /** 仅用于测试：表单初始编辑内容。 */
  initialForm?: TickflowForm;
}

export function TickflowSettingsForm({
  settings,
  status,
  statusError,
  onSaved,
  onReload,
  onDirtyChange,
  onBusyChange,
  initialForm,
}: TickflowSettingsFormProps): ReactNode {
  const [form, setForm] = useState<TickflowForm>(() => initialForm ?? settingsToForm(settings));
  const [saving, setSaving] = useState(false);
  const [testing, setTesting] = useState(false);
  const [confirmDisable, setConfirmDisable] = useState(false);
  const [stale, setStale] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [serverField, setServerField] = useState<{ field: FormField; msg: string } | null>(null);
  const [test, setTest] = useState<{ result: TickflowTestResult } | { error: string } | null>(null);

  const dirty = isDirty(form, settings);
  const { config, errors } = parseForm(form, settings);
  const reentry = needsKeyReentry(form, settings);
  const testReq = buildTestReq(form, settings);

  useEffect(() => onDirtyChange(dirty), [dirty, onDirtyChange]);
  useEffect(() => onBusyChange(saving), [saving, onBusyChange]);

  const update = (patch: Partial<TickflowForm>): void => {
    setForm((prev) => ({ ...prev, ...patch }));
    setConfirmDisable(false);
    setError(null);
    setServerField(null);
    setTest(null); // 结果只对应当时的表单值
  };
  const errorOf = (field: FormField): string | undefined =>
    serverField?.field === field ? serverField.msg : errors[field];

  async function save(confirmed: boolean): Promise<void> {
    if (config === null || saving) return;
    setSaving(true);
    setConfirmDisable(false);
    setError(null);
    setServerField(null);
    try {
      const next = await systemSettingsApi.updateTickflow(buildUpdateReq(config, form, settings, confirmed));
      toast(next.config.enabled ? "备用行情设置已保存并生效" : "设置已保存，备用行情未启用", "ok");
      onBusyChange(false);
      onSaved(next);
    } catch (err) {
      const failure = classifySaveError(err);
      if (failure.kind === "confirm_disable") setConfirmDisable(true);
      else if (failure.kind === "stale") setStale(true);
      else if (failure.kind === "field") setServerField({ field: failure.field, msg: failure.msg });
      else setError(failure.msg);
      setSaving(false);
    }
  }

  async function runTest(): Promise<void> {
    if (typeof testReq === "string" || testing) return;
    setTesting(true);
    setTest(null);
    try {
      setTest({ result: await systemSettingsApi.testTickflow(testReq) });
    } catch (err) {
      setTest({ error: describeError(err) });
    } finally {
      setTesting(false);
    }
  }

  const keyError = form.apiKey !== "" || form.enabled || reentry ? errorOf("api_key") : undefined;
  const advancedInvalid = NUMERIC_FIELDS.some((f) => errorOf(f.key) !== undefined);

  return (
    <form
      className="settings-form"
      onSubmit={(e: FormEvent) => {
        e.preventDefault();
        void save(false);
      }}
    >
      <div className="settings-scroll">
        <TickflowStatusCard status={status} failed={statusError} />
        {!settings.config_valid && (
          <div className="banner banner-warn">已保存的设置无法读取，已按停用处理。请重新填写并保存。</div>
        )}

        <label className="checkbox-line">
          <input
            type="checkbox"
            checked={form.enabled}
            disabled={saving}
            onChange={(e) => update({ enabled: e.target.checked, ...(e.target.checked ? { clearKey: false } : {}) })}
          />
          <span>
            启用 TickFlow 备用行情
            <span className="settings-hint">
              仅在 QMT 行情中断时使用。使用期间暂停实盘下单，撤单不受影响；QMT 恢复稳定后自动切回。
            </span>
          </span>
        </label>

        <Field label="服务地址" error={errorOf("base_url")}>
          {(props) => (
            <input
              {...props}
              type="text"
              className="mono"
              spellCheck={false}
              value={form.baseUrl}
              disabled={saving}
              onChange={(e) => update({ baseUrl: e.target.value })}
            />
          )}
        </Field>

        <Field
          label="API Key"
          error={keyError}
          hint={
            form.clearKey
              ? "保存后将删除已存的密钥。"
              : settings.has_api_key
                ? "留空则保留已存的密钥。"
                : "保存后不再显示，也不会写入备份文件。"
          }
        >
          {(props) => (
            <input
              {...props}
              type="password"
              className="mono"
              autoComplete="new-password"
              placeholder={settings.has_api_key ? `已配置 ${settings.api_key_mask ?? ""}` : "尚未配置"}
              value={form.apiKey}
              disabled={saving || form.clearKey}
              onChange={(e) => update({ apiKey: e.target.value })}
            />
          )}
        </Field>
        {settings.has_api_key && (
          <label className="checkbox-line settings-sub">
            <input
              type="checkbox"
              checked={form.clearKey}
              disabled={saving || form.enabled}
              onChange={(e) => update({ clearKey: e.target.checked, apiKey: "" })}
            />
            <span>
              清除已存的密钥
              {form.enabled && <span className="settings-hint">需先取消启用</span>}
            </span>
          </label>
        )}

        <div className="settings-test">
          <Button
            onClick={() => void runTest()}
            disabled={saving || testing || typeof testReq === "string"}
            title={typeof testReq === "string" ? testReq : undefined}
          >
            {testing ? "测试中…" : "测试连接"}
          </Button>
          <div aria-live="polite">
            {test === null ? (
              <span className="settings-hint">使用当前填写的内容测试，不会保存。</span>
            ) : "error" in test ? (
              <span className="field-error">{test.error}</span>
            ) : (
              <TickflowTestReport result={test.result} />
            )}
          </div>
        </div>

        <details className="settings-advanced" open={advancedInvalid || undefined}>
          <summary>高级参数</summary>
          <div className="settings-grid">
            {NUMERIC_FIELDS.map((f) => (
              <Field key={f.key} label={`${f.label}（${f.unit}）`} hint={f.hint} error={errorOf(f.key)}>
                {(props) => (
                  <input
                    {...props}
                    type="text"
                    inputMode="decimal"
                    className="mono"
                    value={form.numbers[f.key]}
                    disabled={saving}
                    onChange={(e) => update({ numbers: { ...form.numbers, [f.key]: e.target.value } })}
                  />
                )}
              </Field>
            ))}
          </div>
        </details>
      </div>

      <div className="settings-foot">
        {stale && (
          <div className="banner banner-warn settings-confirm" role="alert">
            <span>设置已在别处修改，当前内容无法保存。加载最新设置会覆盖你的输入。</span>
            <Button size="sm" onClick={() => void onReload()}>
              加载最新设置
            </Button>
          </div>
        )}
        {error !== null && (
          <div className="banner banner-danger" role="alert">
            {error}
          </div>
        )}
        {confirmDisable ? (
          <div className="banner banner-danger settings-confirm" role="alertdialog" aria-label="确认停用备用行情">
            <span>备用行情正在使用。停用后实盘下单将恢复，但 QMT 行情可能仍不可用。</span>
            <Button size="sm" autoFocus onClick={() => setConfirmDisable(false)}>
              取消
            </Button>
            <Button size="sm" variant="danger" onClick={() => void save(true)}>
              仍要停用
            </Button>
          </div>
        ) : (
          <div className="settings-actions">
            <span className="settings-hint">{dirty ? "有未保存的修改" : ""}</span>
            <Button disabled={!dirty || saving} onClick={() => update(settingsToForm(settings))}>
              撤销修改
            </Button>
            <Button type="submit" variant="primary" disabled={!dirty || config === null || saving || stale}>
              {saving ? "保存中…" : "保存并生效"}
            </Button>
          </div>
        )}
      </div>
    </form>
  );
}

interface InputA11y {
  "aria-label": string;
  "aria-invalid": boolean;
}

function Field({
  label,
  hint,
  error,
  children,
}: {
  label: string;
  hint?: string;
  error?: string;
  children: (props: InputA11y) => ReactNode;
}): ReactNode {
  return (
    <label className="settings-field">
      <span>{label}</span>
      {children({ "aria-label": label, "aria-invalid": error !== undefined })}
      {error !== undefined ? (
        <span className="field-error" role="alert">
          {error}
        </span>
      ) : (
        hint !== undefined && <span className="settings-hint">{hint}</span>
      )}
    </label>
  );
}
