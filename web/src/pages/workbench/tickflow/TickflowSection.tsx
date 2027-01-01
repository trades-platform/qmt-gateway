import { useEffect, useRef, useState, type ReactNode } from "react";

import { systemSettingsApi, type TickflowSettings } from "../../../api/systemSettings";
import { runTickflowBench, type TickflowBenchView } from "../../../api/tickflowBench";
import { describeError } from "../../../lib/quoteFallback";
import { TF_MAX_ROUNDS, buildBenchReq, type TickflowBenchForm } from "../../../lib/tickflowBench";
import { useSettingsDialog, useShell } from "../../../shell/context";
import { FALLBACK_SECTION } from "../../../shell/settings/sectionIds";
import { Button } from "../../../ui/Button";
import { Spinner } from "../../../ui/Spinner";
import { SymbolsMentioned } from "../../../ui/SymbolLabel";
import { toast } from "../../../ui/Toast";
import { TickflowBenchResult } from "./TickflowBenchResult";

/** 配置状态：缺少密钥或设置损坏时不能测试，并提供直达设置的入口。 */
export function TickflowConfigState({
  settings,
  error,
  onOpenSettings,
}: {
  settings: TickflowSettings | null;
  error: string | null;
  onOpenSettings: () => void;
}): ReactNode {
  const open = (label: string): ReactNode => (
    <Button size="sm" onClick={onOpenSettings}>
      {label}
    </Button>
  );
  if (error !== null) return <div className="banner banner-danger">设置读取失败：{error}</div>;
  if (settings === null) return <div className="muted">正在读取设置…</div>;
  if (!settings.config_valid || !settings.has_api_key) {
    return (
      <div className="banner banner-warn tf-config">
        <span>{settings.config_valid ? "尚未配置 TickFlow API Key，无法测试。" : "已保存的 TickFlow 设置无法读取，请重新保存。"}</span>
        {open("前往设置")}
      </div>
    );
  }
  return (
    <div className="tf-config">
      <span>
        <span className="mono">{settings.config.base_url}</span>
        <span className="muted">
          {" "}
          · 密钥 {settings.api_key_mask}
          {settings.config.enabled ? "" : " · 备用行情未启用，仍可测试"}
        </span>
      </span>
      {open("修改设置")}
    </div>
  );
}

export function isTestable(settings: TickflowSettings | null): boolean {
  return settings !== null && settings.config_valid && settings.has_api_key;
}

/** 模式 4：用已保存的设置向 TickFlow 发送真实请求，测连通性与往返延时。常驻挂载。 */
export function TickflowSection({ visible }: { visible: boolean }): ReactNode {
  const { hasToken } = useShell();
  const dialog = useSettingsDialog();
  const [form, setForm] = useState<TickflowBenchForm>({
    symbols: "600519.SH, 000001.SZ",
    rounds: 10,
    intervalMs: 500,
  });
  const [settings, setSettings] = useState<TickflowSettings | null>(null);
  const [settingsError, setSettingsError] = useState<string | null>(null);
  const [result, setResult] = useState<TickflowBenchView | null>(null);
  const [running, setRunning] = useState(false);
  const abortRef = useRef<AbortController | null>(null);

  // 进入本模式或关闭设置弹窗后重新读取，配置变化立即反映
  useEffect(() => {
    if (!visible || !hasToken || dialog.isOpen) return;
    const ctl = new AbortController();
    systemSettingsApi
      .getTickflow(ctl.signal)
      .then((s) => {
        setSettings(s);
        setSettingsError(null);
      })
      .catch((err: unknown) => {
        if (!ctl.signal.aborted) setSettingsError(describeError(err));
      });
    return () => ctl.abort();
  }, [visible, hasToken, dialog.isOpen]);

  useEffect(() => () => abortRef.current?.abort(), []);

  async function start(): Promise<void> {
    const req = buildBenchReq(form);
    if (typeof req === "string") {
      toast(req, "warn");
      return;
    }
    const ctl = new AbortController();
    abortRef.current = ctl;
    setRunning(true);
    setResult(null);
    try {
      setResult(await runTickflowBench(req, ctl.signal));
    } catch (err) {
      if (ctl.signal.aborted) toast("已中止，后续请求不再发送");
      else toast(`测试失败：${describeError(err)}`, "danger");
    } finally {
      setRunning(false);
    }
  }

  const patch = (p: Partial<TickflowBenchForm>): void => setForm((prev) => ({ ...prev, ...p }));

  return (
    <div className="wb-bench" style={{ display: visible ? "grid" : "none" }}>
      <div className="panel">
        <div className="panel-head">
          <span className="title">TickFlow 连通性与延时</span>
        </div>
        <div className="panel-body">
          <div className="bench-form">
            <TickflowConfigState
              settings={settings}
              error={settingsError}
              onOpenSettings={() => dialog.open(FALLBACK_SECTION)}
            />
            <div className="row">
              <label htmlFor="tf-symbols">标的</label>
              <input
                id="tf-symbols"
                type="text"
                className="mono tf-symbols"
                value={form.symbols}
                disabled={running}
                onChange={(e) => patch({ symbols: e.target.value })}
              />
            </div>
            <SymbolsMentioned text={form.symbols.toUpperCase()} />
            <div className="row">
              <label htmlFor="tf-rounds">次数</label>
              <input
                id="tf-rounds"
                type="number"
                min={1}
                max={TF_MAX_ROUNDS}
                value={form.rounds}
                disabled={running}
                onChange={(e) => patch({ rounds: Number(e.target.value) })}
              />
            </div>
            <div className="row">
              <label htmlFor="tf-interval">间隔 ms</label>
              <input
                id="tf-interval"
                type="number"
                min={200}
                max={5000}
                step={100}
                value={form.intervalMs}
                disabled={running}
                onChange={(e) => patch({ intervalMs: Number(e.target.value) })}
              />
            </div>
            <div className="row">
              <Button variant="primary" disabled={running || !isTestable(settings)} onClick={() => void start()}>
                开始
              </Button>
              <Button variant="danger" disabled={!running} onClick={() => abortRef.current?.abort()}>
                中止
              </Button>
              {running && (
                <span className="status-inline muted" role="status">
                  <Spinner /> 正在请求 TickFlow…
                </span>
              )}
            </div>
            <div className="muted tf-hint">
              向 TickFlow 发送真实请求，占用套餐的请求额度。每次各请求一次行情和五档；不影响当前行情与下单。
            </div>
          </div>
        </div>
      </div>
      <TickflowBenchResult result={result} />
    </div>
  );
}
