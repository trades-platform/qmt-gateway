/* 策略入口下拉框，以及策略定义加载中、失败、为空时的提示。 */

import type { ReactNode } from "react";

import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";

import type { StrategyEntriesState } from "./strategyEntries";

export function EntryPicker({
  state,
  entry,
  manual,
  onChange,
  onReload,
}: {
  state: StrategyEntriesState;
  entry: string;
  /** 手工编辑 JSON 时没有可选项，改为直接输入入口 */
  manual: boolean;
  onChange: (next: string) => void;
  onReload: () => void;
}): ReactNode {
  const known = state.entries.some((e) => e.entry === entry);
  const doc = state.entries.find((e) => e.entry === entry)?.doc;
  const fileErrors = Object.entries(state.fileErrors);
  const busy = state.refreshing || state.status === "loading";
  return (
    <div className="b10-field">
      <span>策略入口</span>
      <div className="b10-actions">
        {manual && state.entries.length === 0 ? (
          <input
            type="text"
            className="mono b10-grow"
            aria-label="策略入口"
            placeholder="strategies.模块名:类名"
            value={entry}
            onChange={(e) => onChange(e.target.value)}
          />
        ) : (
          <select
            className="b10-grow"
            aria-label="策略入口"
            value={entry}
            onChange={(e) => onChange(e.target.value)}
          >
            {!known && (
              <option value={entry}>
                {entry ? `${entry}${state.status === "ready" ? "（未找到）" : ""}` : "请选择策略..."}
              </option>
            )}
            {state.entries.map((e) => (
              <option key={e.entry} value={e.entry}>
                {e.entry}
              </option>
            ))}
          </select>
        )}
        <Button size="sm" disabled={busy} onClick={onReload} title="修改策略代码后，重新读取参数定义">
          {busy ? <Spinner /> : "刷新策略定义"}
        </Button>
      </div>
      {doc && <span className="b10-hint">{doc}</span>}
      {state.status === "ready" && state.error && (
        <div className="banner banner-warn">刷新失败，仍在使用之前的定义：{state.error}</div>
      )}
      {fileErrors.length > 0 && (
        <div className="banner banner-warn">
          以下策略文件无法加载，修复后请刷新：
          <ul className="b10-list">
            {fileErrors.map(([mod, reason]) => (
              <li key={mod}>
                <code className="mono">{mod}</code>：{reason}
              </li>
            ))}
          </ul>
        </div>
      )}
    </div>
  );
}

/** 所选入口没有参数定义时，说明原因并给出下一步，不自动退回 JSON。 */
export function MissingSchemaNotice({
  state,
  entry,
  onReload,
  onManual,
}: {
  state: StrategyEntriesState;
  entry: string;
  onReload: () => void;
  onManual: () => void;
}): ReactNode {
  if (state.status === "loading") {
    return (
      <div className="b10-actions" role="status">
        <Spinner /> 正在读取策略参数…
      </div>
    );
  }
  const message =
    state.status === "error" ? (
      <>无法读取策略定义，因此没有代码和参数输入框：{state.error}</>
    ) : state.status === "empty" ? (
      <>
        没有找到可用的策略{state.strategiesDir && <>（目录 <code className="mono">{state.strategiesDir}</code>）</>}
        。请检查网关的工作目录。
      </>
    ) : (
      <>
        策略定义中没有 <code className="mono">{entry || "（未选择）"}</code>，请选择其他入口，或修复策略文件后刷新。
      </>
    );
  return (
    <div className="banner banner-danger" role="alert">
      <div>{message}</div>
      <div className="b10-actions">
        <Button size="sm" onClick={onReload}>
          重试
        </Button>
        <Button size="sm" variant="ghost" onClick={onManual}>
          仍要手工编辑 JSON
        </Button>
      </div>
    </div>
  );
}
