/* 页面级页签：每个页签带一行实时读数，选中后与下方面板连成一体。方向键切换。 */

import type { KeyboardEvent, ReactNode } from "react";

export interface PageTab<T extends string> {
  id: T;
  label: string;
  note?: string;
  /** 悬停时的完整说明 */
  title?: string;
  tone?: "danger" | "warn";
}

export const tabId = (id: string): string => `page-tab-${id}`;
export const tabPanelId = (id: string): string => `page-panel-${id}`;

export function PageTabs<T extends string>({
  tabs,
  active,
  onChange,
  ariaLabel,
}: {
  tabs: readonly PageTab<T>[];
  active: T;
  onChange: (id: T) => void;
  ariaLabel: string;
}): ReactNode {
  function onKeyDown(e: KeyboardEvent<HTMLDivElement>): void {
    const i = tabs.findIndex((t) => t.id === active);
    const next = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1 }[e.key];
    if (next === undefined) return;
    e.preventDefault();
    const t = tabs[(next + tabs.length) % tabs.length]!;
    onChange(t.id);
    document.getElementById(tabId(t.id))?.focus();
  }

  return (
    <div className="page-tabs" role="tablist" aria-label={ariaLabel} onKeyDown={onKeyDown}>
      {tabs.map((t) => (
        <button
          key={t.id}
          id={tabId(t.id)}
          type="button"
          role="tab"
          aria-selected={t.id === active}
          aria-controls={tabPanelId(t.id)}
          title={t.title}
          tabIndex={t.id === active ? 0 : -1}
          data-tone={t.tone}
          onClick={() => onChange(t.id)}
        >
          {t.label}
          {t.note && (
            <span className="page-tab-note" data-tone={t.tone}>
              {t.note}
            </span>
          )}
        </button>
      ))}
    </div>
  );
}

export function PagePanel({ id, active, children }: { id: string; active: boolean; children: ReactNode }): ReactNode {
  return (
    <div className="panel tab-panel" role="tabpanel" id={tabPanelId(id)} aria-labelledby={tabId(id)} hidden={!active}>
      {children}
    </div>
  );
}
