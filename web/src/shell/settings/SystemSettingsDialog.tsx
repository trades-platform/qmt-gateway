import { useCallback, useState, type ReactNode } from "react";

import { Button } from "../../ui/Button";
import { Modal } from "../../ui/Modal";
import { DEFAULT_SETTINGS_SECTION, SETTINGS_SECTIONS } from "./sections";

export interface SystemSettingsDialogProps {
  initialSection?: string;
  onClose: () => void;
}

type Leave = { to: "close" } | { to: "section"; id: string };

/** 系统设置弹窗：左侧分类导航，右侧为各分类自己的面板。 */
export function SystemSettingsDialog({
  initialSection = DEFAULT_SETTINGS_SECTION,
  onClose,
}: SystemSettingsDialogProps): ReactNode {
  const [activeId, setActiveId] = useState(initialSection);
  const [dirty, setDirty] = useState(false);
  const [busy, setBusy] = useState(false);
  const [pending, setPending] = useState<Leave | null>(null);
  const active = SETTINGS_SECTIONS.find((s) => s.id === activeId) ?? SETTINGS_SECTIONS[0]!;

  const leave = useCallback(
    (target: Leave) => {
      setPending(null);
      setDirty(false);
      if (target.to === "close") onClose();
      else setActiveId(target.id);
    },
    [onClose],
  );
  const request = (target: Leave): void => {
    if (busy) return;
    if (dirty) setPending(target);
    else leave(target);
  };

  return (
    <Modal
      title="系统设置"
      size="settings"
      busy={busy}
      // 确认框打开时 ESC / 遮罩表示「继续编辑」，不会误丢修改
      onClose={() => (pending !== null ? setPending(null) : request({ to: "close" }))}
    >
      <div className="settings-layout">
        <nav className="settings-nav" aria-label="设置分类">
          {SETTINGS_SECTIONS.map((s) => (
            <button
              key={s.id}
              type="button"
              className={s.id === active.id ? "active" : ""}
              aria-current={s.id === active.id ? "page" : undefined}
              disabled={busy}
              onClick={() => s.id !== active.id && request({ to: "section", id: s.id })}
            >
              {s.title}
              {s.Panel === undefined && <span className="muted">预留</span>}
            </button>
          ))}
        </nav>
        <section className="settings-panel" aria-label={active.title}>
          {pending !== null && (
            <div className="banner banner-warn settings-confirm" role="alertdialog" aria-label="放弃未保存的修改">
              <span>有未保存的修改，要放弃吗？</span>
              <Button size="sm" autoFocus onClick={() => setPending(null)}>
                继续编辑
              </Button>
              <Button size="sm" variant="danger" onClick={() => leave(pending)}>
                放弃修改
              </Button>
            </div>
          )}
          {active.Panel !== undefined ? (
            <active.Panel onDirtyChange={setDirty} onBusyChange={setBusy} />
          ) : (
            <div className="settings-scroll">
              <p className="settings-reserved muted">{active.description}</p>
            </div>
          )}
        </section>
      </div>
    </Modal>
  );
}
