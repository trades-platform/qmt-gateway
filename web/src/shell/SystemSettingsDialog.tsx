import { useEffect, type ReactNode } from "react";

import { Button } from "../ui/Button";
import { Tag } from "../ui/Tag";

export interface SystemSettingSection {
  id: string;
  title: string;
  description: string;
  status: string;
}

/** 预留的系统级设置分区清单；后续新增系统配置项可直接在此扩展或替换为独立面板。 */
export const SYSTEM_SETTING_SECTIONS: readonly SystemSettingSection[] = [
  {
    id: "system-variables",
    title: "系统变量",
    description: "用于集中配置站点级环境变量与默认运行参数，后续接入服务端系统变量管理接口。",
    status: "预留",
  },
  {
    id: "site-preferences",
    title: "站点全局配置",
    description: "预留给跨页面生效的网站系统级选项（如全局轮询策略、告警偏好与维护开关）。",
    status: "预留",
  },
];

export interface SystemSettingsDialogProps {
  onClose: () => void;
}

/** 网站系统级设置弹窗（占位入口，结构按分区预留以便后续扩展）。 */
export function SystemSettingsDialog({ onClose }: SystemSettingsDialogProps): ReactNode {
  useEffect(() => {
    const onKey = (e: KeyboardEvent): void => {
      if (e.key === "Escape") onClose();
    };
    document.addEventListener("keydown", onKey);
    return () => document.removeEventListener("keydown", onKey);
  }, [onClose]);

  return (
    <div
      className="modal-mask"
      role="dialog"
      aria-modal="true"
      aria-label="系统设置"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div className="modal-card">
        <div className="modal-head">
          <h3>系统设置</h3>
          <Button size="sm" variant="ghost" onClick={onClose}>
            关闭
          </Button>
        </div>
        <div className="modal-body">
          <div className="modal-note muted">
            此处为网站系统级设置预留入口，后续将统一承载系统变量及其他站点级配置。
          </div>
          <div className="settings-section-list">
            {SYSTEM_SETTING_SECTIONS.map((sec) => (
              <section key={sec.id} className="settings-section" aria-label={sec.title}>
                <div className="settings-section-head">
                  <span className="settings-section-title">{sec.title}</span>
                  <Tag tone="default">{sec.status}</Tag>
                </div>
                <p className="settings-section-desc">{sec.description}</p>
              </section>
            ))}
          </div>
          <div className="modal-foot">
            <Button variant="primary" onClick={onClose}>
              关闭
            </Button>
          </div>
        </div>
      </div>
    </div>
  );
}
