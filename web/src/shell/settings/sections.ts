/* 系统设置分类注册表：新增一类设置只需在此登记一个面板。 */

import type { ComponentType } from "react";

import { TickflowPanel } from "./TickflowPanel";

export interface SettingsPanelProps {
  /** 有未保存修改时，切换分类或关闭弹窗会先请用户确认。 */
  onDirtyChange: (dirty: boolean) => void;
  /** 提交期间禁止关闭弹窗与切换分类。 */
  onBusyChange: (busy: boolean) => void;
}

export interface SettingsSection {
  id: string;
  title: string;
  /** 缺省表示预留分类，仅展示 description。 */
  Panel?: ComponentType<SettingsPanelProps>;
  description?: string;
}

export const FALLBACK_SECTION = "quote-fallback";

export const SETTINGS_SECTIONS: readonly SettingsSection[] = [
  { id: FALLBACK_SECTION, title: "备用行情（TickFlow）", Panel: TickflowPanel },
  {
    id: "system-variables",
    title: "系统变量",
    description: "用于集中配置站点级环境变量与默认运行参数，尚未开放。",
  },
  {
    id: "site-preferences",
    title: "站点全局配置",
    description: "用于跨页面生效的选项，如轮询策略、告警偏好与维护开关，尚未开放。",
  },
];

export const DEFAULT_SETTINGS_SECTION = SETTINGS_SECTIONS[0]!.id;
