import { useCallback, useState, type ReactNode } from "react";
import { NavLink } from "react-router-dom";

import { NAV } from "../nav";
import { SystemSettingsDialog } from "./SystemSettingsDialog";

export const SIDENAV_EXPANDED_KEY = "qgw.wb.sidenav.expanded";

export function parseSidenavExpanded(raw: string | null): boolean {
  return raw === "1" || raw === "true";
}

export function readSidenavExpanded(
  storage: Pick<Storage, "getItem"> | null = typeof localStorage !== "undefined" ? localStorage : null,
): boolean {
  if (!storage) return false;
  try {
    return parseSidenavExpanded(storage.getItem(SIDENAV_EXPANDED_KEY));
  } catch {
    return false;
  }
}

export function writeSidenavExpanded(
  expanded: boolean,
  storage: Pick<Storage, "setItem"> | null = typeof localStorage !== "undefined" ? localStorage : null,
): void {
  if (!storage) return;
  try {
    storage.setItem(SIDENAV_EXPANDED_KEY, expanded ? "1" : "0");
  } catch {
    /* 存储不可用：仅本会话有效 */
  }
}

function SidebarToggleIcon({ expanded }: { expanded: boolean }): ReactNode {
  return (
    <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <rect x="1.5" y="2.5" width="13" height="11" rx="1.5" stroke="currentColor" strokeWidth="1.3" />
      <line x1="5.5" y1="2.5" x2="5.5" y2="13.5" stroke="currentColor" strokeWidth="1.3" />
      {expanded ? (
        <path
          d="M11 6L8.5 8L11 10"
          stroke="currentColor"
          strokeWidth="1.4"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      ) : (
        <path
          d="M8.5 6L11 8L8.5 10"
          stroke="currentColor"
          strokeWidth="1.4"
          strokeLinecap="round"
          strokeLinejoin="round"
        />
      )}
    </svg>
  );
}

function SettingsIcon(): ReactNode {
  return (
    <svg width="14" height="14" viewBox="0 0 16 16" fill="none" aria-hidden="true">
      <circle cx="8" cy="8" r="2.2" stroke="currentColor" strokeWidth="1.3" />
      <path
        d="M8 1.8V3.2M8 12.8V14.2M1.8 8H3.2M12.8 8H14.2M3.6 3.6L4.6 4.6M11.4 11.4L12.4 12.4M12.4 3.6L11.4 4.6M4.6 11.4L3.6 12.4"
        stroke="currentColor"
        strokeWidth="1.3"
        strokeLinecap="round"
      />
    </svg>
  );
}

export interface SideNavProps {
  /** 仅用于测试或受控初始值；缺省时读取 localStorage 持久化状态。 */
  initialExpanded?: boolean;
  /** 仅用于测试；缺省关闭。 */
  initialSettingsOpen?: boolean;
}

/** 左侧主导航：默认 56px 图标轨，仅通过底部按钮手动切换 200px 展开态。 */
export function SideNav({ initialExpanded, initialSettingsOpen = false }: SideNavProps = {}): ReactNode {
  const [expanded, setExpanded] = useState<boolean>(() => initialExpanded ?? readSidenavExpanded());
  const [settingsOpen, setSettingsOpen] = useState<boolean>(initialSettingsOpen);

  const toggleExpanded = useCallback(() => {
    setExpanded((prev) => {
      const next = !prev;
      writeSidenavExpanded(next);
      return next;
    });
  }, []);

  const closeSettings = useCallback(() => setSettingsOpen(false), []);

  return (
    <>
      <nav
        className={`sidenav${expanded ? " expanded" : ""}`}
        aria-label="主导航"
        data-expanded={expanded ? "true" : "false"}
      >
        <div className="sidenav-list">
          {NAV.map((item) => (
            <NavLink
              key={item.path}
              to={item.path}
              title={expanded ? undefined : item.label}
              className={({ isActive }) => `sidenav-item${isActive ? " active" : ""}`}
            >
              <span className="icon" aria-hidden="true">
                {item.icon}
              </span>
              <span className="sidenav-label">{item.label}</span>
            </NavLink>
          ))}
        </div>
        <div className="sidenav-footer">
          {expanded && (
            <button
              type="button"
              className="sidenav-action sidenav-settings-btn"
              onClick={() => setSettingsOpen(true)}
              aria-label="系统设置"
              title="系统设置"
            >
              <span className="icon" aria-hidden="true">
                <SettingsIcon />
              </span>
              <span className="sidenav-label">设置</span>
            </button>
          )}
          <button
            type="button"
            className="sidenav-action sidenav-toggle-btn"
            onClick={toggleExpanded}
            aria-expanded={expanded}
            aria-label={expanded ? "收起侧边栏" : "展开侧边栏"}
            title={expanded ? "收起侧边栏" : "展开侧边栏"}
          >
            <span className="icon" aria-hidden="true">
              <SidebarToggleIcon expanded={expanded} />
            </span>
          </button>
        </div>
      </nav>
      {settingsOpen && <SystemSettingsDialog onClose={closeSettings} />}
    </>
  );
}
