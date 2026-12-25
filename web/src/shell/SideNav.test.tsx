import { renderToStaticMarkup } from "react-dom/server";
import { StaticRouter } from "react-router-dom/server";
import { describe, expect, it } from "vitest";

import { NAV } from "../nav";
import {
  SIDENAV_EXPANDED_KEY,
  SideNav,
  parseSidenavExpanded,
  readSidenavExpanded,
  writeSidenavExpanded,
} from "./SideNav";
import { SYSTEM_SETTING_SECTIONS, SystemSettingsDialog } from "./SystemSettingsDialog";

function makeMemoryStorage(initial: Record<string, string> = {}): Pick<Storage, "getItem" | "setItem"> & {
  data: Record<string, string>;
} {
  const data: Record<string, string> = { ...initial };
  return {
    data,
    getItem: (k: string) => (k in data ? data[k]! : null),
    setItem: (k: string, v: string) => {
      data[k] = v;
    },
  };
}

describe("SideNav 折叠状态持久化", () => {
  it("parseSidenavExpanded：仅 1 / true 视为展开，其余默认收起", () => {
    expect(parseSidenavExpanded("1")).toBe(true);
    expect(parseSidenavExpanded("true")).toBe(true);
    expect(parseSidenavExpanded("0")).toBe(false);
    expect(parseSidenavExpanded("false")).toBe(false);
    expect(parseSidenavExpanded(null)).toBe(false);
    expect(parseSidenavExpanded("invalid")).toBe(false);
  });

  it("readSidenavExpanded / writeSidenavExpanded：正常读写并容忍存储异常", () => {
    const store = makeMemoryStorage();
    expect(readSidenavExpanded(store)).toBe(false);

    writeSidenavExpanded(true, store);
    expect(store.data[SIDENAV_EXPANDED_KEY]).toBe("1");
    expect(readSidenavExpanded(store)).toBe(true);

    writeSidenavExpanded(false, store);
    expect(store.data[SIDENAV_EXPANDED_KEY]).toBe("0");
    expect(readSidenavExpanded(store)).toBe(false);

    const broken: Pick<Storage, "getItem" | "setItem"> = {
      getItem: () => {
        throw new Error("denied");
      },
      setItem: () => {
        throw new Error("denied");
      },
    };
    expect(readSidenavExpanded(broken)).toBe(false);
    expect(() => writeSidenavExpanded(true, broken)).not.toThrow();
    expect(readSidenavExpanded(null)).toBe(false);
  });

  it("全局 localStorage getter 抛 SecurityError 时安全降级且不阻断 SideNav 渲染", () => {
    const origDesc = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
    Object.defineProperty(globalThis, "localStorage", {
      configurable: true,
      get() {
        const err = new Error("denied");
        err.name = "SecurityError";
        throw err;
      },
    });
    try {
      expect(() => readSidenavExpanded()).not.toThrow();
      expect(readSidenavExpanded()).toBe(false);
      expect(() => writeSidenavExpanded(true)).not.toThrow();
      const html = renderToStaticMarkup(
        <StaticRouter location="/workbench">
          <SideNav />
        </StaticRouter>,
      );
      expect(html).toContain('data-expanded="false"');
    } finally {
      if (origDesc) {
        Object.defineProperty(globalThis, "localStorage", origDesc);
      } else {
        delete (globalThis as { localStorage?: unknown }).localStorage;
      }
    }
  });
});

describe("SideNav 渲染与交互结构", () => {
  it("收起状态：仅显示底部展开按钮，不渲染设置按钮", () => {
    const html = renderToStaticMarkup(
      <StaticRouter location="/workbench">
        <SideNav initialExpanded={false} />
      </StaticRouter>,
    );
    expect(html).toContain('class="sidenav"');
    expect(html).toContain('data-expanded="false"');
    expect(html).toContain('aria-expanded="false"');
    expect(html).toContain('aria-label="展开侧边栏"');
    for (const item of NAV) {
      expect(html).toContain(`title="${item.label}"`);
    }
    expect(html).not.toContain("sidenav-settings-btn");
    expect(html).not.toContain('aria-label="系统设置"');
  });

  it("展开状态：底部同时渲染设置按钮与收起按钮，移除收起态 title 提示", () => {
    const html = renderToStaticMarkup(
      <StaticRouter location="/strategies">
        <SideNav initialExpanded={true} />
      </StaticRouter>,
    );
    expect(html).toContain('class="sidenav expanded"');
    expect(html).toContain('data-expanded="true"');
    expect(html).toContain('aria-expanded="true"');
    expect(html).toContain('aria-label="收起侧边栏"');
    expect(html).toContain("sidenav-settings-btn");
    expect(html).toContain('aria-label="系统设置"');
    expect(html).toContain(">设置<");
    expect(html).toContain('class="sidenav-item active"');
    expect(html).not.toContain('title="策略控制与配置"');
  });

  it("系统设置弹窗：渲染网站系统级设置占位分区（含系统变量）", () => {
    const html = renderToStaticMarkup(
      <StaticRouter location="/workbench">
        <SideNav initialExpanded={true} initialSettingsOpen={true} />
      </StaticRouter>,
    );
    expect(html).toContain('role="dialog"');
    expect(html).toContain('aria-modal="true"');
    expect(html).toContain('aria-label="系统设置"');
    for (const sec of SYSTEM_SETTING_SECTIONS) {
      expect(html).toContain(sec.title);
    }

    const standalone = renderToStaticMarkup(<SystemSettingsDialog onClose={() => undefined} />);
    expect(standalone).toContain("系统变量");
    expect(standalone).toContain("关闭");
  });
});
