/* 交互测试辅助：在 happy-dom 中挂载组件并模拟输入。测试文件需声明 `@vitest-environment happy-dom`。 */

import { act, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { vi } from "vitest";

export interface MountedDom {
  host: HTMLElement;
  find: <T extends HTMLElement>(selector: string) => T;
  button: (text: string) => HTMLButtonElement;
  /** 模拟用户在输入框或下拉框中改值 */
  change: (el: HTMLInputElement | HTMLSelectElement, value: string) => Promise<void>;
  click: (el: HTMLElement) => Promise<void>;
  submit: (form: HTMLElement) => Promise<void>;
  unmount: () => Promise<void>;
}

export async function mountDom(node: ReactNode): Promise<MountedDom> {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true);
  const host = document.body.appendChild(document.createElement("div"));
  const root = createRoot(host);
  await act(async () => root.render(node));
  return {
    host,
    find: <T extends HTMLElement>(selector: string): T => {
      const el = host.querySelector<T>(selector);
      if (!el) throw new Error(`not found: ${selector}`);
      return el;
    },
    button: (text) => {
      const el = [...host.querySelectorAll("button")].find((b) => b.textContent?.includes(text));
      if (!el) throw new Error(`button not found: ${text}`);
      return el;
    },
    change: (el, value) =>
      act(async () => {
        // React 会忽略直接赋值，须调用原型上的 setter
        const proto = el instanceof HTMLSelectElement ? HTMLSelectElement.prototype : HTMLInputElement.prototype;
        Object.getOwnPropertyDescriptor(proto, "value")!.set!.call(el, value);
        el.dispatchEvent(new Event(el instanceof HTMLSelectElement ? "change" : "input", { bubbles: true }));
      }),
    click: (el) => act(async () => el.click()),
    submit: (form) =>
      act(async () => {
        form.dispatchEvent(new Event("submit", { bubbles: true, cancelable: true }));
      }),
    unmount: async () => {
      await act(async () => root.unmount());
      host.remove();
    },
  };
}
