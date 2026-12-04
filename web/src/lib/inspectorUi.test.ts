import { describe, expect, it } from "vitest";

import { beginSeq, bumpSeq, loopLayoutButtons, resultLayoutButton, type RightLayout, type SeqRef } from "./inspectorUi";

describe("右栏布局按钮：语义直观且 aria-label 与动作一致", () => {
  it("结果面板：双栏时最大化自身（而非收起自身）", () => {
    expect(resultLayoutButton("split")).toEqual({
      label: "最大化 ⤢",
      ariaLabel: "最大化结果面板",
      title: "收起下方闭环面板，最大化点测结果",
      next: "result-max",
    });
    expect(resultLayoutButton("result-max")).toMatchObject({ label: "恢复双栏", ariaLabel: "恢复双栏布局", next: "split" });
    expect(resultLayoutButton("loop-max")).toMatchObject({ label: "展开 ▴", ariaLabel: "展开结果面板", next: "split" });
  });

  it("闭环面板：双栏时收起 / 最大化对称；被收起时展开；独占时恢复双栏", () => {
    expect(loopLayoutButtons("split").map((b) => [b.label, b.ariaLabel, b.next])).toEqual([
      ["收起 ▾", "收起闭环面板", "result-max"],
      ["最大化 ⤢", "最大化闭环面板", "loop-max"],
    ]);
    expect(loopLayoutButtons("result-max").map((b) => [b.label, b.ariaLabel, b.next])).toEqual([["展开 ▴", "展开闭环面板", "split"]]);
    expect(loopLayoutButtons("loop-max").map((b) => [b.label, b.ariaLabel, b.next])).toEqual([["恢复双栏", "恢复双栏布局", "split"]]);
  });

  it("「恢复双栏」按钮 aria-label 不再是反向的「收起…」，且两面板在每种布局下都能回到双栏", () => {
    const layouts: RightLayout[] = ["split", "result-max", "loop-max"];
    for (const l of layouts) {
      const all = [resultLayoutButton(l), ...loopLayoutButtons(l)];
      for (const b of all) {
        if (b.label === "恢复双栏") expect(b.ariaLabel).toBe("恢复双栏布局");
        expect(b.next).not.toBe(l);
      }
      if (l !== "split") expect(all.some((b) => b.next === "split")).toBe(true);
    }
  });
});

describe("prefill 请求代数守卫（换账户 / 改标的后丢弃迟到响应）", () => {
  function deferred<T>(): { promise: Promise<T>; resolve: (v: T) => void; reject: (e: unknown) => void } {
    let resolve!: (v: T) => void;
    let reject!: (e: unknown) => void;
    const promise = new Promise<T>((res, rej) => {
      resolve = res;
      reject = rej;
    });
    return { promise, resolve, reject };
  }

  /** 与 OrderLoopCard.doPrefill 同构：仅最新一代请求可落状态。 */
  async function prefill(ref: SeqRef, req: Promise<string>, applied: string[]): Promise<void> {
    const isCurrent = beginSeq(ref);
    try {
      const v = await req;
      if (isCurrent()) applied.push(v);
    } catch (e) {
      if (isCurrent()) applied.push(`err:${String(e)}`);
    }
  }

  it("旧标的慢响应在改标的后返回 → 被丢弃；新请求正常落地", async () => {
    const ref: SeqRef = { current: 0 };
    const applied: string[] = [];
    const slow = deferred<string>();
    const fast = deferred<string>();
    const a = prefill(ref, slow.promise, applied);
    bumpSeq(ref); // 用户改 symbol
    const b = prefill(ref, fast.promise, applied);
    fast.resolve("510300.SH");
    await b;
    slow.resolve("000001.SZ");
    await a;
    expect(applied).toEqual(["510300.SH"]);
  });

  it("换账户后旧请求报错同样被丢弃", async () => {
    const ref: SeqRef = { current: 0 };
    const applied: string[] = [];
    const req = deferred<string>();
    const p = prefill(ref, req.promise, applied);
    bumpSeq(ref); // 换账户
    req.reject("E_TIMEOUT");
    await p;
    expect(applied).toEqual([]);
  });

  it("无上下文变化时响应正常落地", async () => {
    const ref: SeqRef = { current: 0 };
    const applied: string[] = [];
    await prefill(ref, Promise.resolve("ok"), applied);
    expect(applied).toEqual(["ok"]);
  });
});
