import { describe, expect, it } from "vitest";

import type { TickflowBenchView, TickflowCallStats } from "../api/tickflowBench";
import { buildBenchReq, groupBenchErrors, summarizeBench } from "./tickflowBench";

const calls = (ok: number, failed: number): TickflowCallStats => ({
  ok_count: ok,
  error_count: failed,
  samples_us: [],
  stats: null,
});

function view(patch: Partial<TickflowBenchView>): TickflowBenchView {
  return {
    symbols: ["600519.SH"],
    rounds: 10,
    interval_ms: 500,
    started_us: 1,
    wall_us: 1,
    stop_reason: null,
    quotes: calls(10, 0),
    depth: calls(10, 0),
    errors: [],
    samples: [{ symbol: "600519.SH" } as TickflowBenchView["samples"][number]],
    ...patch,
  };
}

describe("TickFlow 延时测试", () => {
  it("标的支持多种分隔符并去重，参数越界给出说明", () => {
    const form = { symbols: " 600519.sh，000001.SZ 600519.SH ", rounds: 10, intervalMs: 500 };
    expect(buildBenchReq(form)).toEqual({ symbols: ["600519.SH", "000001.SZ"], rounds: 10, interval_ms: 500 });
    for (const bad of [{ symbols: "" }, { symbols: "AAPL" }, { rounds: 21 }, { rounds: 1.5 }, { intervalMs: 100 }]) {
      expect(typeof buildBenchReq({ ...form, ...bad }), JSON.stringify(bad)).toBe("string");
    }
  });

  it("结论区分正常、五档无权限、部分失败与完全失败", () => {
    expect(summarizeBench(view({}))).toEqual({ tone: "ok", text: "连接正常，行情与五档均可用", notes: [] });

    const noDepth = view({ depth: calls(0, 1), errors: [{ i: 1, api: "depth", kind: "permission" }] });
    expect(summarizeBench(noDepth)).toMatchObject({ tone: "warn", text: "行情可用，五档不可用（套餐没有此权限）" });

    const partial = view({ quotes: calls(9, 1), errors: [{ i: 4, api: "quotes", kind: "transient" }] });
    expect(summarizeBench(partial).tone).toBe("warn");

    const failed = summarizeBench(
      view({
        quotes: calls(0, 1),
        depth: calls(0, 1),
        samples: [],
        stop_reason: "auth",
        errors: [{ i: 1, api: "quotes", kind: "auth" }],
      }),
    );
    expect(failed).toMatchObject({ tone: "danger", text: "连接失败：API Key 无效" });
    expect(failed.notes[0]).toContain("完成 1/10 次后提前停止");

    expect(summarizeBench(view({ symbols: ["600519.SH", "000001.SZ"] }))).toMatchObject({
      tone: "warn",
      notes: ["未返回行情的标的：000001.SZ。"],
    });
  });

  it("错误按接口与原因归类", () => {
    expect(
      groupBenchErrors([
        { i: 2, api: "quotes", kind: "transient" },
        { i: 3, api: "depth", kind: "transient" },
        { i: 5, api: "quotes", kind: "transient" },
      ]),
    ).toEqual([
      { label: "行情 · 网络或服务异常", count: 2, first: 2 },
      { label: "五档 · 网络或服务异常", count: 1, first: 3 },
    ]);
  });
});
