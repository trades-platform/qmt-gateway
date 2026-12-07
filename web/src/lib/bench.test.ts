import { describe, expect, it } from "vitest";

import type { L1SubMetrics } from "../api/types";
import { benchPhaseLabel, fmtRatio, l1MetricCells, validateL1Params } from "./bench";

function mkL1(patch: Partial<L1SubMetrics> = {}): L1SubMetrics {
  return {
    quote_source_agent_id: "qmt-a",
    sub_mode: "per_symbol",
    sector_total: 300,
    valid_count: 300,
    requested_count: 300,
    subscribed_count: 300,
    newly_subscribed_count: 298,
    subscribe_failed_count: 0,
    sector_resolve_us: 12_345,
    subscribe_us: 1_234_567,
    prefill_us: 45_678,
    lvc_covered_count: 299,
    lvc_fresh_count: 299,
    push_rows: 300,
    push_updates: 0,
    push_symbols: 0,
    push_per_s: 0,
    push_window_us: 2_000_000,
    unsubscribe_us: 456_789,
    released_count: 298,
    deferred_count: 0,
    prefill_error: null,
    teardown_error: null,
    ...patch,
  };
}

describe("validateL1Params", () => {
  it("接受默认值与边界", () => {
    expect(validateL1Params("沪深300", 300)).toBeNull();
    expect(validateL1Params("  上证50 ", 1)).toBeNull();
    expect(validateL1Params("x".repeat(128), 500)).toBeNull();
  });

  it("拒绝空/超长/控制字符板块与越界或非整数数量", () => {
    expect(validateL1Params("   ", 300)).toMatch(/不能为空/);
    expect(validateL1Params("x".repeat(129), 300)).toMatch(/128/);
    expect(validateL1Params("沪深\u0001300", 300)).toMatch(/控制字符/);
    expect(validateL1Params("沪深\u0085300", 300)).toMatch(/控制字符/);
    for (const n of [0, 501, 1.5, Number.NaN]) expect(validateL1Params("沪深300", n)).toMatch(/1\.\.500/);
  });
});

describe("l1MetricCells", () => {
  it("无结果时 8 格全为 --", () => {
    const cells = l1MetricCells(null);
    expect(cells).toHaveLength(8);
    expect(cells.every((c) => c.v === "--")).toBe(true);
  });

  it("盘后：有覆盖率、无有效推送；耗时按 ms 3 位", () => {
    const by = Object.fromEntries(l1MetricCells(mkL1()).map((c) => [c.k, c]));
    expect(by["标的数"].v).toBe("300 / 300");
    expect(by["批量订阅"].v).toBe("1234.567 ms");
    expect(by["LVC 覆盖"].v).toBe("99.7%");
    expect(by["推送更新"].v).toBe("0 · 0 只");
    expect(by["推送更新"].title).toContain("原始推送行 300");
    expect(by["推送吞吐"].v).toBe("0.00 /s");
    expect(by["退订"].title).toContain("独占订阅 298");
    expect(by["退订"].title).not.toContain("延迟回收");
  });

  it("QMT 拒绝部分订阅：标的数为 已订阅/请求，覆盖率仍以请求数为分母", () => {
    const by = Object.fromEntries(
      l1MetricCells(mkL1({ subscribed_count: 298, subscribe_failed_count: 2, lvc_covered_count: 300 })).map((c) => [c.k, c]),
    );
    expect(by["标的数"].v).toBe("298 / 300");
    expect(by["标的数"].title).toContain("QMT 拒绝 2");
    expect(by["LVC 覆盖"].v).toBe("100.0%");
  });

  it("无可用行情源时退订延迟回收如实展示", () => {
    const by = Object.fromEntries(l1MetricCells(mkL1({ released_count: 0, deferred_count: 300 })).map((c) => [c.k, c]));
    expect(by["退订"].title).toContain("延迟回收 300 只");
  });

  it("预填/退订错误进入 title，未到达阶段显示 --", () => {
    const by = Object.fromEntries(
      l1MetricCells(
        mkL1({
          prefill_us: null,
          unsubscribe_us: null,
          prefill_error: { code: "E_TIMEOUT", msg: "rpc timed out", data: null },
          teardown_error: { code: "E_AGENT_OFFLINE", msg: "agent gone", data: null },
        }),
      ).map((c) => [c.k, c]),
    );
    expect(by["LVC 预填"].v).toBe("--");
    expect(by["LVC 预填"].title).toContain("E_TIMEOUT");
    expect(by["退订"].title).toContain("E_AGENT_OFFLINE");
  });
});

describe("misc", () => {
  it("fmtRatio 整数运算 1 位小数，分母 0 → --", () => {
    expect(fmtRatio(1, 3)).toBe("33.3%");
    expect(fmtRatio(300, 300)).toBe("100.0%");
    expect(fmtRatio(0, 0)).toBe("--");
  });

  it("阶段中文标签", () => {
    expect(["SETUP", "WARMUP", "MEASURE", "TEARDOWN"].map((p) => benchPhaseLabel(p as never))).toEqual([
      "建链",
      "预热",
      "正式",
      "退订",
    ]);
  });
});
