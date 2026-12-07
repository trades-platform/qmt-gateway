import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import type { BenchView } from "../../../api/types";
import { BenchErrors } from "./BenchErrors";
import { L1Metrics } from "./L1Metrics";

function mkBench(patch: Partial<BenchView> = {}): BenchView {
  return {
    bench_id: "b1",
    state: "DONE",
    target: "l1_subscribe_300",
    agent_id: "qmt-a",
    account_id: null,
    symbol: null,
    warmup: 0,
    rounds: 20,
    interval_ms: 0,
    started_us: 1,
    ended_us: 2,
    wall_us: 1_000_000,
    samples_us: [],
    errors: [],
    error_count: 0,
    stats: null,
    hb_before: null,
    hb_after: null,
    hb_after_fresh: true,
    hb_peak: null,
    sector: "上证50",
    symbol_count: 50,
    l1: {
      quote_source_agent_id: "qmt-a",
      sub_mode: "per_symbol",
      sector_total: 50,
      valid_count: 50,
      requested_count: 50,
      subscribed_count: 50,
      newly_subscribed_count: 50,
      subscribe_failed_count: 0,
      sector_resolve_us: 1000,
      subscribe_us: 2000,
      prefill_us: 3000,
      lvc_covered_count: 50,
      lvc_fresh_count: 50,
      push_rows: 120,
      push_updates: 100,
      push_symbols: 50,
      push_per_s: 100,
      push_window_us: 1_000_000,
      unsubscribe_us: 4000,
      released_count: 50,
      deferred_count: 0,
      prefill_error: null,
      teardown_error: { code: "E_TIMEOUT", msg: "unsubscribe timed out", data: null },
    },
    ...patch,
  };
}

describe("L1Metrics", () => {
  it("结果态：板块、行情源、8 项指标与退订错误", () => {
    const html = renderToStaticMarkup(<L1Metrics bench={mkBench()} sector="沪深300" />);
    expect(html).toContain("L1 批量订阅 · 上证50");
    expect(html).toContain("行情源 qmt-a");
    expect(html).toContain("50 / 50");
    expect(html).toContain("100 · 50 只");
    expect(html).toContain("100.00 /s");
    expect(html).toContain("退订：E_TIMEOUT unsubscribe timed out");
    // 头部标题/副标题单行省略且 hover 可见全文
    expect(html).toContain('class="panel-head l1-head"');
    expect(html).toContain('title="L1 批量订阅 · 上证50"');
    expect(html).toContain('title="行情源 qmt-a · per_symbol · 逐轮 get_full_tick ×50"');
  });

  it("未开始：跟随表单板块并提示需在行情源 Agent 上运行", () => {
    const html = renderToStaticMarkup(<L1Metrics bench={null} sector="  " />);
    expect(html).toContain("L1 批量订阅 · 沪深300");
    expect(html).toContain("需在当前行情源 Agent 上运行");
    expect(html).not.toContain("l1-issues");
  });
});

describe("BenchErrors", () => {
  it("无错误不渲染", () => {
    expect(renderToStaticMarkup(<BenchErrors bench={null} />)).toBe("");
    expect(renderToStaticMarkup(<BenchErrors bench={mkBench()} />)).toBe("");
  });

  it("建链失败：展示状态、错误码与消息", () => {
    const html = renderToStaticMarkup(
      <BenchErrors
        bench={mkBench({
          state: "FAILED",
          error_count: 1,
          errors: [{ i: 0, code: "E_QMT_DATA_NOT_READY", msg: "sector '沪深300' has no SH/SZ A-share constituents" }],
        })}
      />,
    );
    expect(html).toContain('role="alert"');
    expect(html).toContain("失败 · 共 1 条");
    expect(html).toContain("E_QMT_DATA_NOT_READY");
    expect(html).toContain("has no SH/SZ A-share constituents");
  });

  it("超过保留上限时提示仅保留前 N 条", () => {
    const errors = Array.from({ length: 20 }, (_, i) => ({ i, code: "E_TIMEOUT", msg: "rpc get_full_tick timed out" }));
    const html = renderToStaticMarkup(<BenchErrors bench={mkBench({ state: "FAILED", error_count: 25, errors })} />);
    expect(html).toContain("共 25 条（仅保留前 20 条）");
    expect(html.match(/<li/g)).toHaveLength(20);
  });
});
