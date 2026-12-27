import { afterEach, describe, expect, it, vi } from "vitest";

import { createSseParser, openSse } from "../api/sse";

function collect() {
  const events: { name: string; data: string }[] = [];
  const feed = createSseParser((name, data) => events.push({ name, data }));
  return { events, feed };
}

describe("createSseParser", () => {
  it("基本事件：event + 单行 data + 空行派发", () => {
    const { events, feed } = collect();
    feed('event: loop\ndata: {"a":1}\n\n');
    expect(events).toEqual([{ name: "loop", data: '{"a":1}' }]);
  });

  it("任意分块边界（逐字节喂入）", () => {
    const { events, feed } = collect();
    const text = 'event: progress\ndata: {"done":3}\n\nevent: end\ndata: {}\n\n';
    for (const ch of text) feed(ch);
    expect(events).toEqual([
      { name: "progress", data: '{"done":3}' },
      { name: "end", data: "{}" },
    ]);
  });

  it("多行 data 以 \\n 拼接", () => {
    const { events, feed } = collect();
    feed("event: x\ndata: line1\ndata: line2\ndata:line3\n\n");
    expect(events).toEqual([{ name: "x", data: "line1\nline2\nline3" }]);
  });

  it("注释行（: 开头）被忽略，且不触发派发", () => {
    const { events, feed } = collect();
    feed(": hb\n\nevent: e\ndata: 1\n\n");
    expect(events).toEqual([{ name: "e", data: "1" }]);
  });

  it("CRLF 与裸 CR 行尾", () => {
    const { events, feed } = collect();
    // 末尾 \r\n 完成最后一个空行派发（流末裸 \r 会被保留以等待可能的 \n）
    feed("event: a\r\ndata: 1\r\n\r\nevent: b\rdata: 2\r\r\n");
    expect(events).toEqual([
      { name: "a", data: "1" },
      { name: "b", data: "2" },
    ]);
  });

  it("CRLF 被分块截断（\\r 与 \\n 分属两块）", () => {
    const { events, feed } = collect();
    feed("event: a\ndata: 1\r");
    feed("\n\r\n");
    expect(events).toEqual([{ name: "a", data: "1" }]);
  });

  it("缺省事件名 message；无 data 的空行不派发", () => {
    const { events, feed } = collect();
    feed("data: hello\n\nevent: noop\n\n");
    expect(events).toEqual([{ name: "message", data: "hello" }]);
  });

  it("字段值只去掉单个前导空格", () => {
    const { events, feed } = collect();
    feed("data:  two-spaces\n\n");
    expect(events).toEqual([{ name: "message", data: " two-spaces" }]);
  });
});

describe("openSse", () => {
  afterEach(() => vi.unstubAllGlobals());

  it("空闲的流在 abort 后立即取消并返回，不等下一条数据", async () => {
    const cancelled = vi.fn();
    const body = new ReadableStream<Uint8Array>({
      start: (c) => c.enqueue(new TextEncoder().encode("event: log\ndata: 1\n\n")),
      cancel: cancelled,
    });
    vi.stubGlobal("fetch", async () => new Response(body));
    const ac = new AbortController();
    const events: string[] = [];
    const done = openSse("/x", {
      signal: ac.signal,
      onEvent: (name) => {
        events.push(name);
        setTimeout(() => ac.abort(), 0);
      },
    });
    await expect(done).resolves.toEqual({ ended: false });
    expect(events).toEqual(["log"]);
    expect(cancelled).toHaveBeenCalledOnce();
  });
});
