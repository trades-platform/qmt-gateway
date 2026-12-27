/* SSE 客户端（§7.3）：fetch 流读取（可带鉴权头），解析 event:/多行 data:/注释行/CRLF。 */

import { ApiHttpError, authHeaders, notifyUnauthorized } from "./client";

export type SseEventHandler = (name: string, data: string) => void;

/**
 * 增量 SSE 解析器。feed() 接受任意分块文本；完整事件（空行结尾）时回调 onEvent。
 * 规则对齐 SSE 规范：行以 CRLF/LF/CR 分隔；`:` 开头为注释；`event:` 设置事件名；
 * 多条 `data:` 以 "\n" 拼接；字段值去掉单个前导空格。
 */
export function createSseParser(onEvent: SseEventHandler): (chunk: string) => void {
  let buf = "";
  let evName = "message";
  let dataLines: string[] = [];

  const dispatch = (): void => {
    if (dataLines.length > 0) onEvent(evName, dataLines.join("\n"));
    evName = "message";
    dataLines = [];
  };

  const processLine = (line: string): void => {
    if (line === "") {
      dispatch();
      return;
    }
    if (line.startsWith(":")) return;
    const colon = line.indexOf(":");
    let field: string;
    let value: string;
    if (colon === -1) {
      field = line;
      value = "";
    } else {
      field = line.slice(0, colon);
      value = line.slice(colon + 1);
      if (value.startsWith(" ")) value = value.slice(1);
    }
    if (field === "event") evName = value;
    else if (field === "data") dataLines.push(value);
  };

  return (chunk: string) => {
    buf += chunk;
    let start = 0;
    let i = 0;
    while (i < buf.length) {
      const ch = buf[i];
      if (ch === "\n") {
        processLine(buf.slice(start, i));
        i += 1;
        start = i;
      } else if (ch === "\r") {
        if (i === buf.length - 1) break; // 可能是 CRLF 被分块截断，等待下一块
        processLine(buf.slice(start, i));
        i += buf[i + 1] === "\n" ? 2 : 1;
        start = i;
      } else {
        i += 1;
      }
    }
    buf = buf.slice(start);
  };
}

export interface OpenSseOptions {
  /** data 已尝试 JSON.parse（失败则给原始字符串）。 */
  onEvent: (name: string, data: unknown) => void;
  signal?: AbortSignal;
}

export interface OpenSseResult {
  /** 是否收到 `end` 事件（服务端正常收官）。false → 调用方应降级轮询。 */
  ended: boolean;
}

/** 打开 SSE 流并读到结束（或 signal abort / 网络断开）。 */
export async function openSse(path: string, opts: OpenSseOptions): Promise<OpenSseResult> {
  let res: Response;
  try {
    res = await fetch(path, { headers: { ...authHeaders() }, signal: opts.signal ?? null });
  } catch (e) {
    if (opts.signal?.aborted) return { ended: false };
    throw e;
  }
  if (res.status === 401) {
    notifyUnauthorized();
    const raw = await res.text();
    throw new ApiHttpError(401, "E_UNAUTHENTICATED", "unauthorized", null, raw);
  }
  if (!res.ok || !res.body) {
    const raw = await res.text();
    let code = "E_INTERNAL";
    let msg = res.statusText || `HTTP ${res.status}`;
    let data: unknown | null = null;
    try {
      const env = JSON.parse(raw) as { error?: { code?: string; msg?: string; data?: unknown } };
      if (env.error) {
        code = typeof env.error.code === "string" ? env.error.code : code;
        msg = typeof env.error.msg === "string" ? env.error.msg : msg;
        data = env.error.data ?? null;
      }
    } catch {
      /* 非 JSON 错误体 */
    }
    throw new ApiHttpError(res.status, code, msg, data, raw);
  }

  let ended = false;
  const parse = createSseParser((name, data) => {
    if (name === "end") ended = true;
    let parsed: unknown = data;
    try {
      parsed = JSON.parse(data);
    } catch {
      /* 保留原文 */
    }
    opts.onEvent(name, parsed);
  });

  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  // 只释放锁不会关闭连接：空闲的流会一直占着浏览器的同域连接数
  const cancel = (): void => void reader.cancel().catch(() => undefined);
  opts.signal?.addEventListener("abort", cancel, { once: true });
  try {
    if (opts.signal?.aborted) cancel();
    for (;;) {
      const { done, value } = await reader.read();
      if (done || opts.signal?.aborted) break;
      parse(decoder.decode(value, { stream: true }));
    }
    const tail = decoder.decode();
    if (tail) parse(tail);
  } catch (e) {
    if (opts.signal?.aborted) return { ended };
    throw e;
  } finally {
    opts.signal?.removeEventListener("abort", cancel);
    reader.releaseLock();
  }
  return { ended };
}
