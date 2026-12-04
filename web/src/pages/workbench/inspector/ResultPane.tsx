import { useMemo, useState, type ReactNode } from "react";

import type { KBar, ProbeResp } from "../../../api/types";
import { fmtBp, fmtE4, fmtInt, fmtUs } from "../../../lib/format";
import { DataTable, type Column } from "../../../ui/DataTable";
import { Dot } from "../../../ui/Dot";
import { KvTable, type KvRow } from "../../../ui/KvTable";
import { Tabs } from "../../../ui/Tabs";
import { JsonViewer } from "./JsonViewer";
import { KlineMini } from "./KlineMini";
import { Level1Book, type QuoteEntry } from "./Level1Book";
import type { ProbeSelection } from "./ProbeList";

type Rec = Record<string, unknown>;

function isRecord(v: unknown): v is Rec {
  return typeof v === "object" && v !== null && !Array.isArray(v);
}

/** 金额类键 → 2 位；其余 *_e4 → 4 位。 */
const AMOUNT_HINT = /amount|asset|cash|value|debt|pnl|margin|quota|fee|balance|commission|withdrawable|interest/i;

function fmtCell(key: string, v: unknown): ReactNode {
  if (v === null || v === undefined) return "--";
  if (typeof v === "number") {
    // 防御：诊断 RPC 若返回浮点 *_e4/_bp/_us 字段，退回浮点展示而非击穿整页
    if (!Number.isSafeInteger(v)) return Number.isFinite(v) ? v.toFixed(3) : "--";
    if (key.endsWith("_e4")) return fmtE4(v, AMOUNT_HINT.test(key) ? 2 : 4);
    if (key.endsWith("_bp")) return fmtBp(v);
    if (key.endsWith("_us")) return fmtUs(v);
    return fmtInt(v);
  }
  if (typeof v === "boolean") return v ? "true" : "false";
  if (Array.isArray(v) || isRecord(v)) return JSON.stringify(v);
  return String(v);
}

/** 通用对象 → KvTable 行。 */
function kvRows(obj: Rec): KvRow[] {
  return Object.entries(obj).map(([k, v]) => ({ k, v: fmtCell(k, v) }));
}

/** 通用对象数组 → 自动列 DataTable。 */
function AutoTable({
  rows,
  highlight,
}: {
  rows: Rec[];
  highlight?: (row: Rec) => boolean;
}): ReactNode {
  const columns = useMemo<Column<Rec>[]>(() => {
    const keys: string[] = [];
    for (const row of rows.slice(0, 20)) {
      for (const k of Object.keys(row)) {
        if (!keys.includes(k)) keys.push(k);
      }
    }
    return keys.map((k) => ({
      key: k,
      title: k,
      numeric: rows.some((r) => typeof r[k] === "number"),
      render: (row) => fmtCell(k, row[k]),
    }));
  }, [rows]);
  return <DataTable columns={columns} rows={rows} rowKey={(_, i) => i} highlight={highlight} empty="空集合" />;
}

function Structured({ resp, sessionTag }: { resp: ProbeResp; sessionTag: string | null }): ReactNode {
  const r = resp.result;
  const tagHit = (row: Rec): boolean => sessionTag !== null && row["remark"] === sessionTag;

  switch (resp.probe) {
    case "query_account":
      return isRecord(r) ? <KvTable rows={kvRows(r)} /> : <AutoTable rows={[]} />;
    case "query_positions":
      return isRecord(r) && Array.isArray(r["positions"]) ? (
        <AutoTable rows={r["positions"] as Rec[]} />
      ) : (
        <div className="table-empty">空集合</div>
      );
    case "query_debts":
      return isRecord(r) && Array.isArray(r["debts"]) ? (
        <AutoTable rows={r["debts"] as Rec[]} />
      ) : (
        <div className="table-empty">空集合</div>
      );
    case "query_orders":
      return isRecord(r) && Array.isArray(r["orders"]) ? (
        <>
          <div className="result-summary">
            <span>
              count {fmtInt(r["count"] as number)} / total_seen {fmtInt(r["total_seen"] as number)}
            </span>
            {sessionTag && <span className="muted">高亮 remark == 本会话 broker_tag</span>}
          </div>
          <AutoTable rows={r["orders"] as Rec[]} highlight={tagHit} />
        </>
      ) : (
        <div className="table-empty">空集合</div>
      );
    case "query_trades":
      return isRecord(r) && Array.isArray(r["trades"]) ? (
        <>
          <div className="result-summary">
            <span>
              count {fmtInt(r["count"] as number)} / total_seen {fmtInt(r["total_seen"] as number)}
            </span>
          </div>
          <AutoTable rows={r["trades"] as Rec[]} />
        </>
      ) : (
        <div className="table-empty">空集合</div>
      );
    case "get_instrument_detail":
      return isRecord(r) ? <KvTable rows={kvRows(r)} /> : null;
    case "get_market_data": {
      if (!isRecord(r) || !Array.isArray(r["bars"])) return null;
      const bars = r["bars"] as KBar[];
      const tick = typeof r["tick_e4"] === "number" ? (r["tick_e4"] as number) : null;
      const nTotal = typeof r["n_bars"] === "number" ? (r["n_bars"] as number) : bars.length;
      const truncated = r["truncated"] === true;
      return (
        <div style={{ padding: "8px 10px" }}>
          <KlineMini bars={bars} tickE4={tick} />
          <div className="muted" style={{ fontSize: 12, marginTop: 4 }}>
            {nTotal} bars · {String(r["period"] ?? "")}
            {truncated && nTotal > bars.length ? ` · 图表仅显示最近 ${bars.length} 根` : ""}
          </div>
        </div>
      );
    }
    case "quote_snapshot": {
      if (!isRecord(r) || !isRecord(r["entry"])) return null;
      return (
        <Level1Book
          entry={r["entry"] as unknown as QuoteEntry}
          meta={{
            first_tick_ms: typeof r["first_tick_ms"] === "number" ? (r["first_tick_ms"] as number) : undefined,
            source_agent_id: typeof r["source_agent_id"] === "string" ? (r["source_agent_id"] as string) : undefined,
            subscribed: r["subscribed"] === true,
          }}
        />
      );
    }
    default:
      // sys.ping / sys.info / sys.dispatch_status / reconcile 等：通用键值
      return isRecord(r) ? (
        <KvTable rows={kvRows(r)} />
      ) : r === null || r === undefined ? (
        <div className="table-empty">无结果</div>
      ) : (
        <div className="table-empty">{JSON.stringify(r)}</div>
      );
  }
}

const STATUS_LABEL = { OK: "OK", FAIL: "FAIL", SKIP: "SKIP" } as const;

/** 模式 1 右上：结构化 / 原始 JSON 双视图。 */
export function ResultPane({
  selection,
  sessionTag,
}: {
  selection: ProbeSelection | null;
  sessionTag: string | null;
}): ReactNode {
  const [tab, setTab] = useState<"structured" | "raw">("structured");
  const resp = selection?.resp ?? null;

  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">结果</span>
        {resp && (
          <>
            <span className="status-inline">
              <Dot tone={resp.status === "OK" ? "ok" : resp.status === "FAIL" ? "danger" : "skip"} />
              <span>{STATUS_LABEL[resp.status]}</span>
            </span>
            <span className="muted">{resp.probe}</span>
            <span className="num muted">{fmtUs(resp.latency_us)} ms</span>
          </>
        )}
        <span className="spacer" />
        <Tabs
          items={[
            { id: "structured", label: "结构化" },
            { id: "raw", label: "原始 JSON" },
          ]}
          active={tab}
          onChange={(id) => setTab(id as "structured" | "raw")}
        />
      </div>
      {resp && (
        <div className="result-summary">
          <span>{resp.summary}</span>
          {resp.error && (
            <span className="err-text">
              {resp.error.code}: {resp.error.msg}
            </span>
          )}
          {resp.steps.length > 0 && (
            <span className="muted">
              steps:{" "}
              {resp.steps.map((s) => `${s.name} ${fmtUs(s.latency_us)}ms`).join(" / ")}
            </span>
          )}
        </div>
      )}
      <div className={`panel-body${tab === "raw" ? " flush" : ""}`}>
        {selection === null ? (
          <div className="table-empty">运行左侧点测后在此查看结果</div>
        ) : tab === "structured" ? (
          resp ? (
            <Structured resp={resp} sessionTag={sessionTag} />
          ) : (
            <div className="table-empty">请求失败（HTTP 级）</div>
          )
        ) : (
          <JsonViewer raw={selection.raw} />
        )}
      </div>
    </div>
  );
}
