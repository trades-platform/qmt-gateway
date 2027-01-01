/* 六张共用横轴和十字线的历史图。

   横轴是交易时段里的数据点，不是连续时间，省去夜间、午休和周末。没有采集的点画斜纹，折线断开，不画 0。 */

import { memo, useState, type KeyboardEvent, type PointerEvent, type ReactNode } from "react";

import { fmtInt } from "../../lib/format";

import { STEP_S, type HistoryModel, type HistoryPoint, type MetricId } from "./history";
import { dayTime, latencyText, queryErrorText } from "./texts";

const W = 1000;
const H = 84;

interface ChartDef {
  id: MetricId;
  title: string;
  kind: "bar" | "line";
  /** 折线取哪个分位数；`sub` 为虚线 */
  main?: "p95" | "p99";
  sub?: "p50";
  /** 对数轴至少画到的范围，10 的幂 */
  axis?: readonly [number, number];
}

const CHARTS: readonly ChartDef[] = [
  { id: "orders", title: "下单数", kind: "bar" },
  { id: "ack", title: "柜台确认耗时 p95", kind: "line", main: "p95", sub: "p50", axis: [4, 6] },
  { id: "bad", title: "Agent 超时和报错", kind: "bar" },
  { id: "busy", title: "策略被限流", kind: "bar" },
  { id: "rows", title: "行情行数", kind: "bar" },
  { id: "loop", title: "事件循环延迟 p99", kind: "line", main: "p99", axis: [3, 5] },
];

export function pointLabel(m: HistoryModel, p: HistoryPoint): string {
  return m.step === "1d" ? dayTime(p.t).slice(0, 5) : dayTime(p.t);
}

const STATE_TEXT: Partial<Record<HistoryPoint["state"], string>> = { gap: "未采集", before: "没有数据" };

interface Readout {
  text: string;
  note: string;
  nil: boolean;
}

/** 某一点上一张图的读数。没采集、没有样本、样本太少分别说明。 */
export function readPoint(m: HistoryModel, c: ChartDef, p: HistoryPoint): Readout {
  const slot =
    c.id === "ack" && m.ackStep !== m.step
      ? `${dayTime(p.ackT!)}–${dayTime(p.ackT! + STEP_S[m.ackStep]).slice(6)}`
      : pointLabel(m, p);
  const missing = STATE_TEXT[p.state];
  if (missing) return { text: missing, note: slot, nil: true };
  const cell = p.values[c.id];
  const partial = p.state === "partial" ? "，数据不全" : "";
  if (!cell) return { text: "没有数据", note: slot, nil: true };
  if (c.kind === "bar") {
    const unknown = c.id === "orders" ? (p.values.unknown?.n ?? 0) : 0;
    return { text: fmtInt(cell.n), note: `${slot}${partial}${unknown ? `，结果不明 ${unknown}` : ""}`, nil: false };
  }
  const v = cell[c.main!];
  const note = `${slot}，样本 ${fmtInt(cell.n)}${partial}`;
  if (v === null) return { text: cell.n ? "样本太少" : "没有样本", note, nil: true };
  return { text: latencyText(v), note, nil: false };
}

/** 没有指向任何点时：次数给合计，耗时给最高的一段 */
function readAll(m: HistoryModel, c: ChartDef): Readout {
  if (c.kind === "bar") {
    const rows = m.points.filter((p) => p.epoch === m.epoch && p.values[c.id]);
    if (rows.length === 0) return { text: "没有数据", note: "", nil: true };
    const mixed = m.points.some((p) => p.epoch !== null && p.epoch !== m.epoch);
    const note = mixed
      ? "合计，只含恢复数据库之后"
      : m.points.some((p) => p.state !== "ok")
        ? "合计，不含未采集时段"
        : "合计";
    return { text: fmtInt(rows.reduce((a, p) => a + (p.values[c.id]!.n ?? 0), 0)), note, nil: false };
  }
  const values = m.points.map((p) => p.values[c.id]?.[c.main!] ?? null).filter((v): v is number => v !== null);
  const each = m.step === "1d" ? "天" : "段";
  const every = c.id === "ack" && m.ackStep !== m.step ? "，每点 30 分钟" : "";
  if (values.length === 0) return { text: "样本太少", note: `算不出 ${c.main}${every}`, nil: true };
  return {
    text: latencyText(Math.max(...values)),
    note: `最高一${each}${c.sub ? "，虚线为 p50" : ""}${every}`,
    nil: false,
  };
}

interface Axis {
  labels: { y: number; text: string }[];
  y: (v: number) => number;
}

function axisOf(c: ChartDef, points: readonly HistoryPoint[]): Axis {
  if (c.kind === "bar") {
    const top = Math.max(1, ...points.map((p) => p.values[c.id]?.n ?? 0));
    const text = top >= 1e4 ? `${(top / 1e4).toFixed(top >= 1e5 ? 0 : 1)} 万` : fmtInt(top);
    return {
      y: (v) => H - (v / top) * (H - 6),
      labels: [
        { y: 6, text },
        { y: H - 6, text: "0" },
      ],
    };
  }
  const logs = points
    .flatMap((p) => [p.values[c.id]?.[c.main!], c.sub && p.values[c.id]?.[c.sub]])
    .filter((v): v is number => typeof v === "number")
    .map(Math.log10);
  const lo = Math.min(c.axis![0], ...logs.map(Math.floor));
  const hi = Math.max(c.axis![1], ...logs) + 0.15;
  const y = (v: number): number => H - 4 - ((Math.log10(v) - lo) / (hi - lo)) * (H - 8);
  const labels = [];
  for (let e = lo; e <= hi; e++) labels.push({ y: y(10 ** e), text: latencyText(10 ** e) });
  return { y, labels };
}

/** 连续的非空点连成线；两侧都空的孤立点画一小段横线。换代次处断开。 */
function linePath(points: readonly HistoryPoint[], at: (p: HistoryPoint) => number | null, axis: Axis): string {
  const bw = W / points.length;
  let d = "";
  let prev: HistoryPoint | null = null;
  points.forEach((p, i) => {
    const v = at(p);
    if (v === null) {
      prev = null;
      return;
    }
    const x = (i + 0.5) * bw;
    const joined = prev !== null && prev.epoch === p.epoch;
    const next = points[i + 1];
    const alone = !joined && (next === undefined || at(next) === null || next.epoch !== p.epoch);
    d += alone ? `M${x - bw / 3} ${axis.y(v)}h${(bw * 2) / 3}` : `${joined ? "L" : "M"}${x} ${axis.y(v)}`;
    prev = p;
  });
  return d;
}

/** 相邻的未采集点合成一块斜纹 */
function hatches(points: readonly HistoryPoint[]): { from: number; n: number }[] {
  const out: { from: number; n: number }[] = [];
  points.forEach((p, i) => {
    if (!STATE_TEXT[p.state]) return;
    const last = out[out.length - 1];
    if (last && last.from + last.n === i) last.n++;
    else out.push({ from: i, n: 1 });
  });
  return out;
}

const Plot = memo(function Plot({ m, c }: { m: HistoryModel; c: ChartDef }): ReactNode {
  const { points } = m;
  const bw = W / points.length;
  const axis = axisOf(c, points);
  const pct = (i: number): string => `${(i / points.length) * 100}%`;
  const barW = Math.max(1.5, bw * 0.68);
  return (
    <>
      <div className="mx-y" aria-hidden="true">
        {axis.labels.map((l) => (
          <span key={l.text} style={{ top: l.y - 6 }}>
            {l.text}
          </span>
        ))}
      </div>
      <div className="mx-canvas" aria-hidden="true">
        {hatches(points).map((h) => (
          <span key={h.from} className="mx-hatch" style={{ left: pct(h.from), width: pct(h.n) }} />
        ))}
        <svg viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none">
          {m.step !== "1d" &&
            points.map(
              (p, i) =>
                i > 0 &&
                dayTime(p.t).slice(0, 5) !== dayTime(points[i - 1]!.t).slice(0, 5) && (
                  <line key={p.t} x1={i * bw} x2={i * bw} y1={0} y2={H} className="grid" />
                ),
            )}
          {c.kind === "bar" ? (
            <>
              <line x1={0} x2={W} y1={H} y2={H} className="grid" />
              {points.map((p, i) => {
                const v = p.values[c.id]?.n ?? 0;
                const x = (i + 0.5) * bw - barW / 2;
                return (
                  <g key={p.t}>
                    {v > 0 && (
                      <rect
                        x={x}
                        y={axis.y(v)}
                        width={barW}
                        height={H - axis.y(v)}
                        className={p.state === "partial" ? "bar part" : "bar"}
                      />
                    )}
                    {c.id === "orders" && (p.values.unknown?.n ?? 0) > 0 && (
                      <rect x={x} y={0} width={barW} height={5} className="unknown" />
                    )}
                  </g>
                );
              })}
            </>
          ) : (
            <>
              {axis.labels.map((l) => (
                <line key={l.text} x1={0} x2={W} y1={l.y} y2={l.y} className="grid" />
              ))}
              {c.sub && <path d={linePath(points, (p) => p.values[c.id]?.[c.sub!] ?? null, axis)} className="line sub" />}
              <path d={linePath(points, (p) => p.values[c.id]?.[c.main!] ?? null, axis)} className="line" />
            </>
          )}
        </svg>
        {m.restarts.map((r) => (
          <span
            key={r.ts}
            className={r.epochChanged ? "mx-restart epoch" : "mx-restart"}
            style={{ left: pct(r.pos) }}
            title={`${dayTime(r.ts)} ${r.epochChanged ? "网关重启，数据库已恢复为备份" : "网关重启"}`}
          />
        ))}
      </div>
    </>
  );
});

export function HistoryCharts({
  m,
  onOpenDay,
}: {
  m: HistoryModel;
  /** 每点一天时，点击进入当天 */
  onOpenDay?: (p: HistoryPoint) => void;
}): ReactNode {
  const [hover, setHover] = useState<number | null>(null);
  const [spoken, setSpoken] = useState("");
  const n = m.points.length;
  const index = hover === null ? null : Math.min(hover, n - 1);
  const p = index === null ? null : m.points[index]!;

  const indexAt = (e: PointerEvent | React.MouseEvent): number => {
    const r = e.currentTarget.getBoundingClientRect();
    return Math.max(0, Math.min(n - 1, Math.floor(((e.clientX - r.left) / r.width) * n)));
  };
  const open = (i: number | null): void => {
    if (i !== null && m.points[i]!.state !== "before") onOpenDay?.(m.points[i]!);
  };
  function onKeyDown(e: KeyboardEvent): void {
    if (e.key === "Escape") return setHover(null);
    if (e.key === "Enter") return open(index);
    const step = { ArrowLeft: -1, ArrowRight: 1 }[e.key];
    if (step === undefined) return;
    e.preventDefault();
    const next = index === null ? (step > 0 ? 0 : n - 1) : Math.max(0, Math.min(n - 1, index + step));
    setHover(next);
    const at = m.points[next]!;
    const values = CHARTS.map((c) => `${c.title} ${readPoint(m, c, at).text}`);
    setSpoken(`${pointLabel(m, at)}：${STATE_TEXT[at.state] ?? values.join("，")}`);
  }

  const ticks = [...new Set((n > 4 ? [0, 0.25, 0.5, 0.75, 1] : [0, 1]).map((f) => Math.round(f * (n - 1))))];
  const oneDay = n > 0 && dayTime(m.points[0]!.t).slice(0, 5) === dayTime(m.points[n - 1]!.t).slice(0, 5);
  return (
    <>
      <div
        className="mx-plots"
        tabIndex={0}
        role="group"
        aria-label={`历史趋势，左右方向键逐点查看${onOpenDay ? "，回车进入当天" : ""}`}
        onKeyDown={onKeyDown}
      >
        {CHARTS.map((c) => {
          const error = m.failed[c.id];
          const r = error ? null : p ? readPoint(m, c, p) : readAll(m, c);
          return (
            <div className="mx-ch" key={c.id} data-chart={c.id}>
              <div>
                <h3>{c.title}</h3>
                <div className={r && !r.nil ? "v" : "v nil"}>{r ? r.text : "读取失败"}</div>
                <div className="s">{r ? r.note : queryErrorText(error)}</div>
              </div>
              <div
                className={onOpenDay ? "mx-plot open" : "mx-plot"}
                onPointerMove={(e) => setHover(indexAt(e))}
                onPointerLeave={() => setHover(null)}
                onClick={(e) => open(indexAt(e))}
              >
                <Plot m={m} c={c} />
                {index !== null && <span className="mx-cursor" style={{ left: `${((index + 0.5) / n) * 100}%` }} />}
              </div>
            </div>
          );
        })}
      </div>
      <div className="mx-xaxis" aria-hidden="true">
        {ticks.map((i) => {
          const text = pointLabel(m, m.points[i]!);
          return <span key={i}>{oneDay && m.step !== "1d" ? text.slice(6) : text}</span>;
        })}
      </div>
      <div className="mx-sr" aria-live="polite">
        {spoken}
      </div>
    </>
  );
}
