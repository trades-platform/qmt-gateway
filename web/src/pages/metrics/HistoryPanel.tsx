/* 历史视图：时间段、采集完整度、六张趋势图、按天明细。 */

import { useState, type FormEvent, type ReactNode } from "react";

import type { MetricsStoreView, Origin } from "../../api/metrics";
import { fmtInt } from "../../lib/format";
import { Button } from "../../ui/Button";
import { Dot } from "../../ui/Dot";
import { Tag } from "../../ui/Tag";
import { useAutoReload, useResource } from "../strategies/detail/useResource";

import { loadHistory, planRange, type GapItem, type HistoryData, type HistoryModel, type HistoryPoint, type RangeId } from "./history";
import { HistoryCharts } from "./HistoryCharts";
import { Choice, NumTd } from "./parts";
import { ageText, dateOf, dayTime, latencyText, queryErrorText, storeText } from "./texts";

const RANGES: readonly { value: RangeId; label: string }[] = [
  { value: "today", label: "今天" },
  { value: "yesterday", label: "昨天" },
  { value: "7d", label: "近 7 天" },
  { value: "30d", label: "近 30 天" },
  { value: "custom", label: "自定义" },
];
const RELOAD_MS = 60_000;
const MAX_GAPS_LISTED = 6;

/** 写在网址里的查询条件 */
export interface HistoryParams {
  range: RangeId;
  /** 从按天明细进入的日期，"YYYY-MM-DD" */
  day: string | null;
  from: string | null;
  to: string | null;
}

const GAP_TEXT: Readonly<Record<GapItem["reason"], string>> = {
  downtime: "网关没有运行或正在重启",
  lost_batch: "数据丢失",
  not_yet_committed: "数据没有写入",
  before_retention: "监控尚未启用，或已超过保留期",
  other_epoch: "",
};

function GapList({ m }: { m: HistoryModel }): ReactNode {
  // 缺得多的最重要；监控启用前只有一段，始终排在最前
  const rank = (g: GapItem): number => (g.reason === "before_retention" ? Infinity : g.missingS);
  const gaps = [...m.gaps].sort((a, b) => rank(b) - rank(a));
  if (gaps.length === 0 && m.restarts.length === 0) return null;
  return (
    <ul className="mx-gaps">
      {gaps.slice(0, MAX_GAPS_LISTED).map((g) => {
        const sameDay = dateOf(g.from) === dateOf(g.to);
        return (
          <li key={`${g.from}|${g.reason}`}>
            {g.reason === "before_retention" ? (
              <>
                <span className="mono">{dayTime(g.to)}</span> 之前{GAP_TEXT[g.reason]}
              </>
            ) : (
              <>
                <span className="mono">
                  {dayTime(g.from)} – {sameDay ? dayTime(g.to).slice(6) : dayTime(g.to)}
                </span>{" "}
                {GAP_TEXT[g.reason]}，缺 {ageText(Math.max(1, Math.round(g.missingS)) * 1000)}
              </>
            )}
          </li>
        );
      })}
      {gaps.length > MAX_GAPS_LISTED && <li>另有 {gaps.length - MAX_GAPS_LISTED} 段较短的缺口</li>}
      {m.gapsTruncated && <li>缺口太多，没有全部列出，完整度偏高</li>}
      {m.restarts.length > 0 && <li>重启 {m.restarts.length} 次</li>}
    </ul>
  );
}

function Coverage({ m }: { m: HistoryModel }): ReactNode {
  // 99.96% 不能显示成 100%
  const pct = m.coverage === null ? "—" : `${Math.floor(m.coverage * 1000) / 10}%`;
  const n = m.points.length;
  return (
    <section className="mx-section">
      <div className="mx-cov">
        <span>
          采集完整度 <b className="mono">{pct}</b>
        </span>
        <div className="mx-track" role="img" aria-label={`采集完整度 ${pct}`}>
          {m.points.map(
            (p, i) =>
              p.coveredS > 0 && (
                <b
                  key={p.t}
                  className={p.state === "partial" ? "part" : ""}
                  style={{ left: `${(i / n) * 100}%`, width: `${100 / n + 0.05}%` }}
                />
              ),
          )}
        </div>
      </div>
      <GapList m={m} />
    </section>
  );
}

function Legend({ m }: { m: HistoryModel }): ReactNode {
  return (
    <div className="mx-legend">
      <span>
        <i className="mx-sw mx-hatch" />
        未采集，不等于 0
      </span>
      <span>
        <i className="mx-sw part" />
        数据不全
      </span>
      <span>折线断开：未采集、没有样本或样本太少</span>
      {m.restarts.length > 0 && (
        <span>
          <i className="mx-sw restart" />
          网关重启
        </span>
      )}
      {m.restarts.some((r) => r.epochChanged) && (
        <span>
          <i className="mx-sw restart epoch" />
          重启并恢复了数据库
        </span>
      )}
      {m.points.some((p) => p.values.unknown?.n) && (
        <span>
          <i className="mx-sw unknown" />
          出现过结果不明的订单
        </span>
      )}
    </div>
  );
}

function DayTable({ days, onOpen }: { days: readonly HistoryPoint[]; onOpen: (p: HistoryPoint) => void }): ReactNode {
  return (
    <section className="mx-section">
      <div className="mx-h">
        <h2>按天</h2>
        <span className="muted">点日期看当天。数字含盘前盘后，采集完整度只看交易时段</span>
      </div>
      <div className="mx-scroll">
        <table className="mx-t">
          <thead>
            <tr>
              <th>日期</th>
              <th className="n">采集完整度</th>
              <th className="n">下单</th>
              <th className="n" title="当天同时存在的最多笔数">
                结果不明
              </th>
              <th className="n">柜台确认 p50</th>
              <th className="n">p95</th>
              <th className="n">Agent 超时报错</th>
              <th className="n">被限流</th>
              <th className="n">对账补回</th>
            </tr>
          </thead>
          <tbody>
            {days.map((p) => {
              const pct = p.expectedS > 0 ? Math.floor((p.coveredS / p.expectedS) * 100) : 0;
              const ack = p.values.ack;
              const title = ack && ack.n !== null ? `样本 ${fmtInt(ack.n)}` : undefined;
              return (
                <tr key={p.t}>
                  <td>
                    <button type="button" className="link-btn mono" onClick={() => onOpen(p)}>
                      {dayTime(p.t).slice(0, 5)}
                    </button>
                  </td>
                  <td className={pct < 100 ? "n" : "n z"}>{p.state === "gap" ? "未采集" : `${pct}%`}</td>
                  <NumTd v={p.values.orders?.n ?? null} />
                  <NumTd v={p.values.unknown?.n ?? null} />
                  {(["p50", "p95"] as const).map((q) => (
                    <td key={q} className={ack?.[q] == null ? "n z" : "n"} title={title}>
                      {latencyText(ack?.[q] ?? null)}
                    </td>
                  ))}
                  <NumTd v={p.values.bad?.n ?? null} />
                  <NumTd v={p.values.busy?.n ?? null} />
                  <NumTd v={p.values.repaired?.n ?? null} />
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </section>
  );
}

function CustomForm({
  params,
  minS,
  nowS,
  onSubmit,
}: {
  params: HistoryParams;
  minS: number | null;
  nowS: number;
  onSubmit: (from: string, to: string) => void;
}): ReactNode {
  const input = (tS: number): string => `${dateOf(tS)}T${dayTime(tS).slice(6)}`;
  const [from, setFrom] = useState(params.from ?? input(nowS - 86_400));
  const [to, setTo] = useState(params.to ?? input(nowS));
  const [error, setError] = useState("");
  const bounds = { min: minS === null ? undefined : input(minS), max: input(nowS) };
  function submit(e: FormEvent): void {
    e.preventDefault();
    const bad = !from || !to ? "请填写开始和结束时间" : from >= to ? "结束时间要晚于开始时间" : "";
    setError(bad);
    if (!bad) onSubmit(from, to);
  }
  return (
    <form className="mx-group" onSubmit={submit} noValidate>
      <label>
        从 <input type="datetime-local" value={from} {...bounds} onChange={(e) => setFrom(e.target.value)} />
      </label>
      <label>
        到 <input type="datetime-local" value={to} {...bounds} onChange={(e) => setTo(e.target.value)} />
      </label>
      <Button type="submit" size="sm">
        查询
      </Button>
      <span className="warn-text" role="alert">
        {error}
      </span>
    </form>
  );
}

const SESSION_TEXT = "图上只有交易时段（9:15–11:30、13:00–15:30）";
const STEP_TEXT = {
  "5m": `每点 5 分钟，${SESSION_TEXT}`,
  "30m": `每点 30 分钟，${SESSION_TEXT}`,
  "1d": "每点 1 个交易日，含盘前盘后",
} as const;

export function HistoryPanel({
  params,
  onParams,
  sel,
  origins,
  store,
  serverNow,
}: {
  params: HistoryParams;
  onParams: (next: Partial<HistoryParams>) => void;
  sel: readonly Origin[];
  /** 来源筛选按钮 */
  origins: ReactNode;
  store: MetricsStoreView;
  /** 网关当前时刻，UTC 秒 */
  serverNow: () => number;
}): ReactNode {
  const { range, day } = params;
  const plan = planRange(range, serverNow(), params);
  const withDays = day === null && (range === "7d" || range === "30d");
  // 条件变了才重新查；时间的推移由定时刷新处理
  const key = plan === null ? null : [range, day, range === "custom" ? [params.from, params.to] : "", sel].join("|");
  const res = useResource<{ key: string; data: HistoryData }>(async (signal) => {
    const now = serverNow();
    return { key: key!, data: await loadHistory(planRange(range, now, params)!, now, sel, withDays, signal).catch(rethrow) };
  }, key);
  const live = plan !== null && plan.to >= serverNow() - 60;
  useAutoReload(res, live ? RELOAD_MS : null);

  const shown = res.data;
  const busy = shown !== null && shown.key !== key;
  const m = shown?.data.chart;
  const openDay = (p: HistoryPoint): void => onParams({ day: dateOf(p.t) });
  const written = storeText(store, serverNow() * 1e6);

  let body: ReactNode;
  if (plan === null || (m && !busy && m.available && m.points.length === 0)) {
    body = <div className="mx-section mx-empty">这段时间没有交易时段。换一个时间段。</div>;
  } else if (!m) {
    body = (
      <div className="mx-section mx-empty">
        {res.error ? `历史读取失败：${res.error}。` : "正在查询…"}
        {res.error && (
          <button type="button" className="link-btn" onClick={res.reload}>
            重试
          </button>
        )}
      </div>
    );
  } else if (!m.available) {
    body = <div className="mx-section mx-empty">现在读不到历史：{written.text}。实时数据和交易不受影响。</div>;
  } else {
    body = (
      <div className={busy ? "mx-busy" : undefined} aria-busy={busy}>
        {res.error && !busy && <div className="mx-bar warn-text">刷新失败：{res.error}。下面是之前的数据。</div>}
        <Coverage m={m} />
        <section className="mx-section mx-charts">
          <HistoryCharts m={m} onOpenDay={m.step === "1d" ? openDay : undefined} />
          <Legend m={m} />
        </section>
        {shown?.data.days && shown.data.days.length > 0 && <DayTable days={shown.data.days} onOpen={openDay} />}
      </div>
    );
  }

  return (
    <>
      <div className="mx-bar">
        <span className="mx-group">
          <span className="muted">时间段</span>
          <Choice
            ariaLabel="历史时间段"
            value={day === null ? range : null}
            options={RANGES}
            onChange={(r) => onParams({ range: r, day: null })}
          />
          {day !== null && (
            <>
              <Tag tone="accent">{day.slice(5)}</Tag>
              <button type="button" className="link-btn" onClick={() => onParams({ day: null })}>
                返回{RANGES.find((r) => r.value === range)!.label}
              </button>
            </>
          )}
        </span>
        {range === "custom" && day === null && (
          <CustomForm
            params={params}
            minS={store.oldest_us === null ? null : store.oldest_us / 1e6}
            nowS={serverNow()}
            onSubmit={(from, to) => onParams({ from, to })}
          />
        )}
        {origins}
        {plan && <span className="muted">{STEP_TEXT[plan.step]}</span>}
      </div>
      {body}
      <div className="mx-foot">
        <Dot tone={written.ok ? "ok" : "warn"} /> 历史写入：{written.text}
        {store.live_bytes !== null &&
          `；已用 ${Math.ceil(store.live_bytes / 2 ** 20)} / ${Math.round(store.max_bytes / 2 ** 20)} MB`}
        。数据保留 {store.retention_days} 天，按分钟保存；网关异常退出时最多丢失最后约 1 分钟。行情行数和事件循环延迟不分来源，包含探测。
      </div>
    </>
  );
}

/** useResource 只显示错误的 message，这里先换成页面的说法 */
function rethrow(e: unknown): never {
  throw new Error(queryErrorText(e));
}
