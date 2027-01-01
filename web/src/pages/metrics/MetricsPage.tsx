/* 调用监控：网关真实调用的实时与历史。只看，不发起任何调用；主动测试在工作台。 */

import { useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { useSearchParams } from "react-router-dom";

import { metricsApi, type AttentionResp, type MetricsResp, type MetricsWindow, type Origin } from "../../api/metrics";
import { strategiesApi } from "../../api/strategies";
import { fmtEpochMs, fmtEpochUs } from "../../lib/format";
import { useShell } from "../../shell/context";
import { Button } from "../../ui/Button";
import { Dot } from "../../ui/Dot";
import { PagePanel, PageTabs } from "../../ui/PageTabs";
import { usePolled } from "../workers/usePolled";

import { AttentionBar } from "./AttentionBar";
import type { RangeId } from "./history";
import { HistoryPanel, type HistoryParams } from "./HistoryPanel";
import { isRealOnly, originParam, ORIGINS, REAL_ORIGINS, toggleOrigin } from "./live";
import { LiveView, type NbView } from "./LiveView";
import { Choice } from "./parts";
import { coverageText, metricsDisabled, queryErrorText, WINDOW_TEXT } from "./texts";

const POLL_MS = 5_000;
const WINDOWS = ["1m", "5m", "15m", "day"] as const satisfies readonly MetricsWindow[];
const RANGE_IDS = ["today", "yesterday", "7d", "30d", "custom"] as const satisfies readonly RangeId[];

type View = "live" | "history";

function oneOf<T extends string>(value: string | null, allowed: readonly T[], fallback: T): T {
  return allowed.find((a) => a === value) ?? fallback;
}

function parseOrigins(raw: string | null): readonly Origin[] {
  const picked = ORIGINS.map((o) => o.id).filter((id) => raw?.split(",").includes(id));
  return picked.length > 0 ? picked : REAL_ORIGINS;
}

interface Snapshot {
  at: number;
  resp: AttentionResp;
  /** 历史页签只取异常订单，不取指标 */
  full: MetricsResp | null;
}

function useStrategyNames(enabled: boolean): Readonly<Record<string, string>> {
  const [names, setNames] = useState<Readonly<Record<string, string>>>({});
  useEffect(() => {
    if (!enabled) return;
    const ac = new AbortController();
    strategiesApi
      .list(ac.signal)
      .then((r) => setNames(Object.fromEntries(r.items.flatMap((s) => (s.display_name ? [[s.sid, s.display_name]] : [])))))
      .catch(() => undefined); // 取不到名称就显示策略 ID
    return () => ac.abort();
  }, [enabled]);
  return names;
}

export function MetricsPage(): ReactNode {
  const { hasToken, agents } = useShell();
  const [params, setParams] = useSearchParams();
  const view = oneOf<View>(params.get("view"), ["live", "history"], "live");
  const win = oneOf(params.get("w"), WINDOWS, "5m");
  const nb = oneOf<NbView>(params.get("nb"), ["strategy", "method"], "strategy");
  const src = params.get("src");
  const sel = useMemo(() => parseOrigins(src), [src]);
  const param = originParam(sel);
  const history: HistoryParams = {
    range: oneOf(params.get("range"), RANGE_IDS, "today"),
    day: params.get("day"),
    from: params.get("from"),
    to: params.get("to"),
  };
  const update = (next: Record<string, string | null>): void =>
    setParams(
      (prev) => {
        const p = new URLSearchParams(prev);
        for (const [k, v] of Object.entries(next)) v === null ? p.delete(k) : p.set(k, v);
        return p;
      },
      { replace: true },
    );

  const lastFull = useRef<MetricsResp | null>(null);
  const polled = usePolled<Snapshot>(
    async () => {
      // 账户别名只在完整响应里：直接打开历史页签时也先取一次
      if (view === "history" && lastFull.current !== null) {
        const resp = await metricsApi.attention();
        return { at: Date.now(), resp, full: null };
      }
      const full = await metricsApi.live(win, param);
      lastFull.current = full;
      return { at: Date.now(), resp: full, full };
    },
    POLL_MS,
    hasToken,
  );
  const { data, error, refresh } = polled;

  // 切换页签、窗口或来源后立即取一次，不等下一轮
  const query = `${view}|${win}|${param}`;
  const shownQuery = useRef(query);
  useEffect(() => {
    if (shownQuery.current === query) return;
    shownQuery.current = query;
    void refresh();
  }, [query, refresh]);

  const strategies = useStrategyNames(hasToken);
  const full = data?.full ?? lastFull.current;
  const matches = full !== null && full.window === win && full.origin === param;
  const accounts = lastFull.current?.accounts ?? {};
  const store = data?.resp.store;
  // 浏览器时钟可能不准，历史的“现在”以网关为准
  const offsetMs = data ? data.resp.server_us / 1000 - data.at : 0;

  const origins = (
    <span className="mx-group" role="group" aria-label="调用来源">
      <span className="muted">来源</span>
      {ORIGINS.map((o) => (
        <button
          key={o.id}
          type="button"
          className={`filter-chip${sel.includes(o.id) ? " active" : ""}`}
          aria-pressed={sel.includes(o.id)}
          title={o.title}
          onClick={() => {
            const next = toggleOrigin(sel, o.id);
            update({ src: isRealOnly(next) ? null : next.join(",") });
          }}
        >
          {o.label}
        </button>
      ))}
      {!isRealOnly(sel) && (
        <button type="button" className="link-btn" onClick={() => update({ src: null })}>
          恢复默认
        </button>
      )}
      {sel.includes("diag") && <span className="muted">含探测：Ping、点测、压测和测试单</span>}
    </span>
  );
  const originText = isRealOnly(sel)
    ? "仅真实调用"
    : sel.length === ORIGINS.length
      ? "含探测"
      : ORIGINS.filter((o) => sel.includes(o.id)).map((o) => o.label).join("、");
  const coverage = matches ? coverageText(full) : null;

  return (
    <div className="b10-page mx">
      <div className="b10-toolbar">
        <h1 className="b10-title">调用监控</h1>
        <span className="spacer" />
        {data && (
          <span className={error ? "warn-text mx-updated" : "muted mx-updated"}>
            {error ? "更新停在" : "更新于"} <span className="mono">{fmtEpochMs(data.at + offsetMs, "time")}</span>
          </span>
        )}
        <Button size="sm" onClick={() => void refresh()}>
          刷新
        </Button>
      </div>
      <AttentionBar snapshot={data} error={error} names={{ accounts, strategies }} />
      <PageTabs<View>
        ariaLabel="调用监控视图"
        active={view}
        onChange={(v) => update({ view: v === "live" ? null : v })}
        tabs={[
          { id: "live", label: "实时", note: `${win === "day" ? "今日累计" : `最近 ${WINDOW_TEXT[win]}`}，${originText}` },
          {
            id: "history",
            label: "历史",
            note: store
              ? store.oldest_us !== null
                ? `${fmtEpochUs(store.oldest_us, "date").slice(5)} 起有数据`
                : "还没有数据"
              : undefined,
            tone: store && !["ok", "opening"].includes(store.state) ? "warn" : undefined,
          },
        ]}
      />
      <PagePanel id="live" active={view === "live"}>
        {view === "live" && (
          <>
            <div className="mx-bar">
              <span className="mx-group">
                <span className="muted">时间窗口</span>
                <Choice
                  ariaLabel="统计窗口"
                  value={win}
                  onChange={(w) => update({ w: w === "5m" ? null : w })}
                  options={WINDOWS.map((w) => ({ value: w, label: WINDOW_TEXT[w] }))}
                />
              </span>
              {origins}
              {coverage && (
                <span className="mx-cover">
                  <Dot tone="warn" />
                  {coverage}
                </span>
              )}
            </div>
            {full ? (
              <div className={matches ? undefined : "mx-busy"} aria-busy={!matches}>
                <LiveView
                  view={full}
                  sel={sel}
                  agents={agents.map((a) => a.agent_id)}
                  strategies={strategies}
                  nb={nb}
                  onNb={(v) => update({ nb: v === "strategy" ? null : v })}
                />
              </div>
            ) : (
              <div className="mx-section mx-empty">
                {metricsDisabled(error)
                  ? "监控没有启用。在网关配置里把 metrics.enabled 设为 true 后重启。"
                  : error
                    ? `读取失败：${queryErrorText(error)}。正在自动重试。`
                    : "正在读取…"}
              </div>
            )}
          </>
        )}
      </PagePanel>
      <PagePanel id="history" active={view === "history"}>
        {view === "history" &&
          (store ? (
            <HistoryPanel
              params={history}
              onParams={(next) => update({ ...next, ...(next.range === "today" && { range: null }) })}
              sel={sel}
              origins={origins}
              store={store}
              serverNow={() => Math.floor((Date.now() + offsetMs) / 1000)}
            />
          ) : (
            <div className="mx-section mx-empty">
              {metricsDisabled(error) ? "监控没有启用。" : error ? "读取失败，正在自动重试。" : "正在读取…"}
            </div>
          ))}
      </PagePanel>
    </div>
  );
}
