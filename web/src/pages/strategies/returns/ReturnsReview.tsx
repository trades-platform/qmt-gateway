/* 历史回看：按日、月、年看收益、净值和回撤。条件都在网址里，单策略和组合共用。 */

import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { ApiHttpError } from "../../../api/client";
import type {
  HistoryBreak,
  HistoryPeriod,
  HistoryResp,
  HistoryTarget,
  PerfBasis,
  PerfWindow,
  PerfWindowKey,
} from "../../../api/strategies";
import { fmtDate8, fmtEpochUs } from "../../../lib/format";
import { Button } from "../../../ui/Button";
import { Segmented } from "../../../ui/Segmented";
import { Select } from "../../../ui/Select";
import { Spinner } from "../../../ui/Spinner";
import { SymbolText } from "../../../ui/SymbolLabel";
import { formatStrategyError } from "../helpers";
import {
  currentDrawdownCell,
  maxDrawdownCell,
  PERF_WINDOWS,
  ratioText,
  windowCellWithAnnualized,
  type PerfCell,
} from "../perf";
import { Block, Fig } from "../PerfFigs";
import { PerfNotes, type NotesSource } from "../PerfNotes";
import { reasonCodeText, untrackedText } from "../pnl";

import {
  breakText,
  bucketLabel,
  chartSummary,
  cumulative,
  drillLabel,
  drillPatch,
  parseParams,
  patchParams,
  requestFrom,
  undrillPatch,
  upShare,
  type ParamsPatch,
  type ReturnsParams,
} from "./returnsSeries";
import { ReturnsTable } from "./ReturnsTable";
import { HistoryChangingError, useReturnsHistory, type ReturnsHistory } from "./useReturnsHistory";

const ReturnsChart = lazy(() => import("./ReturnsChart").then((m) => ({ default: m.ReturnsChart })));

const PERIODS: readonly { value: HistoryPeriod; label: string }[] = [
  { value: "day", label: "每日" },
  { value: "month", label: "每月" },
  { value: "year", label: "每年" },
];
const PERIOD_UNIT: Record<HistoryPeriod, string> = { day: "个交易日", month: "个月", year: "年" };
const BASIS_OPTIONS: readonly { value: PerfBasis | "mixed"; label: string }[] = [
  { value: "cash", label: "现金" },
  { value: "credit_limit", label: "两融" },
  { value: "mixed", label: "合计金额" },
];
const PAGE_ROWS = 50;
const SHOWN_BREAKS = 3;
/** 正常情况，不算故障 */
const BENIGN: ReadonlySet<string> = new Set(["no_capital", "no_closed_day", "mixed_basis"]);

/** 回看的条件全部在网址里；控件改动用 replace，后退一次就离开页面。 */
export function useReturnsParams(): {
  search: URLSearchParams;
  params: ReturnsParams;
  update: (patch: ParamsPatch) => void;
} {
  const [search, setSearch] = useSearchParams();
  const params = useMemo(() => parseParams(search), [search]);
  const update = useCallback(
    (patch: ParamsPatch) => setSearch((prev) => patchParams(prev, patch), { replace: true }),
    [setSearch],
  );
  return { search, params, update };
}

function isBasisGone(err: unknown): boolean {
  return err instanceof ApiHttpError && (err.data as { reason?: unknown } | null)?.reason === "basis_unavailable";
}

const isNotReady = (err: unknown): boolean => err instanceof ApiHttpError && err.code === "E_ACCOUNT_NOT_READY";

function LoadState({
  history: h,
  explain,
}: {
  history: ReturnsHistory;
  explain: ReturnsReviewProps["explain"];
}): ReactNode {
  const head = h.pages[0];
  const own = h.error !== null && explain?.(h.error);
  if (own) return own;
  if (!head && (h.error === null || isNotReady(h.error))) {
    return (
      <div className="muted" role="status">
        <Spinner /> {h.error === null ? "正在加载历史收益" : "正在加载账本"}
      </div>
    );
  }
  if (h.error === null) return null;
  let text = `历史收益加载失败，将自动重试：${formatStrategyError(h.error)}`;
  if (h.error instanceof HistoryChangingError) text = h.error.message;
  else if (head) {
    text = `更新失败，显示的是 ${fmtEpochUs(head.ts_us, "time")} 的结果：${formatStrategyError(h.error)}`;
  }
  return (
    <div className="banner banner-warn" role="status">
      <SymbolText>{text}</SymbolText>{" "}
      <Button size="sm" disabled={h.busy !== null} onClick={h.reload}>
        重试
      </Button>
    </div>
  );
}

/** 没有可看的序列时的说明；有序列时为 null。 */
function emptyText(r: HistoryResp): string | null {
  if (r.buckets.length > 0 || r.live) return null;
  if (r.basis === "mixed") return "所选区间还没有收盘日。";
  const code = r.range?.null_reason ?? null;
  if (code === "no_capital") {
    return r.series_start === null ? "还没有分账流水，划入资金或持仓后开始统计。" : "所选范围内没有资金。";
  }
  if (code === "no_closed_day") return "所选区间还没有收盘日。";
  // 其余原因由横幅说明
  return r.status === "unavailable" ? null : reasonCodeText(code);
}

/** 已收盘，只差当日收盘价：每天 15:01 后都会有一阵，不是故障。 */
function awaitsClose(r: HistoryResp): boolean {
  const w = r.range;
  return r.live_reason === "gap" && w !== null && !w.end_anchored && w.expected_to_day === r.closed_date;
}

function StatusNotice({ r, empty: noMembers }: { r: HistoryResp; empty: ReactNode }): ReactNode {
  const plain = (text: ReactNode, link = false): ReactNode => (
    <div className="panel">
      <div className="panel-body sd-pad muted">
        {text} {link && <Link to="/allocations">前往分账页</Link>}
      </div>
    </div>
  );
  if (r.status === "not_tracked") {
    return r.target.kind === "strategy"
      ? plain(untrackedText(r)?.long ?? "", r.reasons.includes("not_shared"))
      : plain(`这些策略都不统计收益：${r.reasons.map(reasonCodeText).join("、")}。`);
  }
  if (r.reasons.includes("empty")) return plain(noMembers);
  const empty = emptyText(r);
  if (empty) return plain(empty);
  if (r.reasons.includes("internal_error")) {
    return <div className="banner banner-danger">{reasonCodeText("internal_error")}</div>;
  }
  if (awaitsClose(r)) return <div className="b10-hint">等待当日收盘价</div>;
  const reasons = r.reasons.filter((code) => !BENIGN.has(code));
  return (
    r.status === "unavailable" &&
    reasons.length > 0 && (
      <div className="banner banner-warn">
        <strong>部分收益暂时算不出：</strong>
        {reasons.map(reasonCodeText).join("；")}
      </div>
    )
  );
}

const figure = (text: string, cls = "", sub: string | null = null): PerfCell => ({
  amount: { text, cls },
  lines: sub ? [{ label: null, text: sub, cls: "", plain: true }] : [],
  notes: [],
});

/** 区间摘要覆盖整个请求区间，不随翻页变化。 */
function Summary({ r, w }: { r: HistoryResp; w: PerfWindow }): ReactNode {
  const scope = { rates: { window: w }, reasons: [] };
  const begin = r.series_start?.day ?? null;
  const asked = w.requested_from ?? begin;
  const from = asked !== null && begin !== null && begin > asked ? begin : asked;
  const span = w.to_day && from ? `${fmtDate8(from)} 至 ${fmtDate8(w.to_day)} 收盘` : "所选范围";
  const share = upShare(w);
  const missing = w.missing_days > 0 ? `，缺 ${w.missing_days} 天` : "";
  return (
    <div className="panel perf">
      <div className="perf-figs ret-summary">
        <Block caption={r.basis === "credit_limit" ? `${span} · 额度口径` : span}>
          <Fig label="区间收益" cell={windowCellWithAnnualized(scope)} />
          <Fig label="最大回撤" cell={maxDrawdownCell(scope)} />
          <Fig label="当前回撤" cell={currentDrawdownCell(scope)} />
        </Block>
        {share !== null && (
          <Block caption={w.days_complete ? `交易日 ${w.days} 天` : `只统计了 ${w.days} 天${missing}`}>
            <Fig
              label="上涨 / 下跌"
              cell={figure(`${w.up_days} / ${w.down_days}`, "", `持平 ${w.flat_days} 天，上涨日占比 ${share}`)}
            />
            <Fig label="最好一日" cell={figure(ratioText(w.best_day_ppm).text, ratioText(w.best_day_ppm).cls)} />
            <Fig label="最差一日" cell={figure(ratioText(w.worst_day_ppm).text, ratioText(w.worst_day_ppm).cls)} />
          </Block>
        )}
      </div>
    </div>
  );
}

/** 断点说明：先列最近 3 条，其余原地展开。图表在两层滚动容器里，浮层会被裁掉。 */
function Breaks({ breaks, refDay }: { breaks: readonly HistoryBreak[]; refDay: string | null }): ReactNode {
  const [open, setOpen] = useState(false);
  if (breaks.length === 0) return null;
  const latest = [...breaks].reverse();
  const rest = latest.length - SHOWN_BREAKS;
  return (
    <div className="b10-hint">
      <ul className="ret-breaks">
        {latest.slice(0, open ? undefined : SHOWN_BREAKS).map((b) => (
          <li key={`${b.kind}${b.day}`}>{breakText(b, refDay)}</li>
        ))}
      </ul>
      {rest > 0 && (
        <button type="button" className="link-btn" aria-expanded={open} onClick={() => setOpen((v) => !v)}>
          {open ? "收起" : `另有 ${rest} 处`}
        </button>
      )}
    </div>
  );
}

function notesOf(
  r: HistoryResp,
  legacy: boolean,
  untrackedReason: ReturnsReviewProps["untrackedReason"],
): NotesSource {
  const flags = new Set([...(r.range?.flags ?? []), ...r.buckets.flatMap((b) => b.flags)]);
  if (r.buckets.some((b) => b.ended && !b.finalized)) flags.add("not_finalized");
  if (r.series_start?.kind === "rebased") flags.add("rebased_capital");
  if (legacy) flags.add("legacy_ledger");
  return {
    single: r.target.kind === "strategy",
    included: r.coverage?.sids.length ?? 0,
    excluded: r.target.excluded,
    untracked: r.target.untracked_sids.map((sid) => ({ sid, reason: untrackedReason?.(sid) ?? null })),
    amounts: [],
    mixed: r.basis === "mixed",
    flags,
    flowDays: r.range?.flow_days ?? 0,
    noLedger: 0,
  };
}

function Content({
  history,
  head,
  params,
  search,
  update,
}: {
  history: ReturnsHistory;
  head: HistoryResp;
  params: ReturnsParams;
  search: URLSearchParams;
  update: (patch: ParamsPatch) => void;
}): ReactNode {
  const { pages, busy, changed, loadMore } = history;
  const { period } = params;
  const [visible, setVisible] = useState(PAGE_ROWS);
  const buckets = useMemo(() => [...pages].reverse().flatMap((p) => p.buckets), [pages]);
  const hasOlder = pages.at(-1)!.next_page_to !== null;
  const { range, series_start } = head;
  const cum = useMemo(() => cumulative(buckets, range, series_start, !hasOlder), [buckets, range, series_start, hasOlder]);

  const mixed = head.basis === "mixed";
  const count = (values: readonly (number | null)[]): number => values.filter((v) => v !== null).length;
  const rated = !mixed && count(buckets.map((b) => (period === "day" ? b.nav_e6 : b.return_ppm))) >= 2;
  const priced = Math.max(count(cum), count(buckets.map((b) => b.pnl_e4))) >= 2;
  const mode = rated && (params.chart === "rate" || !priced) ? "rate" : "amount";
  const loadedFrom = buckets[0]?.key ?? "";
  const breaks = period === "day" && mode === "rate" ? head.breaks.filter((b) => b.day >= loadedFrom) : [];
  const since = mixed && buckets.find((b) => b.pnl_e4 !== null)?.key;
  const title =
    mode === "amount"
      ? `累计与${period === "day" ? "每日" : period === "month" ? "每月" : "每年"}收益（元）`
      : period === "day"
        ? "净值与回撤"
        : `${period === "month" ? "每月" : "每年"}收益率与期内最大回撤`;

  function showMore(): void {
    const shown = Math.min(visible, buckets.length);
    setVisible(shown + PAGE_ROWS);
    if (shown === buckets.length) loadMore();
  }

  return (
    <>
      {mixed && buckets.length > 0 && (
        <div className="panel">
          <div className="panel-body sd-pad muted">现金和两融的收益率不能合并，请选一种口径查看。</div>
        </div>
      )}
      {range && buckets.length > 0 && <Summary r={head} w={range} />}
      {(rated || priced) && (
        <div className="panel">
          <div className="panel-head pnl-head">
            <span className="title">{title}</span>
            {since && <span className="muted">自 {bucketLabel(since)} 起累计</span>}
            {hasOlder && (
              <span className="muted">
                图中是最近 {buckets.length} {PERIOD_UNIT[period]}
              </span>
            )}
            <span className="spacer" />
            {rated && priced && (
              <Segmented
                ariaLabel="图表内容"
                options={[
                  { value: "rate", label: "收益率" },
                  { value: "amount", label: "金额" },
                ]}
                value={mode}
                onChange={(chart) => update({ chart })}
              />
            )}
          </div>
          <div className="panel-body">
            <Suspense fallback={<div className="ret-chart muted">图表加载中...</div>}>
              <ReturnsChart
                key={`${period}|${mode}`}
                period={period}
                mode={mode}
                buckets={buckets}
                breaks={head.breaks}
                live={period === "day" ? head.live : null}
                cum={cum}
                summary={`${title}，${chartSummary(range, buckets)}`}
              />
            </Suspense>
            <Breaks breaks={breaks} refDay={range?.to_day ?? null} />
          </div>
        </div>
      )}
      {(buckets.length > 0 || head.live) && (
        <ReturnsTable
          period={period}
          mixed={mixed}
          buckets={buckets}
          breaks={head.breaks}
          live={head.live}
          visible={visible}
          hasOlder={hasOlder}
          loadingMore={busy === "more"}
          changed={changed}
          // 下钻是普通链接（push）：后退回到原来的月表或年表
          drillTo={(key) => `?${patchParams(search, drillPatch(key)).toString()}`}
          onMore={showMore}
        />
      )}
    </>
  );
}

export interface ReturnsReviewProps {
  target: HistoryTarget;
  /** 业绩响应里的「今天」；没有时用本机日期 */
  today: string | null;
  /** 业绩响应已知是混合口径，首次就按现金口径取，省一次请求 */
  knownMixed: boolean;
  /** 可选的账户；只有单策略才有 */
  accounts?: readonly string[];
  /** 显示的是策略以前实盘时的账本 */
  legacy?: boolean;
  nameOf: (sid: string) => string;
  /** 各口径的策略数，写在口径控件上；只有组合才有 */
  basisCounts?: Record<PerfBasis, number>;
  /** 不统计的策略的原因 */
  untrackedReason?: (sid: string) => string | null;
  /** 页面自己能处理的错误；返回 null 时按一般的加载失败显示 */
  explain?: (err: unknown) => ReactNode;
  /** 名单里没有策略时的说明 */
  empty?: ReactNode;
}

export function ReturnsReview({
  target,
  today,
  knownMixed,
  accounts = [],
  legacy = false,
  nameOf,
  basisCounts,
  untrackedReason,
  explain,
  empty,
}: ReturnsReviewProps): ReactNode {
  const { search, params, update } = useReturnsParams();
  const { period, range, drill, basis, account } = params;
  // 业绩响应可能比历史接口旧：一旦对不上，就不再参考它
  const [trustKnown, setTrustKnown] = useState(true);
  // 接口不接受 mixed，不发口径就是合计
  let sent: PerfBasis | undefined;
  if (basis === "cash" || basis === "credit_limit") sent = basis;
  else if (basis === null && knownMixed && trustKnown && account === null) sent = "cash";

  const scope = JSON.stringify([target, account]);
  const key = JSON.stringify([scope, period, drill ?? (period === "day" ? range : "all"), sent ?? null]);
  const history = useReturnsHistory(
    {
      target,
      period,
      from: requestFrom(params, today),
      to: drill?.to,
      basis: sent,
      account_id: account ?? undefined,
    },
    key,
  );
  const head = history.pages[0] ?? null;
  const basisGone = isBasisGone(history.error);
  // 没有指定口径而结果是混合的：改看现金，否则一打开看不到收益率和回撤
  const redirecting = head?.basis === "mixed" && basis === null;

  useEffect(() => {
    if (basisGone) {
      setTrustKnown(false);
      if (basis !== null) update({ basis: null });
    } else if (redirecting) {
      update({ basis: "cash" });
    } else if (head !== null && head.basis !== null && head.basis !== "mixed" && basis === "mixed") {
      setTrustKnown(false);
      update({ basis: null });
    }
  }, [basisGone, redirecting, head, basis, update]);

  // 换条件后新结果还没到时，口径控件保持原样，不闪
  const available = useRef<{ scope: string; list: readonly PerfBasis[] }>({ scope, list: [] });
  const choices = head?.basis_available ?? (available.current.scope === scope ? available.current.list : []);
  useEffect(() => {
    if (head) available.current = { scope, list: head.basis_available };
  }, [head, scope]);

  const ready = head !== null && !redirecting;
  return (
    <>
      <div className="b10-toolbar perf-anchor">
        <Segmented
          ariaLabel="周期"
          options={PERIODS}
          value={period}
          onChange={(v) => update({ period: v, from: null, to: null })}
        />
        {period === "day" && (
          <Segmented<PerfWindowKey>
            ariaLabel="时间范围"
            options={PERF_WINDOWS}
            value={drill ? null : range}
            onChange={(v) => update({ range: v, from: null, to: null })}
          />
        )}
        {drill && (
          <Button size="sm" aria-label={`清除 ${drillLabel(drill)}，回到上一级`} onClick={() => update(undrillPatch(params))}>
            {drillLabel(drill)} ×
          </Button>
        )}
        {choices.length > 1 && (
          <Segmented
            ariaLabel="口径"
            options={BASIS_OPTIONS.map(({ value, label }) => ({
              value,
              label: basisCounts && value !== "mixed" ? `${label} ${basisCounts[value]}` : label,
            }))}
            value={ready ? head.basis : (sent ?? "mixed")}
            onChange={(v) => update({ basis: v })}
          />
        )}
        {(accounts.length > 1 || account !== null) && (
          <Select
            ariaLabel="账户"
            value={account ?? ""}
            // 换账户后口径可能不同
            onChange={(v) => update({ account: v, basis: null })}
            options={[
              { value: "", label: "全部账户" },
              ...[...new Set([...accounts, ...(account ? [account] : [])])].map((a) => ({ value: a, label: a })),
            ]}
          />
        )}
        <span className="spacer" />
        {ready && <PerfNotes align="right" source={notesOf(head, legacy, untrackedReason)} nameOf={nameOf} />}
      </div>
      {!basisGone && !redirecting && <LoadState history={history} explain={explain} />}
      {ready && (
        <>
          <StatusNotice r={head} empty={empty} />
          <Content key={key} history={history} head={head} params={params} search={search} update={update} />
        </>
      )}
    </>
  );
}
