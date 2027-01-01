/* 顶部固定横幅：现在有没有结果不明、或迟迟没有确认的订单。

   两个页签都显示，不受窗口和来源筛选影响。读不到时一律显示“无法确认”，不沿用上次的正常状态。 */

import { useEffect, useRef, useState, type ReactNode } from "react";
import { Link } from "react-router-dom";

import type { AttentionResp, AttentionView } from "../../api/metrics";
import { fmtEpochUs, fmtInt } from "../../lib/format";
import { Dot } from "../../ui/Dot";

import { ageText, clockText, metricsDisabled } from "./texts";

/** 正常每 5 秒更新一次；这么久没有新结果就不再可信 */
const STALE_MS = 15_000;
const MAX_LISTED = 3;

export interface AttentionSnapshot {
  /** 收到响应的本机时刻 */
  at: number;
  resp: AttentionResp;
}

interface Group {
  account: string;
  strategy: string;
  origin: string;
  oldest_age_ms: number;
}

interface Names {
  accounts: Readonly<Record<string, string>>;
  strategies: Readonly<Record<string, string>>;
}

function useNow(everyMs: number): number {
  const [now, setNow] = useState(() => Date.now());
  useEffect(() => {
    const tick = (): void => setNow(Date.now());
    const timer = window.setInterval(tick, everyMs);
    document.addEventListener("visibilitychange", tick);
    return () => {
      window.clearInterval(timer);
      document.removeEventListener("visibilitychange", tick);
    };
  }, [everyMs]);
  return now;
}

/** 测试单在工作台核对，策略订单在策略的委托页核对 */
const checkPath = (g: Group): string =>
  g.origin === "diag" ? "/workbench" : `/strategies/${encodeURIComponent(g.strategy)}?tab=orders`;

function Groups({ groups, names, showAge }: { groups: readonly Group[]; names: Names; showAge: boolean }): ReactNode {
  const more = groups.length - MAX_LISTED;
  return (
    <>
      {groups.slice(0, MAX_LISTED).map((g, i) => (
        <span key={`${g.account}|${g.strategy}|${g.origin}`}>
          {i > 0 && "；"}
          {names.accounts[g.account] ?? g.account}，
          <Link to={checkPath(g)} title={g.strategy}>
            {g.origin === "diag" ? "测试单" : (names.strategies[g.strategy] ?? g.strategy)}
          </Link>
          {showAge && `，最久 ${ageText(g.oldest_age_ms)}`}
        </span>
      ))}
      {more > 0 && `；另有 ${more} 组`}。
    </>
  );
}

function CheckButton({ g }: { g: Group | undefined }): ReactNode {
  if (!g) return null;
  return (
    <Link className="btn btn-danger" to={checkPath(g)}>
      {g.origin === "diag" ? "去工作台核对" : "核对委托"}
    </Link>
  );
}

function UnknownCell({ u, names }: { u: AttentionView["unknown"]; names: Names }): ReactNode {
  if (!u.count) {
    return (
      <div className="mx-al">
        <Dot tone="ok" />
        <span>没有结果不明的订单</span>
      </div>
    );
  }
  const escalated = u.groups.reduce((a, g) => a + g.escalated_from_timeout, 0);
  return (
    <div className="mx-al hot">
      <span className="big">
        {fmtInt(u.count)}
        <small>笔</small>
      </span>
      <span className="t">下单结果不明</span>
      <span className="d">
        <Groups groups={u.groups} names={names} showAge />
        柜台可能已收到，核对前不要重复下单。
        {escalated > 0 && `其中 ${escalated} 笔先是超时未确认，后来转为不明。`}
      </span>
      <CheckButton g={u.groups[0]} />
    </div>
  );
}

function UnconfirmedCell({ u, names }: { u: AttentionView["unconfirmed"]; names: Names }): ReactNode {
  const waiting = u.no_evidence ?? 0;
  const over = u.over_threshold ?? 0;
  const pending = u.pending_sysid
    ? `${u.pending_sysid} 笔柜台已收到、还没有委托号，最久 ${ageText(u.oldest_pending_sysid_ms)}`
    : null;
  if (over === 0) {
    const notes = [waiting > 0 ? `最老一笔已等 ${ageText(u.oldest_no_evidence_ms)}` : null, pending].filter(Boolean);
    return (
      <div className="mx-al">
        {/* 告警关闭时不判断，也就不能说正常 */}
        <Dot tone={u.threshold_ms > 0 ? "ok" : "muted"} />
        <span>
          {u.threshold_ms > 0
            ? waiting > 0
              ? "没有超时未确认的订单"
              : "没有等待柜台确认的订单"
            : `超时告警已关闭，${waiting} 笔在等柜台确认`}
          {notes.length > 0 && <span className="muted">，{notes.join("，")}</span>}
        </span>
      </div>
    );
  }
  const groups = u.groups.filter((g) => g.over_threshold > 0);
  return (
    <div className="mx-al hot">
      <span className="big">{clockText(u.oldest_no_evidence_ms ?? 0)}</span>
      <span className="t">
        {over} 笔订单超时未确认<span className="muted">，左侧是最老一笔</span>
      </span>
      <span className="d">
        <Groups groups={groups} names={names} showAge={groups.length > 1} />
        柜台没有任何回报，已超过 {u.threshold_ms / 1000} 秒告警线。
        {waiting > over && `另有 ${waiting - over} 笔在等。`}
        {pending && `${pending}。`}
      </span>
      <CheckButton g={groups[0]} />
    </div>
  );
}

function summary(a: AttentionView): string {
  const parts = [
    a.unknown.count ? `${a.unknown.count} 笔结果不明` : null,
    a.unconfirmed.over_threshold ? `${a.unconfirmed.over_threshold} 笔超时未确认` : null,
  ].filter(Boolean);
  return parts.length > 0 ? `有 ${parts.join("、")}` : "没有异常";
}

export function AttentionBar({
  snapshot,
  error,
  names,
}: {
  snapshot: AttentionSnapshot | null;
  /** 最近一次请求失败的原因 */
  error: unknown;
  names: Names;
}): ReactNode {
  const now = useNow(1000);
  const a = snapshot?.resp.attention ?? null;
  const lastGood = useRef<AttentionView | null>(null);
  if (a?.available) lastGood.current = a;

  let body: ReactNode;
  let tone = "";
  let spoken: string;
  if (!error && a === null) {
    spoken = "";
    body = (
      <div className="mx-al muted">
        <Dot tone="muted" />
        正在读取当前有没有异常订单…
      </div>
    );
  } else if (error || !a?.available || now - snapshot!.at > STALE_MS) {
    const last = lastGood.current;
    spoken = "无法确认当前有没有异常订单";
    tone = " stale";
    body = (
      <div className="mx-al">
        <Dot tone="warn" />
        <span>
          <b>无法确认当前有没有异常订单。</b>
          {metricsDisabled(error)
            ? "监控没有启用（metrics.enabled）。"
            : error || a?.available
              ? "读取失败或超时，正在自动重试。"
              : "网关没能检查在途订单，请查看日志。"}
          {last && `上次确认是 ${fmtEpochUs(last.as_of_us, "time")}，当时${summary(last)}。`}
        </span>
      </div>
    );
  } else {
    spoken = summary(a);
    if (a.unknown.count || a.unconfirmed.over_threshold) tone = " hot";
    body = (
      <>
        <UnknownCell u={a.unknown} names={names} />
        <UnconfirmedCell u={a.unconfirmed} names={names} />
      </>
    );
  }
  return (
    <section className={`mx-alarm${tone}`} aria-label="当前异常订单">
      {body}
      {/* 时长每秒都在变，只播报状态变化 */}
      <span className="mx-sr" role="status">
        {spoken}
      </span>
    </section>
  );
}
