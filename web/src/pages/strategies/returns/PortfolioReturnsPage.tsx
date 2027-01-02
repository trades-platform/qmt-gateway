/* 组合的历史收益：按运行中、使用中、全部，或网址里的一份固定名单回看。 */

import { useLayoutEffect, useMemo, useRef, type ReactNode } from "react";
import { Link, useSearchParams } from "react-router-dom";

import { ApiHttpError } from "../../../api/client";
import type { PerfGroupKey } from "../../../api/strategies";
import { Button } from "../../../ui/Button";
import { Segmented } from "../../../ui/Segmented";
import { formatStrategyLabel } from "../helpers";
import { basisCounts, flagsOf, GROUP_LABEL } from "../perf";
import { useStrategies } from "../strategiesContext";

import { ReturnsReview } from "./ReturnsReview";
import { patchParams } from "./returnsSeries";

const GROUPS: readonly PerfGroupKey[] = ["running", "active", "all"];

/** 名单里已不存在的策略；不是这类错误时为空。 */
function missingSids(err: unknown, sids: readonly string[], known: ReadonlySet<string> | null): string[] {
  if (!(err instanceof ApiHttpError)) return [];
  const data = err.data as { field?: unknown; reason?: unknown; sids?: unknown } | null;
  if (data?.field !== "sids" || data.reason !== "unknown") return [];
  const named = Array.isArray(data.sids) ? data.sids : [];
  return sids.filter((sid) => named.includes(sid) || (named.length === 0 && known !== null && !known.has(sid)));
}

export function PortfolioReturnsPage(): ReactNode {
  const { data: list, perf } = useStrategies();
  const { data } = perf;
  const [search, setSearch] = useSearchParams();
  const pageRef = useRef<HTMLDivElement>(null);

  const rawSids = search.get("sids");
  // 名单固定在网址里，不随列表筛选变化；手改的空段和重复项直接去掉，否则整个请求会被拒绝
  const sids = useMemo(
    () => (rawSids === null ? null : [...new Set(rawSids.split(",").filter(Boolean))].sort()),
    [rawSids],
  );
  const group = GROUPS.find((g) => g === search.get("group")) ?? "running";
  const members = sids ?? data?.groups[group].sids ?? [];
  const counts = data ? basisCounts(data, members) : null;

  // 从列表进入时，外层滚动容器还停在列表的位置
  useLayoutEffect(() => {
    const scroller = pageRef.current?.closest(".app-main");
    if (scroller) scroller.scrollTop = 0;
  }, []);

  const names = new Map((list?.items ?? []).map((s) => [s.sid, s.display_name]));
  const perfOf = new Map((data?.items ?? []).map((i) => [i.sid, i]));

  function showGroup(next: PerfGroupKey): void {
    setSearch(
      (prev) => {
        const q = patchParams(prev, { basis: null, from: null, to: null });
        q.delete("sids");
        if (next === "running") q.delete("group");
        else q.set("group", next);
        return q;
      },
      { replace: true },
    );
  }

  function explain(err: unknown): ReactNode {
    const gone = missingSids(err, sids ?? [], list && new Set(list.items.map((s) => s.sid)));
    if (sids === null || gone.length === 0) return null;
    return (
      <div className="banner banner-warn" role="status">
        名单中有策略已不存在：<span className="mono">{gone.join("、")}</span>{" "}
        <Button
          size="sm"
          onClick={() =>
            setSearch(
              (prev) => {
                const q = new URLSearchParams(prev);
                // 全部去掉后保留空名单，不能悄悄变成「运行中」
                q.set("sids", sids.filter((sid) => !gone.includes(sid)).join(","));
                return q;
              },
              { replace: true },
            )
          }
        >
          去掉后查看
        </Button>
      </div>
    );
  }

  const active = data?.groups.active.sids.length ?? 0;
  const target = sids ? { sids } : { group };
  return (
    <div className="b10-page sd-page" ref={pageRef}>
      <header className="sd-head">
        <nav aria-label="面包屑" className="sd-crumbs">
          <Link to="/strategies">策略</Link>
          <span className="muted">/</span>
          <span>历史收益</span>
        </nav>
        <div className="b10-toolbar">
          <h2 className="b10-title">{sids ? `所选 ${sids.length} 个策略` : "历史收益"}</h2>
          <Segmented
            ariaLabel="组合"
            options={GROUPS.map((g) => ({
              value: g,
              label: data ? `${GROUP_LABEL[g]} ${data.groups[g].sids.length}` : GROUP_LABEL[g],
            }))}
            value={sids ? null : group}
            onChange={showGroup}
          />
          <span className="muted">按当前名单回看，名单变动后整条历史随之变化</span>
        </div>
      </header>
      <ReturnsReview
        // key：换组合后不沿用上一个组合的口径判断
        key={JSON.stringify(target)}
        target={target}
        today={data?.today ?? null}
        knownMixed={counts !== null && counts.cash > 0 && counts.credit_limit > 0}
        basisCounts={counts ?? undefined}
        legacy={members.some((sid) => perfOf.has(sid) && flagsOf(perfOf.get(sid)!.perf).has("legacy_ledger"))}
        nameOf={(sid) => formatStrategyLabel(sid, names.get(sid))}
        untrackedReason={(sid) => perfOf.get(sid)?.pnl.reasons[0] ?? null}
        explain={explain}
        empty={
          <>
            没有{sids ? "可汇总" : GROUP_LABEL[group]}的策略{" "}
            {(sids !== null || group === "running") && active > 0 && (
              <Button size="sm" onClick={() => showGroup("active")}>
                查看使用中 ({active})
              </Button>
            )}
          </>
        }
      />
    </div>
  );
}
