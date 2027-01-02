/* 组合业绩面板：按运行中、使用中、当前筛选、全部四个组合看收益、回撤和本金。 */

import type { ReactNode } from "react";

import type {
  BasisPerf,
  IdleCapitalView,
  PerfBasis,
  PerfGroup,
  PerfWindowKey,
  StrategiesPerformanceResp,
} from "../../api/strategies";
import { fmtDate8, fmtE4, fmtEpochUs } from "../../lib/format";
import { useAnnotate } from "../../lib/symbolNames";
import { Button } from "../../ui/Button";
import { ScopeTabs, type LedgerOption } from "../../ui/LedgerFilter";
import { Segmented } from "../../ui/Segmented";
import { Tag } from "../../ui/Tag";

import { formatStrategyLabel } from "./helpers";
import {
  BASES,
  capitalColumn,
  capitalFigure,
  currentDrawdownCell,
  groupCell,
  liveCaption,
  maxDrawdownCell,
  missingCell,
  PERF_WINDOWS,
  returnLine,
  selectionKey,
  warmingProgress,
  windowCell,
  windowLabel,
  type PerfCell,
  type PerfSelection,
} from "./perf";
import { PerfNotes } from "./PerfNotes";
import { reasonCodeText } from "./pnl";
import { useStrategies } from "./strategiesContext";
import { DEFAULT_STRATEGY_FILTER, offersSelection } from "./strategyFilter";

const GROUP_LABEL: Record<PerfSelection, string> = {
  running: "运行中",
  active: "使用中",
  selected: "当前筛选",
  all: "全部",
};
const TOO_MANY = "最多汇总 200 个策略，请缩小筛选范围";

const noteText = (cell: PerfCell): string => cell.notes.map((n) => n.text).join(" · ");

function Fig({ label, cell, className }: { label: string; cell: PerfCell; className?: string }): ReactNode {
  return (
    <div className={className} title={cell.title}>
      <dt>{label}</dt>
      <dd>
        {cell.amount && <span className={`perf-val ${cell.amount.cls}`}>{cell.amount.text}</span>}
        {cell.lines.map((l, i) =>
          l.plain ? (
            <div key={i} className="perf-sub">
              {l.text}
            </div>
          ) : (
            <span key={i} className={`perf-rate ${l.cls}`}>
              {l.text}
            </span>
          ),
        )}
        {cell.notes.length > 0 && <div className="perf-sub">{noteText(cell)}</div>}
      </dd>
    </div>
  );
}

function Block({ caption, className, children }: { caption: string; className?: string; children: ReactNode }): ReactNode {
  return (
    <section className={className ? `perf-block ${className}` : "perf-block"}>
      <h3 className="perf-cap">{caption}</h3>
      <dl className="perf-dl">{children}</dl>
    </section>
  );
}

const LOADING: PerfCell = { amount: { text: "加载中", cls: "muted" }, lines: [], notes: [] };

/** 单一口径的三组数字；`g` 为 null 时正在加载。 */
function Figures({ g, window, closedDate }: { g: PerfGroup | null; window: PerfWindowKey; closedDate: string }): ReactNode {
  const r = g?.perf.rates ?? null;
  const credit = g?.perf.basis === "credit_limit";
  const toDay = r?.window.to_day;
  const live = r ? liveCaption(r, closedDate) : "今日与累计";
  const capital = g && r && capitalFigure(g, credit ? "credit_limit" : "cash", r);
  return (
    <div className="perf-figs">
      <Block caption={credit ? `${live} · 额度口径` : live}>
        <Fig label="今日" cell={g ? groupCell(g, "today", closedDate) : LOADING} />
        <Fig label="累计" cell={g ? groupCell(g, "total", closedDate) : LOADING} />
      </Block>
      <Block caption={`${windowLabel(window)}${toDay ? `，收盘至 ${fmtDate8(toDay)}` : ""}`}>
        {window !== "all" && <Fig label="区间收益" cell={g ? windowCell(g.perf, closedDate) : LOADING} />}
        <Fig label="最大回撤" cell={g ? maxDrawdownCell(g.perf, closedDate) : LOADING} />
        <Fig label="当前回撤" cell={g ? currentDrawdownCell(g.perf, closedDate) : LOADING} className="dd-now" />
      </Block>
      <Block caption="本金" className="capital">
        {capital ? (
          <Fig {...capital} />
        ) : (
          <Fig label="净投入" cell={g ? missingCell(g.perf, closedDate) : LOADING} />
        )}
      </Block>
    </div>
  );
}

function NumTd({ cell }: { cell: PerfCell }): ReactNode {
  return (
    <td className="b10-num" title={cell.title}>
      {cell.amount && <div className={`mono ${cell.amount.cls}`}>{cell.amount.text}</div>}
      {cell.lines.map((l, i) => (
        <div key={i} className={l.plain ? "ledger-sub" : `mono ${cell.amount ? "pnl-rate " : ""}${l.cls}`}>
          {l.text}
        </div>
      ))}
      {cell.notes.length > 0 && <div className="b10-hint pnl-note">{noteText(cell)}</div>}
    </td>
  );
}

function SideRow({
  g,
  basis,
  p,
  showWindow,
  closedDate,
}: {
  g: PerfGroup;
  basis: PerfBasis;
  p: BasisPerf;
  showWindow: boolean;
  closedDate: string;
}): ReactNode {
  const capital = p.rates && capitalColumn(g, basis, p.rates);
  // 分口径的今日、累计没有对应的金额字段，任何时段都只有比率
  const rate = (metric: "today" | "total"): PerfCell => ({
    amount: null,
    lines: [returnLine(p, metric, closedDate)],
    notes: [],
  });
  return (
    <tr>
      <td>
        <strong>{basis === "cash" ? "现金账户" : "两融账户"}</strong>
        <div className="ledger-sub">
          {p.coverage.sids.length} 个策略{basis === "credit_limit" && "，按买入额度"}
        </div>
      </td>
      {!capital ? (
        <td className="b10-num muted" colSpan={showWindow ? 6 : 5}>
          {reasonCodeText(p.reasons[0] ?? null)}
        </td>
      ) : (
        <>
          <NumTd cell={rate("today")} />
          <NumTd cell={rate("total")} />
          {showWindow && <NumTd cell={windowCell(p, closedDate)} />}
          <NumTd cell={maxDrawdownCell(p, closedDate)} />
          <NumTd cell={currentDrawdownCell(p, closedDate)} />
          <NumTd cell={capital} />
        </>
      )}
    </tr>
  );
}

/** 现金和两融的比率不能合并：合计行只有金额，两种口径各一行。 */
function MixedTable({
  g,
  sides,
  window,
  closedDate,
}: {
  g: PerfGroup;
  sides: Record<PerfBasis, BasisPerf>;
  window: PerfWindowKey;
  closedDate: string;
}): ReactNode {
  const showWindow = window !== "all";
  const captions = new Set(BASES.flatMap((b) => (sides[b].rates ? [liveCaption(sides[b].rates!, closedDate)] : [])));
  return (
    <div className="perf-mixed-scroll">
      <table className="b10-table perf-mixed" aria-label="组合业绩，按口径分列">
        <thead>
          <tr>
            <th scope="col">口径</th>
            <th scope="col" className="b10-num">
              今日{captions.size === 1 && `，${[...captions][0]}`}
            </th>
            <th scope="col" className="b10-num">
              累计
            </th>
            {showWindow && (
              <th scope="col" className="b10-num">
                区间收益（{windowLabel(window)}）
              </th>
            )}
            <th scope="col" className="b10-num">
              最大回撤
            </th>
            <th scope="col" className="b10-num">
              当前回撤
            </th>
            <th scope="col" className="b10-num">
              净投入（元）
            </th>
          </tr>
        </thead>
        <tbody>
          <tr className="sum">
            <td>
              <strong>合计</strong>
            </td>
            <NumTd cell={groupCell(g, "today", closedDate)} />
            <NumTd cell={groupCell(g, "total", closedDate)} />
            <td className="b10-num muted" colSpan={showWindow ? 4 : 3}>
              两种口径的比率不合并
            </td>
          </tr>
          {BASES.map((b) => (
            <SideRow key={b} g={g} basis={b} p={sides[b]} showWindow={showWindow} closedDate={closedDate} />
          ))}
        </tbody>
      </table>
    </div>
  );
}

function Notice({ text, children }: { text: string; children?: ReactNode }): ReactNode {
  return (
    <div className="perf-notice muted" role="status">
      {text}
      {children}
    </div>
  );
}

/** 未运行但仍有资金；两种口径分开写，不相加。 */
function idleCapitalText(idle: IdleCapitalView): string | null {
  const unknown = idle.unknown_sids.length;
  if (idle.sids.length === 0) return unknown > 0 ? `${unknown} 个未运行策略算不出权益，可能仍有资金` : null;
  const parts = BASES.flatMap((b) => {
    const { equity_e4, mv_e4 } = idle.by_basis[b];
    if (!equity_e4 && !mv_e4) return [];
    const held = mv_e4 === null ? "" : `（持仓 ${fmtE4(mv_e4)} 元）`;
    return `${b === "cash" ? "现金账户权益" : "两融额度权益"} ${equity_e4 === null ? "—" : fmtE4(equity_e4)} 元${held}`;
  });
  const amounts = parts.length > 0 ? `：${parts.join("，")}` : "";
  return `${idle.sids.length} 个未运行策略仍有资金${amounts}${unknown > 0 ? `，另有 ${unknown} 个算不出权益` : ""}`;
}

function memberText(g: PerfGroup): string {
  const excluded = new Set(g.excluded.map((x) => x.sid)).size;
  return [
    `按当前 ${g.sids.length} 个策略回看`,
    excluded > 0 && `${excluded} 个缺数未计入`,
    g.untracked_sids.length > 0 && `${g.untracked_sids.length} 个不统计`,
  ]
    .filter(Boolean)
    .join("，");
}

function GroupBody({
  g,
  selection,
  data,
  onShowActive,
}: {
  g: PerfGroup;
  selection: PerfSelection;
  data: StrategiesPerformanceResp;
  onShowActive: () => void;
}): ReactNode {
  const { perf } = g;
  if (g.sids.length === 0) {
    const active = data.groups.active.sids.length;
    return (
      <Notice text={`没有${GROUP_LABEL[selection]}的策略`}>
        {selection === "running" && active > 0 && (
          <Button size="sm" onClick={onShowActive}>
            查看使用中 ({active})
          </Button>
        )}
      </Notice>
    );
  }
  if (perf.reasons.includes("initializing")) return <Notice text="正在加载账本" />;
  if (perf.status === "not_tracked") {
    return <Notice text={`这些策略都不统计收益：${perf.reasons.map(reasonCodeText).join("、")}`} />;
  }
  if (perf.by_basis) return <MixedTable g={g} sides={perf.by_basis} window={data.window} closedDate={data.closed_date} />;
  return <Figures g={g} window={data.window} closedDate={data.closed_date} />;
}

export function PortfolioSummary(): ReactNode {
  const {
    data: list,
    perf,
    perfGroup,
    setPerfGroup,
    perfWindow,
    setPerfWindow,
    shown,
    listFilter,
    setListFilter,
  } = useStrategies();
  const { data, failed } = perf;
  const names = new Map((list?.items ?? []).map((s) => [s.sid, s.display_name]));
  const nameOf = (sid: string): string => formatStrategyLabel(sid, names.get(sid));
  const idleText = data && idleCapitalText(data.not_running_with_capital);
  const annotate = useAnnotate((data?.not_running_with_capital.sids ?? []).map(nameOf));
  if (list?.items.length === 0) return null;

  const { key, tooMany } = selectionKey(shown.map((s) => s.sid));
  const canSelect = offersSelection(listFilter);
  const selected = perfGroup === "selected";
  let group: PerfGroup | null = null;
  let notice: string | null = null;
  if (!selected) group = data?.groups[perfGroup] ?? null;
  else if (shown.length === 0) notice = "当前筛选没有策略";
  else if (tooMany) notice = TOO_MANY;
  else if (perf.rejectedSids === key) notice = "名单已变化，等待列表刷新";
  // 名单刚变、新结果还没到时不显示旧名单的数字
  else if (data?.groups.selected?.sids.join(",") === key) group = data.groups.selected;

  const tabs: LedgerOption<PerfSelection>[] = data
    ? (["running", "active", "selected", "all"] as const)
        .filter((id) => id !== "selected" || canSelect)
        .map((id) => ({
          id,
          label: GROUP_LABEL[id],
          count: id === "selected" ? shown.length : data.groups[id].sids.length,
          disabled: id === "selected" && tooMany,
        }))
    : [];
  const progress = data && warmingProgress(data);

  return (
    <section className="panel perf" aria-label="组合业绩">
      <div className="panel-head perf-head">
        <span className="title">组合业绩</span>
        {tabs.length > 0 && <ScopeTabs ariaLabel="组合" options={tabs} value={perfGroup} onChange={setPerfGroup} />}
        {canSelect && tooMany && !selected && <span>{TOO_MANY}</span>}
        {progress && (
          <span>
            比率计算中，已完成 {progress.done}/{progress.total}
          </span>
        )}
        {data && failed && <Tag tone="warn">数据停在 {fmtEpochUs(data.ts_us, "time")}</Tag>}
        <div className="perf-tools">
          <Segmented ariaLabel="统计区间" options={PERF_WINDOWS} value={perfWindow} onChange={setPerfWindow} />
        </div>
      </div>
      {notice ? (
        <Notice text={notice} />
      ) : data && group ? (
        <GroupBody g={group} selection={perfGroup} data={data} onShowActive={() => setPerfGroup("active")} />
      ) : failed ? (
        <Notice text="业绩加载失败，将自动重试" />
      ) : (
        <Figures g={null} window={perfWindow} closedDate="" />
      )}
      {data && (group || idleText) && (
        <div className="perf-foot perf-anchor">
          {group && (
            <>
              <span>{memberText(group)}</span>
              <PerfNotes group={group} data={data} nameOf={nameOf} />
            </>
          )}
          {idleText && (
            <span
              className="idle-capital"
              title={annotate(data.not_running_with_capital.sids.map(nameOf).join("、")) || undefined}
            >
              {idleText}{" "}
              <button
                type="button"
                className="link-btn"
                onClick={() => setListFilter({ ...DEFAULT_STRATEGY_FILTER, status: "idle_capital" })}
              >
                查看
              </button>
            </span>
          )}
        </div>
      )}
    </section>
  );
}
