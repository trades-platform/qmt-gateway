/* 共享成员台账：每个成员一行，持仓按需展开。 */

import { Fragment, useRef, useState, type ReactNode } from "react";

import type { AllocOwnerView, AllocPositionView } from "../../api/allocations";
import { fmtE4, fmtE4Exact, fmtInt, inferE4Dp } from "../../lib/format";
import { useAnnotate } from "../../lib/symbolNames";
import { Button } from "../../ui/Button";
import { LedgerSearch } from "../../ui/LedgerFilter";
import { Segmented } from "../../ui/Segmented";
import { SymbolLabel, SymbolText } from "../../ui/SymbolLabel";
import { Tag } from "../../ui/Tag";

import { summarizeFunds } from "../strategies/detail/holdings";
import { pnlAmount } from "../strategies/pnl";
import { computePositionMarketValueE4, fmtE4OrPending } from "./helpers";
import {
  DEFAULT_MEMBER_FILTER,
  filterMembers,
  hasMemberFilter,
  ledgerPositions,
  matchesQuick,
  memberIssues,
  memberMeta,
  symbolMatches,
  type Member,
  type MemberFilter,
  type MemberIssue,
  type MemberQuick,
  type MemberScope,
} from "./memberLedgerData";

const SCOPES: readonly { id: MemberScope; label: string; title?: string }[] = [
  { id: "current", label: "当前", title: "使用中的成员，以及退役后仍有余额的成员" },
  { id: "retired", label: "已退役" },
  { id: "all", label: "全部" },
];
const QUICK: readonly { id: MemberQuick; label: string; alert?: boolean }[] = [
  { id: "held", label: "有持仓" },
  { id: "debt", label: "有负债" },
  { id: "issue", label: "需处理", alert: true },
];
const ISSUES: Record<MemberIssue, { text: string; tone: "danger" | "warn"; title?: string }> = {
  negative_cash: { text: "资金为负", tone: "danger", title: "不抵消其他成员的余额，也不影响其他策略" },
  bad_position: { text: "持仓异常", tone: "danger", title: "数量为负，或可卖超过持仓" },
  unknown_debt: { text: "负债待核实", tone: "warn" },
  residual: { text: "已退役，仍有余额", tone: "warn", title: "可用「划拨」退回未归属" },
};

function Positions({ o, query }: { o: AllocOwnerView; query: string }): ReactNode {
  const rows = ledgerPositions(o);
  const dp = inferE4Dp(rows.map((p) => p.last_px_e4));
  return (
    <table className="b10-table member-positions">
      <thead>
        <tr>
          <th scope="col" className="sym-col">
            标的
          </th>
          {["持仓", "可卖", "锁定", "卖单占用", "成本（元）", "现价（元）", "市值（元）", "浮盈（元）"].map((h) => (
            <th key={h} scope="col" className="b10-num">
              {h}
            </th>
          ))}
        </tr>
      </thead>
      <tbody>
        {rows.map((p) => {
          const mv = computePositionMarketValueE4(p.total_qty, p.last_px_e4);
          const pnl = pnlAmount(p.unrealized_pnl_e4);
          return (
            <tr key={p.symbol} data-match={(query.trim() !== "" && symbolMatches(p.symbol, query)) || undefined}>
              <td className="sym-col">
                <SymbolLabel symbol={p.symbol} />
              </td>
              <td className="b10-num mono">{fmtInt(p.total_qty)}</td>
              <td className="b10-num mono">{fmtInt(p.sellable_qty)}</td>
              <td className="b10-num mono">{fmtInt(Math.max(0, p.total_qty - p.sellable_qty))}</td>
              <td className="b10-num mono">{fmtInt(p.reserved_sell_qty)}</td>
              <td className="b10-num mono">{fmtE4Exact(p.cost_e4)}</td>
              <td className="b10-num mono">
                {p.last_px_e4 === null ? <span className="muted">缺行情</span> : fmtE4(p.last_px_e4, dp)}
                {p.last_px_e4 !== null && p.pnl_stale && <div className="ledger-sub">行情滞后</div>}
              </td>
              <td className="b10-num mono">{mv === null ? "—" : fmtE4(mv)}</td>
              <td className={`b10-num mono ${pnl.cls}`}>{pnl.text}</td>
            </tr>
          );
        })}
      </tbody>
    </table>
  );
}

function heldText(rows: readonly AllocPositionView[]): string {
  if (rows.length !== 1) return `${rows.length} 只`;
  const p = rows[0]!;
  return p.total_qty === 0 && p.cost_e4 !== 0
    ? `${p.symbol} 残余成本 ${fmtE4Exact(p.cost_e4)} 元`
    : `${p.symbol} ${fmtInt(p.total_qty)} 股`;
}

function emptyBox(title: string, desc: string, actions: ReactNode): ReactNode {
  return (
    <div className="ledger-empty" role="status">
      <strong>{title}</strong>
      <div className="muted">{desc}</div>
      <div className="b10-actions">{actions}</div>
    </div>
  );
}

export function MemberLedger({
  owners,
  credit,
  canAdd,
  safeMode,
  onAdd,
  onBatch,
  onRetire,
  onReactivate,
}: {
  owners: readonly Member[];
  credit: boolean;
  canAdd: boolean;
  safeMode: boolean;
  onAdd: () => void;
  onBatch: () => void;
  onRetire: (sid: string) => void;
  onReactivate: (sid: string) => void;
}): ReactNode {
  const [filter, setFilter] = useState<MemberFilter>(DEFAULT_MEMBER_FILTER);
  const [open, setOpen] = useState<ReadonlySet<string>>(new Set());
  const searchRef = useRef<HTMLInputElement>(null);
  const shown = filterMembers(owners, filter);
  const meta = memberMeta(owners, shown, filter);
  const annotate = useAnnotate(owners.map((o) => o.display_name ?? ""));
  // 按全部成员决定显示哪些，搜索时按钮不会忽隐忽现
  const quickShown = QUICK.filter((x) => filter.quick === x.id || owners.some((o) => matchesQuick(o, x.id)));
  const showDebt = credit || owners.some((o) => o.debt_e4 !== 0);
  const cols = showDebt ? 7 : 6;

  const reset = (): void => {
    setFilter({ ...DEFAULT_MEMBER_FILTER, scope: filter.scope });
    searchRef.current?.focus();
  };
  const toggle = (sid: string): void => {
    const next = new Set(open);
    if (!next.delete(sid)) next.add(sid);
    setOpen(next);
  };
  const add = canAdd && (
    <Button size="sm" disabled={safeMode} onClick={onAdd}>
      + 添加成员
    </Button>
  );

  function row(o: Member): ReactNode {
    const name = o.display_name?.trim();
    const issues = memberIssues(o);
    const rows = ledgerPositions(o);
    // 搜索代码时，命中的标的排在前面
    const hit = (p: AllocPositionView): number => Number(symbolMatches(p.symbol, filter.query));
    const symbols = [...rows].sort((a, b) => hit(b) - hit(a)).map((p) => p.symbol);
    const funds = summarizeFunds(o);
    const hasShares = rows.some((p) => p.total_qty !== 0 || p.sellable_qty !== 0);
    const pnl = pnlAmount(hasShares ? o.unrealized_pnl_e4 : null);
    const expanded = open.has(o.owner) && rows.length > 0;
    return (
      <Fragment key={o.owner}>
        <tr data-expanded={expanded || undefined}>
          <td>
            <div className="member-id">
              <span className={name ? "ledger-name" : "ledger-name mono"} title={annotate(name || o.owner)}>
                <SymbolText>{name || o.owner}</SymbolText>
              </span>
              {o.state === "RETIRED" && !issues.includes("residual") && <Tag>已退役</Tag>}
              {issues.map((i) => (
                <span key={i} title={ISSUES[i].title}>
                  <Tag tone={ISSUES[i].tone}>{ISSUES[i].text}</Tag>
                </span>
              ))}
            </div>
            {name && (
              <div className="ledger-sub mono" title={o.owner}>
                {o.owner}
              </div>
            )}
          </td>
          <td className="b10-num mono">
            {fmtE4Exact(o.cash_e4)}
            {o.reserved_cash_e4 !== 0 && (
              <div className="ledger-sub member-split">
                <span>可用 {fmtE4Exact(o.free_cash_e4)}</span>
                <span>占用 {fmtE4Exact(o.reserved_cash_e4)}</span>
              </div>
            )}
          </td>
          {showDebt && (
            <td className="b10-num mono">
              {o.debt_e4 === 0 ? <span className="muted">—</span> : fmtE4OrPending(o.debt_e4)}
            </td>
          )}
          <td className="b10-num mono">
            {!hasShares || funds.market_value_e4 === null ? (
              <span className="muted">—</span>
            ) : (
              fmtE4(funds.market_value_e4)
            )}
            {funds.missing.length > 0 && <div className="ledger-sub">{funds.missing.length} 只无法计价</div>}
            {funds.missing.length === 0 && o.pnl_stale && hasShares && <div className="ledger-sub">行情滞后</div>}
          </td>
          <td className={`b10-num mono ${pnl.cls}`}>{pnl.text}</td>
          <td>
            {rows.length === 0 ? (
              <span className="muted">无持仓</span>
            ) : (
              <button
                type="button"
                className="member-hold"
                aria-expanded={expanded}
                aria-label={`${name || o.owner} 持仓明细`}
                onClick={() => toggle(o.owner)}
              >
                <span className="member-caret" aria-hidden="true" />
                <span>
                  <span className={rows.length === 1 ? "mono" : undefined}>
                    <SymbolText>{heldText(rows)}</SymbolText>
                  </span>
                  {rows.length > 1 && (
                    <span className="ledger-sub mono">
                      <SymbolText>{`${symbols.slice(0, 2).join("、")}${symbols.length > 2 ? " 等" : ""}`}</SymbolText>
                    </span>
                  )}
                </span>
              </button>
            )}
          </td>
          <td className="member-act">
            <Button
              size="sm"
              variant="ghost"
              disabled={safeMode}
              onClick={() => (o.state === "ACTIVE" ? onRetire : onReactivate)(o.owner)}
            >
              {o.state === "ACTIVE" ? "退役" : "激活"}
            </Button>
          </td>
        </tr>
        {expanded && (
          <tr className="member-detail">
            <td colSpan={cols}>
              <Positions o={o} query={filter.query} />
            </td>
          </tr>
        )}
      </Fragment>
    );
  }

  function empty(): ReactNode {
    if (owners.length === 0) return emptyBox("还没有共享成员", "新建策略时选择本账户，或在这里添加已有策略。", add);
    if (hasMemberFilter(filter)) {
      const widened: MemberFilter = { ...filter, scope: "all" };
      const n = filterMembers(owners, widened).length;
      return emptyBox(
        "没有符合条件的成员",
        n > 0 ? "其他范围中有匹配的成员。" : "请调整关键词或筛选条件。",
        <>
          {n > 0 && (
            <Button size="sm" variant="primary" onClick={() => setFilter(widened)}>
              在全部范围中查看 ({n})
            </Button>
          )}
          <Button size="sm" onClick={reset}>
            重置筛选
          </Button>
        </>,
      );
    }
    if (filter.scope === "retired") {
      return emptyBox(
        "没有已退役的成员",
        "退役后的成员会移到这里。",
        <Button size="sm" onClick={() => setFilter(DEFAULT_MEMBER_FILTER)}>
          查看当前成员
        </Button>,
      );
    }
    return emptyBox(
      canAdd ? "没有使用中的成员" : "共享分账未启用",
      `${meta.scope.retired} 个${canAdd ? "" : "历史"}成员已退役，且没有余额。`,
      <Button size="sm" onClick={() => setFilter({ ...filter, scope: "retired" })}>
        查看已退役 ({meta.scope.retired})
      </Button>,
    );
  }

  return (
    <div className="ledger">
      {owners.length > 0 && (
        <div className="member-bar">
          <Segmented<MemberScope>
            ariaLabel="成员范围"
            value={filter.scope}
            onChange={(scope) => setFilter({ ...filter, scope })}
            options={SCOPES.map((s) => ({
              value: s.id,
              label: (
                <span title={s.title}>
                  {s.label} <span className="ledger-count">{meta.scope[s.id]}</span>
                </span>
              ),
            }))}
          />
          <div className="ledger-quick" role="group" aria-label="快捷筛选">
            {quickShown.map((x) => (
              <button
                key={x.id}
                type="button"
                aria-pressed={filter.quick === x.id}
                data-alert={(x.alert && meta.quick[x.id] > 0) || undefined}
                onClick={() => setFilter({ ...filter, quick: filter.quick === x.id ? "" : x.id })}
              >
                {x.label} <span className="ledger-count">{meta.quick[x.id]}</span>
              </button>
            ))}
          </div>
          {meta.hiddenIssues > 0 && (
            <Button size="sm" variant="danger" onClick={() => setFilter({ ...DEFAULT_MEMBER_FILTER, quick: "issue" })}>
              {meta.hiddenIssues} 个需处理成员未显示
            </Button>
          )}
          {hasMemberFilter(filter) && (
            <>
              <span className="ledger-filter-result" aria-live="polite">
                {shown.length} / {meta.scope[filter.scope]}
              </span>
              <Button size="sm" variant="ghost" onClick={reset}>
                重置
              </Button>
            </>
          )}
          <LedgerSearch
            value={filter.query}
            onChange={(query) => setFilter({ ...filter, query })}
            inputRef={searchRef}
            ariaLabel="搜索成员"
            placeholder="搜索名称、ID 或持仓代码"
          />
          {canAdd && (
            <span className="member-bar-actions">
              <Button size="sm" disabled={safeMode || !owners.some((o) => o.state === "ACTIVE")} onClick={onBatch}>
                批量设置目标金额
              </Button>
              {add}
            </span>
          )}
        </div>
      )}
      {/* 外层 .panel 会裁掉溢出内容，窄屏靠这一层横向滚动 */}
      <div className="panel-body">
        {shown.length === 0 ? (
          empty()
        ) : (
          <table className="b10-table ledger-table member-table">
            <thead>
              <tr>
                <th scope="col">成员</th>
                <th scope="col" className="b10-num">
                  {credit ? "额度（元）" : "资金（元）"}
                </th>
                {showDebt && (
                  <th scope="col" className="b10-num">
                    融资负债（元）
                  </th>
                )}
                <th scope="col" className="b10-num">
                  持仓市值（元）
                </th>
                <th scope="col" className="b10-num">
                  浮盈（元）
                </th>
                <th scope="col">持仓</th>
                <th scope="col" className="member-act">
                  操作
                </th>
              </tr>
            </thead>
            <tbody>{shown.map(row)}</tbody>
          </table>
        )}
      </div>
    </div>
  );
}
