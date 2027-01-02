/* 策略列表页：全局状态与操作 + 每个策略一行，点进去是详情页。 */

import { Fragment, useLayoutEffect, useMemo, useRef, type MouseEvent, type ReactNode } from "react";
import { Link, useNavigate } from "react-router-dom";

import type { StrategyPerfView, StrategySummaryView } from "../../api/strategies";
import { useAnnotate } from "../../lib/symbolNames";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { SymbolText } from "../../ui/SymbolLabel";
import { Tag } from "../../ui/Tag";

import {
  findSelectOption,
  formatStrategyLabel,
  isPendingRestart,
  runnerDisabledText,
  STRATEGY_KIND_SHORT,
  STRATEGY_MODE_OPTIONS,
  strategyRowStatus,
} from "./helpers";
import {
  closedText,
  closingCell,
  flagsOf,
  hasAnnualized,
  perfBySid,
  strategyCell,
  windowLabel,
  type PerfCell,
  type PerfState,
} from "./perf";
import { untrackedText } from "./pnl";
import { LineText, rateClass } from "./PerfFigs";
import { PortfolioSummary } from "./PortfolioSummary";
import { shutdownStatus } from "./shutdown";
import { ShutdownBadge, ShutdownBanner } from "./ShutdownStatus";
import { strategyPath, useStrategies } from "./strategiesContext";
import { StrategyRunActions } from "./StrategyActions";
import { clearFilters, filterMeta, filterStrategies, hasActiveFilter, withScope } from "./strategyFilter";
import { StrategyFilterBar, StrategyScopeTabs } from "./StrategyFilterBar";

function PerfTd({ cell, to }: { cell: PerfCell; to: string }): ReactNode {
  const annotate = useAnnotate([cell.title ?? ""]);
  return (
    <td className="b10-num">
      <Link to={to} className="pnl-link" title={cell.title && annotate(cell.title)}>
        {cell.amount && <div className={`mono ${cell.amount.cls}`}>{cell.amount.text}</div>}
        {cell.lines.map((l, i) => (
          <div key={i} className={l.plain ? "b10-hint pnl-note" : rateClass("mono pnl-rate", l)}>
            <LineText line={l} />
          </div>
        ))}
        {cell.notes.length > 0 && (
          <div className="b10-hint pnl-note">
            {cell.notes.map((n, i) => (
              <Fragment key={i}>
                {i > 0 && " · "}
                <span className={n.warn ? "tone-warn" : undefined}>
                  <SymbolText>{n.text}</SymbolText>
                </span>
              </Fragment>
            ))}
          </div>
        )}
      </Link>
    </td>
  );
}

function PerfCells({ sid, it, perf }: { sid: string; it: StrategyPerfView | undefined; perf: PerfState }): ReactNode {
  const untracked = it ? untrackedText(it.pnl) : null;
  if (!it || !perf.data || untracked) {
    return (
      <td colSpan={3} className="b10-num muted" title={untracked?.long}>
        {untracked?.short ?? (!perf.data && perf.failed ? "加载失败" : "加载中")}
      </td>
    );
  }
  const { window, closed_date } = perf.data;
  const tab = strategyPath(sid, "pnl");
  return (
    <>
      <PerfTd cell={strategyCell(it, "today", closed_date)} to={tab} />
      <PerfTd
        cell={strategyCell(it, window === "all" ? "total" : "window", closed_date)}
        to={`${tab}&range=${window}`}
      />
      <PerfTd cell={closingCell(it.perf)} to={`${tab}&range=${window}`} />
    </>
  );
}

const BASIS_NOTE = { cash: null, credit_limit: "额度口径", mixed: "两种口径" } as const;

function StrategyRow({
  s,
  it,
  perf,
}: {
  s: StrategySummaryView;
  it: StrategyPerfView | undefined;
  perf: PerfState;
}): ReactNode {
  const navigate = useNavigate();
  const status = strategyRowStatus(s);
  const name = s.display_name?.trim();
  const annotate = useAnnotate([name ?? ""]);

  function openDetail(e: MouseEvent<HTMLTableRowElement>): void {
    // 链接和按钮自行处理；选中文字不算点击
    if ((e.target as Element).closest("a, button") || window.getSelection()?.toString()) return;
    navigate(strategyPath(s.sid));
  }

  const mode = findSelectOption(STRATEGY_MODE_OPTIONS, s.mode ?? "");
  const basis = it?.perf.basis ?? it?.pnl.basis;
  const hosting = [
    STRATEGY_KIND_SHORT[s.kind ?? ""] ?? "未配置",
    basis && BASIS_NOTE[basis],
    it && flagsOf(it.perf).has("legacy_ledger") && "旧实盘账本",
  ].filter(Boolean);
  // 正常状态合并成一行灰字，只有需要留意的才用标签
  const facts = [
    status.detail,
    s.kind === "managed" && s.connected && "已连接",
    s.takeover_confirmed && "已接管",
  ].filter(Boolean);

  return (
    <tr className={status.running ? "b10-row-link b10-row-running" : "b10-row-link"} onClick={openDetail}>
      <td>
        <Link
          to={strategyPath(s.sid)}
          className={name ? "ledger-name" : "ledger-name mono"}
          title={annotate(name || s.sid)}
        >
          <SymbolText>{name || s.sid}</SymbolText>
        </Link>
        {name && (
          <div className="ledger-sub mono" title={s.sid}>
            {s.sid}
          </div>
        )}
      </td>
      <td>
        {s.mode === "live" ? <Tag tone="accent">实盘</Tag> : <div>{mode?.label ?? "未指定"}</div>}
        <div className="ledger-sub" title={s.kind ?? undefined}>
          {hosting.join(" · ")}
        </div>
      </td>
      <td>
        <div className="strategy-status">
          <span className={`b10-status b10-status-${status.tone}`}>{status.label}</span>
          {s.risk_paused && <Tag tone="danger">风控已暂停</Tag>}
          {s.action === "switch_wait" && <Tag tone="warn">switch_wait → rev {s.target_rev ?? "?"}</Tag>}
          {isPendingRestart(s) && (
            <span title={`生效版本 rev ${s.effective_rev}，最新版本 rev ${s.current_rev}`}>
              <Tag tone="warn">待重启生效</Tag>
            </span>
          )}
        </div>
        {facts.length > 0 && <div className="ledger-sub b10-status-detail">{facts.join(" · ")}</div>}
      </td>
      <PerfCells sid={s.sid} it={it} perf={perf} />
      <td className="mono strategy-accounts col-acct" title={s.allowed_accounts.join("、") || undefined}>
        {s.allowed_accounts.slice(0, 2).map((a) => (
          <div key={a}>{a}</div>
        ))}
        {s.allowed_accounts.length > 2 && <div className="ledger-sub">另有 {s.allowed_accounts.length - 2} 个</div>}
        {s.allowed_accounts.length === 0 && "—"}
      </td>
      <td>
        <div className="b10-actions">
          <StrategyRunActions s={s} />
          <Link to={strategyPath(s.sid)} className="btn btn-sm">
            详情
          </Link>
        </div>
      </td>
    </tr>
  );
}

function emptyBox(title: ReactNode, desc: string | null, actions: ReactNode): ReactNode {
  return (
    <div className="ledger-empty" role="status">
      <strong>{title}</strong>
      {desc && <div className="muted">{desc}</div>}
      {actions && <div className="b10-actions">{actions}</div>}
    </div>
  );
}

export function StrategiesPage(): ReactNode {
  const {
    data,
    loading,
    safeMode,
    busySid,
    error,
    pollFailed,
    perf,
    perfWindow,
    refresh,
    selectedRestoreSids,
    toggleRestoreSid,
    restoreSelected,
    listScroll,
    listFilter,
    setListFilter,
    filterFacts,
    shown,
    openStopAll,
    openCreate,
  } = useStrategies();
  const pageRef = useRef<HTMLDivElement>(null);
  const searchRef = useRef<HTMLInputElement>(null);
  const shutdown = shutdownStatus(data, pollFailed);
  const lastRun = data?.last_run ?? null;
  const runnerOffText = runnerDisabledText(data);
  const runnerOff = runnerOffText !== null;
  const displayNameBySid = new Map((data?.items ?? []).map((s) => [s.sid, s.display_name ?? null]));

  const items = data?.items;
  const meta = useMemo(
    () => filterMeta(items ?? [], shown, listFilter, filterFacts),
    [items, shown, listFilter, filterFacts],
  );
  const bySid = useMemo(() => perfBySid(perf.data), [perf.data]);
  // 切换窗口后，标题和数字要等新结果到了再一起换
  const shownWindow = perf.data?.window ?? perfWindow;
  const closed = closedText(perf.data?.closed_through);
  const annualized = shown.some((s) => bySid.has(s.sid) && hasAnnualized(bySid.get(s.sid)!.perf));

  // 整页在外层容器里滚动，路由切换不会自动恢复位置
  useLayoutEffect(() => {
    const scroller = pageRef.current?.closest(".app-main");
    if (!scroller) return;
    scroller.scrollTop = listScroll.current;
    return () => {
      listScroll.current = scroller.scrollTop;
    };
  }, [listScroll]);

  // 空状态里的「重置筛选」点完就消失，焦点也要交还给搜索框
  function resetFilter(): void {
    setListFilter(clearFilters(listFilter));
    searchRef.current?.focus();
  }

  function emptyState(): ReactNode {
    if (!data && !error) {
      return emptyBox(
        <>
          <Spinner /> 正在加载策略列表
        </>,
        null,
        null,
      );
    }
    if (!data) {
      return emptyBox(
        "策略列表加载失败",
        "原因见上方提示，页面会自动重试。",
        <Button size="sm" onClick={refresh}>
          立即重试
        </Button>,
      );
    }
    if (meta.scope.all === 0) {
      return emptyBox(
        "还没有策略",
        "新建时可选实盘、模拟盘或只读观察。",
        <Button size="sm" variant="primary" disabled={safeMode} onClick={openCreate}>
          + 新建策略
        </Button>,
      );
    }
    if (hasActiveFilter(listFilter)) {
      const widened = withScope(listFilter, "all");
      const elsewhere = filterStrategies(data.items, widened, filterFacts).length;
      return emptyBox(
        "没有符合条件的策略",
        elsewhere > 0 ? "其他范围中有匹配的策略。" : "请调整关键词或筛选条件。",
        <>
          {elsewhere > 0 && (
            <Button size="sm" variant="primary" onClick={() => setListFilter(widened)}>
              在全部范围中查看 ({elsewhere})
            </Button>
          )}
          <Button size="sm" onClick={resetFilter}>
            重置筛选
          </Button>
        </>,
      );
    }
    if (listFilter.scope === "archived") {
      return emptyBox(
        "没有已归档的策略",
        "归档后的策略会移到这里。",
        <Button size="sm" onClick={() => setListFilter(withScope(listFilter, "active"))}>
          查看使用中
        </Button>,
      );
    }
    return emptyBox(
      "没有使用中的策略",
      `${meta.scope.archived} 个策略已归档，配置和收益仍可查看。`,
      <Button size="sm" onClick={() => setListFilter(withScope(listFilter, "archived"))}>
        查看已归档 ({meta.scope.archived})
      </Button>,
    );
  }

  return (
    <div className="b10-page" ref={pageRef}>
      <div className="b10-toolbar">
        <h2 className="b10-title">策略控制与配置</h2>
        <ShutdownBadge status={shutdown} stopAllDisabled={safeMode} onStopAll={openStopAll} />
        {data?.restore_pending && <Tag tone="danger">恢复锁生效中(禁下单)</Tag>}
        {runnerOff && <Tag tone="warn">托管不可用</Tag>}
        <span className="spacer" />
        <Button size="sm" variant="primary" disabled={safeMode} onClick={openCreate}>
          + 新建策略
        </Button>
        <Button size="sm" variant="danger" disabled={safeMode} onClick={openStopAll}>
          全部停止 (STOP-ALL)
        </Button>
        <Button size="sm" onClick={refresh} disabled={loading}>
          {loading ? <Spinner /> : "刷新"}
        </Button>
      </div>

      {safeMode && (
        <div className="banner banner-danger">
          当前处于 <strong>SAFE_MODE</strong> 只读保护，禁止启动/修改/归档策略。
        </div>
      )}
      {runnerOff && (
        <div className="banner banner-warn">
          <strong>托管策略无法启动：</strong>
          {runnerOffText}
        </div>
      )}
      <ShutdownBanner status={shutdown} />
      {lastRun && lastRun.count > 0 && (
        <div className="banner banner-ok b10-lastrun">
          <div>
            <strong>上次运行可恢复策略 ({lastRun.count})：</strong>
            <div className="b10-check-row">
              {lastRun.restorable.map((item) => (
                <label key={item.sid} className="b10-check mono">
                  <input
                    type="checkbox"
                    checked={selectedRestoreSids.has(item.sid)}
                    onChange={() => toggleRestoreSid(item.sid)}
                  />
                  <SymbolText>
                    {`${formatStrategyLabel(item.sid, displayNameBySid.get(item.sid))} (rev ${item.rev})`}
                  </SymbolText>
                </label>
              ))}
            </div>
          </div>
          <Button
            size="sm"
            variant="primary"
            disabled={safeMode || runnerOff || selectedRestoreSids.size === 0 || busySid !== null}
            onClick={restoreSelected}
          >
            一键恢复上次运行
          </Button>
        </div>
      )}
      {error && (
        <div className="banner banner-danger">
          <SymbolText>{error}</SymbolText>
        </div>
      )}

      <PortfolioSummary />

      <div className="panel ledger">
        <div className="panel-head ledger-head">
          <span className="title">策略列表</span>
          {meta.scope.all > 0 && <StrategyScopeTabs filter={listFilter} meta={meta} onChange={setListFilter} />}
          <span className="strategy-gen mono" title="策略配置版本">
            gen #{data?.gen_id ?? "-"}
          </span>
        </div>
        {meta.scope.all > 0 && (
          <StrategyFilterBar
            filter={listFilter}
            meta={meta}
            shown={shown.length}
            searchRef={searchRef}
            onChange={setListFilter}
            onReset={resetFilter}
          />
        )}
        <div className="panel-body">
          {shown.length > 0 ? (
            <table className="b10-table ledger-table strategy-table">
              <thead>
                <tr>
                  <th scope="col">策略名称 / ID</th>
                  <th scope="col">模式 / 托管方式</th>
                  <th scope="col">状态</th>
                  <th scope="col" className="b10-num">
                    今日收益（元）
                  </th>
                  <th scope="col" className="b10-num">
                    {shownWindow === "all" ? "累计收益（元）" : `${windowLabel(shownWindow)}收益，${closed}`}
                  </th>
                  <th scope="col" className="b10-num">
                    最大回撤（{windowLabel(shownWindow)}）
                    {annualized && <div>年化，{closed}</div>}
                  </th>
                  <th scope="col" className="col-acct">
                    账户
                  </th>
                  <th scope="col">操作</th>
                </tr>
              </thead>
              <tbody>
                {shown.map((s) => (
                  <StrategyRow key={s.sid} s={s} it={bySid.get(s.sid)} perf={perf} />
                ))}
              </tbody>
            </table>
          ) : (
            emptyState()
          )}
        </div>
      </div>
    </div>
  );
}
