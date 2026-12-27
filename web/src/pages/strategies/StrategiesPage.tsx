/* 策略列表页：全局状态与操作 + 每个策略一行，点进去是详情页。 */

import { useLayoutEffect, useRef, type MouseEvent, type ReactNode } from "react";
import { Link, useNavigate } from "react-router-dom";

import type { StrategySummaryView } from "../../api/strategies";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";

import { formatStrategyLabel, isPendingRestart, runnerDisabledText, strategyRowStatus } from "./helpers";
import { shutdownStatus } from "./shutdown";
import { ShutdownBadge, ShutdownBanner } from "./ShutdownStatus";
import { strategyPath, useStrategies } from "./strategiesContext";
import { StrategyRunActions } from "./StrategyActions";

function StrategyRow({ s }: { s: StrategySummaryView }): ReactNode {
  const navigate = useNavigate();
  const status = strategyRowStatus(s);
  const name = s.display_name?.trim();

  function openDetail(e: MouseEvent<HTMLTableRowElement>): void {
    // 链接和按钮自行处理；选中文字不算点击
    if ((e.target as Element).closest("a, button") || window.getSelection()?.toString()) return;
    navigate(strategyPath(s.sid));
  }

  return (
    <tr className={status.running ? "b10-row-link b10-row-running" : "b10-row-link"} onClick={openDetail}>
      <td>
        <Link to={strategyPath(s.sid)} className={name ? undefined : "mono"}>
          <strong>{name || s.sid}</strong>
        </Link>
        {name && <div className="muted mono">{s.sid}</div>}
        {s.risk_paused && (
          <div>
            <Tag tone="danger">风控已暂停</Tag>
          </div>
        )}
        {s.action === "switch_wait" && (
          <div>
            <Tag tone="warn">switch_wait → rev {s.target_rev ?? "?"}</Tag>
          </div>
        )}
      </td>
      <td>
        <Tag>{s.kind ?? "-"}</Tag>{" "}
        {s.mode && <Tag tone={s.mode === "live" ? "accent" : "default"}>{s.mode}</Tag>}
      </td>
      <td>
        <div className={`b10-status b10-status-${status.tone}`}>{status.label}</div>
        {status.detail && <div className="b10-hint b10-status-detail mono">{status.detail}</div>}
        {s.kind === "managed" && s.connected && <Tag tone="ok">已连接</Tag>}
        {s.takeover_confirmed && <Tag tone="ok">已接管</Tag>}
      </td>
      <td className="mono">
        {s.current_rev} / {s.effective_rev ?? "-"} / {s.restorable_rev ?? "-"}
        {isPendingRestart(s) && (
          <div>
            <Tag tone="warn">待重启生效</Tag>
          </div>
        )}
      </td>
      <td className="mono">{s.allowed_accounts.join(", ") || "-"}</td>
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

export function StrategiesPage(): ReactNode {
  const {
    data,
    loading,
    safeMode,
    busySid,
    error,
    pollFailed,
    refresh,
    selectedRestoreSids,
    toggleRestoreSid,
    restoreSelected,
    listScroll,
    openStopAll,
    openCreate,
  } = useStrategies();
  const pageRef = useRef<HTMLDivElement>(null);
  const shutdown = shutdownStatus(data, pollFailed);
  const lastRun = data?.last_run ?? null;
  const runnerOffText = runnerDisabledText(data);
  const runnerOff = runnerOffText !== null;
  const displayNameBySid = new Map((data?.items ?? []).map((s) => [s.sid, s.display_name ?? null]));

  // 整页在外层容器里滚动，路由切换不会自动恢复位置
  useLayoutEffect(() => {
    const scroller = pageRef.current?.closest(".app-main");
    if (!scroller) return;
    scroller.scrollTop = listScroll.current;
    return () => {
      listScroll.current = scroller.scrollTop;
    };
  }, [listScroll]);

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
                  <span>
                    {formatStrategyLabel(item.sid, displayNameBySid.get(item.sid))} (rev {item.rev})
                  </span>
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
      {error && <div className="banner banner-danger">{error}</div>}

      <div className="panel">
        <div className="panel-head">
          <span className="title">策略列表 ({data?.items.length ?? 0})</span>
          <span className="spacer" />
          <span className="muted mono">gen #{data?.gen_id ?? "-"}</span>
        </div>
        <div className="panel-body">
          <table className="b10-table">
            <thead>
              <tr>
                <th>策略名称 / ID</th>
                <th>类型 / 模式</th>
                <th>状态</th>
                <th>版本指针 (cur / eff / rest)</th>
                <th>账户</th>
                <th>操作</th>
              </tr>
            </thead>
            <tbody>
              {(data?.items ?? []).map((s) => (
                <StrategyRow key={s.sid} s={s} />
              ))}
              {(!data || data.items.length === 0) && (
                <tr>
                  <td colSpan={6} className="muted">
                    {data ? "暂无策略配置" : "正在加载策略列表..."}
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}
