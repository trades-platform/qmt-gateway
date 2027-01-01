/* 单个策略的详情页：吸顶操作栏 + 标签页。任何标签下都能停止策略。 */

import { useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { Link, useParams, useSearchParams } from "react-router-dom";

import type { StrategySummaryView } from "../../../api/strategies";
import { Button } from "../../../ui/Button";
import { ErrorBoundary } from "../../../ui/ErrorBoundary";
import { Popover } from "../../../ui/Popover";
import { Spinner } from "../../../ui/Spinner";
import { SymbolText } from "../../../ui/SymbolLabel";
import { Tabs } from "../../../ui/Tabs";
import { Tag } from "../../../ui/Tag";
import { findSelectOption, runnerDisabledText, STRATEGY_MODE_OPTIONS, strategyRowStatus } from "../helpers";
import { useStrategies } from "../strategiesContext";
import { StrategyRunActions } from "../StrategyActions";

import { resolveTab, visibleTabs } from "./tabs";

function MoreMenu({ s }: { s: StrategySummaryView }): ReactNode {
  const { safeMode, busySid, openConfirm, openRename, openCredential, toggleArchive } = useStrategies();
  const [open, setOpen] = useState(false);
  const archived = s.state === "ARCHIVED";
  const busy = busySid === s.sid;
  const item = (label: string, onClick: () => void, disabled = safeMode): ReactNode => (
    <Button
      size="sm"
      variant="ghost"
      disabled={disabled}
      onClick={() => {
        setOpen(false);
        onClick();
      }}
    >
      {label}
    </Button>
  );
  return (
    <span className="popover-wrap">
      <Button size="sm" aria-haspopup="dialog" aria-expanded={open} onClick={() => setOpen((v) => !v)}>
        更多
      </Button>
      <Popover open={open} onClose={() => setOpen(false)} align="right" ariaLabel="更多操作">
        <div className="sd-menu">
          {!archived && !s.risk_paused && item("暂停风控", () => openConfirm(s, "pause"), safeMode || busy)}
          {item("改名", () => openRename(s))}
          {!archived && s.kind !== "managed" && item("签发或更换口令", () => openCredential(s))}
          {item(archived ? "取消归档" : "归档", () => toggleArchive(s), safeMode || busy)}
        </div>
      </Popover>
    </span>
  );
}

function DetailHeader({ s }: { s: StrategySummaryView }): ReactNode {
  const { data, safeMode, openEdit } = useStrategies();
  const status = strategyRowStatus(s);
  const name = s.display_name?.trim();
  const mode = findSelectOption(STRATEGY_MODE_OPTIONS, s.mode ?? "");
  return (
    <>
      <nav aria-label="面包屑" className="sd-crumbs">
        <Link to="/strategies">策略</Link>
        <span className="muted">/</span>
        <SymbolText>{name || s.sid}</SymbolText>
      </nav>
      <div className="b10-toolbar">
        <h2 className="b10-title">
          <SymbolText>{name || s.sid}</SymbolText>
        </h2>
        {name && <span className="muted mono">{s.sid}</span>}
        <span className={`b10-status b10-status-${status.tone}`}>{status.label}</span>
        {mode && <Tag tone={s.mode === "live" ? "accent" : "default"}>{mode.label}</Tag>}
        {s.risk_paused && <Tag tone="danger">风控已暂停</Tag>}
        {s.action === "switch_wait" && <Tag tone="warn">等待切换到 rev {s.target_rev ?? "?"}</Tag>}
        {data?.restore_pending && <Tag tone="danger">恢复锁生效中(禁下单)</Tag>}
        <span className="spacer" />
        <StrategyRunActions s={s} showRestart />
        {s.state !== "ARCHIVED" && (
          <Button size="sm" disabled={safeMode} onClick={() => openEdit(s)}>
            编辑配置
          </Button>
        )}
        <MoreMenu s={s} />
      </div>
      {status.detail && <div className="b10-hint mono sd-status-detail">{status.detail}</div>}
    </>
  );
}

function StrategyDetail({ s }: { s: StrategySummaryView }): ReactNode {
  const { data, safeMode, error } = useStrategies();
  const [params, setParams] = useSearchParams();
  const pageRef = useRef<HTMLDivElement>(null);
  const tabs = visibleTabs({ s });
  const tab = resolveTab(tabs, params.get("tab"));
  const runnerOffText = s.kind === "managed" ? runnerDisabledText(data) : null;

  // 从列表进入时，外层滚动容器还停在列表的位置
  useLayoutEffect(() => {
    const scroller = pageRef.current?.closest(".app-main");
    if (scroller) scroller.scrollTop = 0;
  }, []);

  return (
    <div className={tab.fill ? "b10-page sd-page sd-page-fill" : "b10-page sd-page"} ref={pageRef}>
      <header className="sd-head">
        <DetailHeader s={s} />
        <Tabs
          items={tabs.map((t) => {
            const badge = t.badge?.({ s });
            return {
              id: t.id,
              label: badge ? (
                <>
                  {t.label} <Tag tone="warn">{badge}</Tag>
                </>
              ) : (
                t.label
              ),
            };
          })}
          active={tab.id}
          // replace：后退键直接回到列表，而不是逐个退回看过的标签
          onChange={(id) => setParams({ tab: id }, { replace: true })}
        />
      </header>
      {error && (
        <div className="banner banner-danger">
          <SymbolText>{error}</SymbolText>
        </div>
      )}
      {safeMode && (
        <div className="banner banner-danger">
          当前处于 <strong>SAFE_MODE</strong> 只读保护，禁止启动/修改/归档策略。
        </div>
      )}
      {runnerOffText && (
        <div className="banner banner-warn">
          <strong>托管策略无法启动：</strong>
          {runnerOffText}
        </div>
      )}
      {s.state === "ARCHIVED" && (
        <div className="banner banner-warn">该策略已归档，只能查看。如需使用，请在「更多」中取消归档。</div>
      )}
      {/* 只挂载当前标签：离开日志页即断开日志流 */}
      <ErrorBoundary key={tab.id} name={tab.label}>
        <tab.Component s={s} />
      </ErrorBoundary>
    </div>
  );
}

export function StrategyDetailPage(): ReactNode {
  const { sid = "" } = useParams();
  const { data, error } = useStrategies();
  const s = data?.items.find((it) => it.sid === sid);
  // key：换策略时整页重建，日志和未提交的状态不会串到另一个策略
  if (s) return <StrategyDetail key={sid} s={s} />;
  return (
    <div className="b10-page">
      <nav aria-label="面包屑" className="sd-crumbs">
        <Link to="/strategies">策略</Link>
        <span className="muted">/</span>
        <span className="mono">{sid}</span>
      </nav>
      {error && (
        <div className="banner banner-danger">
          <SymbolText>{error}</SymbolText>
        </div>
      )}
      {data ? (
        <div className="banner banner-warn">
          <strong>策略不存在：</strong>没有 ID 为 <code className="mono">{sid}</code> 的策略。{" "}
          <Link to="/strategies">返回列表</Link>
        </div>
      ) : (
        !error && (
          <div className="muted">
            <Spinner /> 正在加载策略...
          </div>
        )
      )}
    </div>
  );
}
