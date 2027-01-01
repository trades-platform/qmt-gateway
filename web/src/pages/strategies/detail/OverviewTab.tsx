/* 概览：收益、核心参数、资金与持仓、运行状态、版本、归属，以及不能启动时的原因。 */

import type { ReactNode } from "react";

import { strategiesApi } from "../../../api/strategies";
import { Button } from "../../../ui/Button";
import { KvTable } from "../../../ui/KvTable";
import { SymbolText } from "../../../ui/SymbolLabel";
import {
  findSelectOption,
  isPendingRestart,
  preflightIssueText,
  STRATEGY_KIND_OPTIONS,
  STRATEGY_MODE_OPTIONS,
  strategyControls,
  strategyRowStatus,
} from "../helpers";

import { AccountHoldings } from "./AccountHoldings";
import { CoreParamsPanel } from "./CoreParamsPanel";
import { PnlCards } from "./PnlCards";
import type { StrategyTabContext } from "./tabs";
import { useResource } from "./useResource";

function PreflightPanel({ s }: StrategyTabContext): ReactNode {
  // 启动弹窗默认选最新版本，这里检查同一个版本
  const rev = s.current_rev;
  const { data, error, loading, reload } = useResource(
    (signal) => strategiesApi.preflight(s.sid, rev, signal),
    [rev, s.proc_state, s.action].join("|"),
  );
  const issues = (title: string, items: NonNullable<typeof data>["blockers"], cls: string): ReactNode =>
    items.length > 0 && (
      <div className={`banner ${cls}`}>
        <strong>{title}</strong>
        <ul className="b10-list">
          {items.map((it, i) => (
            <li key={i}>{preflightIssueText(it)}</li>
          ))}
        </ul>
      </div>
    );
  return (
    <div className="panel">
      <div className="panel-head">
        <span className="title">启动前检查（rev {rev}）</span>
        <span className="spacer" />
        <Button size="sm" disabled={loading} onClick={reload}>
          {loading ? "检查中..." : "重新检查"}
        </Button>
      </div>
      <div className="panel-body sd-stack">
        {error && (
          <div className="banner banner-danger">
            <SymbolText>{error}</SymbolText>
          </div>
        )}
        {data && !error && (
          <>
            {issues("启动前必须处理：", data.blockers, "banner-danger")}
            {issues("可以启动，但请留意：", data.warnings, "banner-warn")}
            {data.blockers.length + data.warnings.length === 0 && <div className="muted">没有发现会阻止启动的问题。</div>}
          </>
        )}
      </div>
    </div>
  );
}

export function OverviewTab({ s }: StrategyTabContext): ReactNode {
  const status = strategyRowStatus(s);
  const canStart = s.kind === "managed" && s.state === "ACTIVE" && strategyControls(s).start !== "hidden";
  const yesNo = (v: boolean): string => (v ? "是" : "否");
  const lastExit = [s.last_reason, s.last_exit_code !== null ? `退出码 ${s.last_exit_code}` : null];
  return (
    <>
      <PnlCards sid={s.sid} />
      <CoreParamsPanel s={s} />
      {canStart && <PreflightPanel s={s} />}
      <AccountHoldings s={s} />
      <div className="panel">
        <div className="panel-body flush">
          <KvTable
            groups={[
              {
                id: "run",
                title: "运行状态",
                rows: [
                  { k: "当前状态", v: status.label, title: "proc_state" },
                  { k: "进程号", v: s.pid ?? "-", title: "pid" },
                  { k: "运行 ID", v: s.run_id ?? "-", title: "run_id" },
                  { k: "已连接网关", v: yesNo(s.connected), title: "connected" },
                  { k: "已确认接管", v: yesNo(s.takeover_confirmed), title: "takeover_confirmed" },
                  { k: "风控暂停", v: yesNo(s.risk_paused), title: "risk_paused" },
                  { k: "最近一次变更或退出", v: lastExit.filter(Boolean).join(" · ") || "-", title: "last_reason" },
                  { k: "近 5 分钟崩溃次数", v: s.crash_count_5m, title: "crash_count_5m" },
                ],
              },
              {
                id: "rev",
                title: "配置版本",
                rows: [
                  { k: "最新版本", v: `rev ${s.current_rev}`, title: "current_rev" },
                  {
                    k: "生效版本",
                    v: `${s.effective_rev === null ? "-" : `rev ${s.effective_rev}`}${isPendingRestart(s) ? "（最新版本待重启生效）" : ""}`,
                    title: "effective_rev",
                  },
                  {
                    k: "可恢复版本",
                    v: s.restorable_rev === null ? "-" : `rev ${s.restorable_rev}`,
                    title: "restorable_rev",
                  },
                  { k: "随网关启动自动恢复", v: yesNo(s.auto_restore), title: "auto_restore" },
                ],
              },
              {
                id: "own",
                title: "归属",
                rows: [
                  { k: "账户", v: s.allowed_accounts.join("、") || "-", title: "allowed_accounts" },
                  { k: "允许下单", v: yesNo(s.can_trade), title: "can_trade" },
                  { k: "运行模式", v: findSelectOption(STRATEGY_MODE_OPTIONS, s.mode ?? "")?.label ?? "-", title: "mode" },
                  { k: "托管方式", v: findSelectOption(STRATEGY_KIND_OPTIONS, s.kind ?? "")?.label ?? "-", title: "kind" },
                  { k: "策略代码", v: s.entry ?? "-", title: "entry" },
                ],
              },
            ]}
          />
        </div>
      </div>
    </>
  );
}
