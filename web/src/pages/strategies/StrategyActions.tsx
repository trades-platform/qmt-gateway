/* 单个策略的启停按钮，列表行与详情页顶栏共用同一套可用规则。 */

import type { ReactNode } from "react";

import type { StrategySummaryView } from "../../api/strategies";
import { Button } from "../../ui/Button";

import { runnerDisabledText, strategyControls } from "./helpers";
import { useStrategies } from "./strategiesContext";

export function StrategyRunActions({
  s,
  showRestart = false,
}: {
  s: StrategySummaryView;
  showRestart?: boolean;
}): ReactNode {
  const { data, safeMode, busySid, openConfirm, cancelApply, resume } = useStrategies();
  const runnerOff = runnerDisabledText(data) !== null;
  const controls = strategyControls(s);
  const locked = safeMode || busySid === s.sid;
  const archived = s.state === "ARCHIVED";
  const managed = s.kind === "managed";
  return (
    <>
      {managed && !archived && controls.start !== "hidden" && (
        <Button
          size="sm"
          variant="primary"
          disabled={locked || runnerOff || controls.start === "disabled"}
          onClick={() => openConfirm(s, "start")}
        >
          启动
        </Button>
      )}
      {managed && !archived && controls.stop !== "hidden" && (
        <Button
          size="sm"
          variant="danger"
          disabled={locked || controls.stop === "disabled"}
          onClick={() => openConfirm(s, "stop")}
        >
          {controls.stop === "disabled" ? "停止中..." : "停止"}
        </Button>
      )}
      {showRestart && managed && !archived && controls.restart !== "hidden" && (
        <Button
          size="sm"
          disabled={locked || runnerOff || controls.restart === "disabled"}
          onClick={() => openConfirm(s, "restart")}
        >
          重启
        </Button>
      )}
      {!managed && !archived && (
        <Button size="sm" variant="primary" disabled={locked} onClick={() => openConfirm(s, "apply")}>
          应用 rev {s.current_rev}
        </Button>
      )}
      {s.action === "switch_wait" && (
        <Button size="sm" disabled={locked} onClick={() => cancelApply(s)}>
          取消切换
        </Button>
      )}
      {!archived && s.risk_paused && (
        <Button size="sm" disabled={locked} onClick={() => resume(s)}>
          恢复风控
        </Button>
      )}
    </>
  );
}
