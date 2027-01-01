/* 限额与凭证：只读展示，修改使用原有弹窗。 */

import type { ReactNode } from "react";

import { strategiesApi } from "../../../api/strategies";
import { fmtE4 } from "../../../lib/format";
import { Button } from "../../../ui/Button";
import { KvTable } from "../../../ui/KvTable";
import { SymbolText } from "../../../ui/SymbolLabel";
import { useStrategies } from "../strategiesContext";

import type { StrategyTabContext } from "./tabs";
import { useResource } from "./useResource";

const CREDENTIAL_STATE: Readonly<Record<string, string>> = { ACTIVE: "有效", REVOKED: "已吊销" };

export function LimitsTab({ s }: StrategyTabContext): ReactNode {
  const { safeMode, openLimits, openCredential } = useStrategies();
  const { data, error } = useResource(
    (signal) => strategiesApi.getConfig(s.sid, signal),
    [s.limits_version, s.auto_restore_version].join("|"),
  );
  const editable = !safeMode && s.state !== "ARCHIVED";
  const limits = data?.limits;
  const count = (v: number | null): string => (v === null ? "不限" : String(v));
  return (
    <>
      <div className="panel">
        <div className="panel-head">
          <span className="title">风控限额与自动恢复</span>
          <span className="spacer" />
          <Button size="sm" disabled={!editable} onClick={() => openLimits(s)}>
            修改
          </Button>
        </div>
        <div className="panel-body flush">
          {error && (
            <div className="banner banner-danger">
              <SymbolText>{error}</SymbolText>
            </div>
          )}
          {limits ? (
            <KvTable
              rows={[
                {
                  k: "单日最大买入金额",
                  v: limits.max_daily_buy_notional_e4 === null ? "不限" : `${fmtE4(limits.max_daily_buy_notional_e4)} 元`,
                  title: "max_daily_buy_notional_e4",
                },
                { k: "最大未完成挂单数", v: count(limits.max_open_orders), title: "max_open_orders" },
                { k: "连续废单熔断阈值", v: count(limits.max_consecutive_rejects), title: "max_consecutive_rejects" },
                { k: "随网关启动自动恢复", v: s.auto_restore ? "是" : "否", title: "auto_restore" },
              ]}
            />
          ) : (
            !error && <div className="muted sd-pad">正在加载限额...</div>
          )}
        </div>
      </div>
      <div className="panel">
        <div className="panel-head">
          <span className="title">接入口令</span>
          <span className="spacer" />
          {s.kind !== "managed" && (
            <Button size="sm" disabled={!editable} onClick={() => openCredential(s)}>
              {s.credential_version === null ? "签发口令" : "更换口令"}
            </Button>
          )}
        </div>
        <div className="panel-body flush">
          {s.kind === "managed" ? (
            <div className="muted sd-pad">托管策略的口令由网关在每次启动时自动生成，无需管理。</div>
          ) : (
            <KvTable
              rows={[
                {
                  k: "状态",
                  v: s.credential_state === null ? "未签发" : (CREDENTIAL_STATE[s.credential_state] ?? s.credential_state),
                  title: "credential_state",
                },
                { k: "版本", v: s.credential_version === null ? "-" : `v${s.credential_version}`, title: "credential_version" },
              ]}
            />
          )}
        </div>
      </div>
    </>
  );
}
