/* 配置与版本：只读配置 + 历史差异与回滚。编辑使用原有弹窗。 */

import { useState, type ReactNode } from "react";

import { strategiesApi, type StrategyEntrySchema } from "../../../api/strategies";
import { KvTable, type KvRow } from "../../../ui/KvTable";
import { Segmented } from "../../../ui/Segmented";
import {
  DUPLICATE_SESSION_OPTIONS,
  findSelectOption,
  ON_START_ORDERS_OPTIONS,
  resolveParamsProperties,
  STOP_ORDERS_OPTIONS,
  STRATEGY_KIND_OPTIONS,
  STRATEGY_MODE_OPTIONS,
  type StrategySelectOption,
} from "../helpers";
import { RevisionsPanel } from "../RevisionsPanel";
import { useStrategies } from "../strategiesContext";

import type { StrategyTabContext } from "./tabs";
import { useResource } from "./useResource";

/** 已知字段的名称与选项；没列出的字段按原名显示，不会漏掉。 */
const FIELDS: Readonly<Record<string, { label: string; options?: readonly StrategySelectOption[] }>> = {
  kind: { label: "托管方式", options: STRATEGY_KIND_OPTIONS },
  mode: { label: "运行模式", options: STRATEGY_MODE_OPTIONS },
  entry: { label: "策略代码" },
  allowed_accounts: { label: "授权账户" },
  can_trade: { label: "允许下单交易" },
  cancel_on_disconnect: { label: "断线自动撤单" },
  disconnect_grace_ms: { label: "断线宽限（毫秒）" },
  takeover_required: { label: "启动前需接管确认" },
  duplicate_session: { label: "重复连接处理", options: DUPLICATE_SESSION_OPTIONS },
  stop_orders: { label: "停止时未成交挂单", options: STOP_ORDERS_OPTIONS },
  on_start_orders: { label: "启动时遗留挂单", options: ON_START_ORDERS_OPTIONS },
  env_passthrough: { label: "透传环境变量" },
  allowed_ips: { label: "允许的来源 IP" },
};

function valueText(v: unknown): string {
  if (v === null || v === undefined || v === "") return "-";
  if (typeof v === "boolean") return v ? "是" : "否";
  if (Array.isArray(v) && v.every((x) => typeof x !== "object" || x === null)) return v.join("、") || "-";
  return typeof v === "object" ? JSON.stringify(v) : String(v);
}

function configRows(config: Record<string, unknown>): KvRow[] {
  return Object.entries(config)
    .filter(([k]) => k !== "params" && k !== "schema")
    .map(([k, v]) => ({
      k: FIELDS[k]?.label ?? k,
      v: (FIELDS[k]?.options && findSelectOption(FIELDS[k].options, String(v))?.label) || valueText(v),
      title: k,
    }));
}

function paramRows(config: Record<string, unknown>, entry: StrategyEntrySchema | undefined): KvRow[] {
  const params = config.params;
  if (!params || typeof params !== "object") return [];
  const props = resolveParamsProperties(entry?.params_schema);
  return Object.entries(params).map(([k, v]) => ({ k: props[k]?.title ?? k, v: valueText(v), title: k }));
}

export function ConfigTab({ s }: StrategyTabContext): ReactNode {
  const { entries, safeMode, refresh } = useStrategies();
  const [which, setWhich] = useState<"current" | "effective">("current");
  const version = [s.current_rev, s.effective_rev, s.restorable_rev].join("|");
  const detail = useResource((signal) => strategiesApi.getConfig(s.sid, signal), version);
  const history = useResource((signal) => strategiesApi.revisions(s.sid, signal), version);

  const d = detail.data;
  const differs = d !== null && d.effective_config !== null && d.effective_rev !== d.current_rev;
  const showEffective = differs && which === "effective";
  const config = showEffective ? d.effective_config : d?.current_config;
  const params = config ? paramRows(config, entries.entries.find((e) => e.entry === config.entry)) : [];

  return (
    <>
      <div className="panel">
        <div className="panel-head">
          <span className="title">当前配置{d && ` · rev ${showEffective ? d.effective_rev : d.current_rev}`}</span>
          {differs && (
            <Segmented
              options={[
                { value: "current" as const, label: `最新 rev ${d.current_rev}` },
                { value: "effective" as const, label: `生效 rev ${d.effective_rev}` },
              ]}
              value={which}
              onChange={setWhich}
            />
          )}
        </div>
        <div className="panel-body flush">
          {detail.error && <div className="banner banner-danger">{detail.error}</div>}
          {config ? (
            <KvTable
              groups={[
                { id: "params", title: "策略参数", rows: params.length > 0 ? params : [{ k: "没有参数", v: "" }] },
                { id: "run", title: "运行设置", rows: configRows(config) },
              ]}
            />
          ) : (
            !detail.error && <div className="muted sd-pad">{detail.loading ? "正在加载配置..." : "没有配置内容"}</div>
          )}
        </div>
      </div>
      <div className="panel">
        <div className="panel-head">
          <span className="title">历史版本与差异</span>
        </div>
        <div className="panel-body sd-stack">
          {history.error && <div className="banner banner-danger">{history.error}</div>}
          {history.data ? (
            <RevisionsPanel
              data={history.data}
              readOnly={safeMode || s.state === "ARCHIVED"}
              onDone={refresh}
            />
          ) : (
            !history.error && <div className="muted">正在加载历史版本...</div>
          )}
        </div>
      </div>
    </>
  );
}
