import { useCallback, useMemo, useState, type ReactNode } from "react";

import type { AlertView, HealthView } from "../api/types";
import {
  alertCountLabel,
  alertKeys,
  alertPanelReduce,
  alertTone,
  effectiveSeen,
  fmtAlertTime,
  headlineAlert,
  parseSeen,
  seenStorageKey,
  unseenAlerts,
  worstTone,
  type AlertTone,
} from "../lib/alerts";
import { useAnnotate } from "../lib/symbolNames";
import { Dot } from "../ui/Dot";
import { Popover } from "../ui/Popover";
import { SymbolLabel, SymbolText } from "../ui/SymbolLabel";
import { Tag } from "../ui/Tag";

function readSeen(key: string): number | null {
  try {
    return parseSeen(localStorage.getItem(key));
  } catch {
    return null;
  }
}

function writeSeen(key: string, us: number): void {
  try {
    localStorage.setItem(key, String(us));
  } catch {
    /* 存储不可用：仅本会话有效 */
  }
}

function AlertRow({ a, isNew }: { a: AlertView; isNew: boolean }): ReactNode {
  const tone = alertTone(a.level);
  const rawAgent = a.data?.["agent_id"];
  const agentId = typeof rawAgent === "string" ? rawAgent : null;
  const symbol = a.data?.["symbol"];
  return (
    <div className={`alert-row${isNew ? " new" : ""}`}>
      <div className="alert-row-head">
        <Dot tone={tone} />
        <Tag tone={tone === "muted" ? "default" : tone}>{a.level}</Tag>
        <span className="alert-code" title={a.code}>
          {a.code}
        </span>
        {agentId !== null && (
          <span className="alert-agent muted" title={agentId}>
            · {agentId}
          </span>
        )}
        <span className="alert-spacer" />
        <span className="alert-time">{fmtAlertTime(a.ts_us)}</span>
      </div>
      <div className="alert-msg">
        <SymbolText>{a.msg}</SymbolText>
        {typeof symbol === "string" && symbol !== "" && !a.msg.includes(symbol) && (
          <>
            {" "}
            <SymbolLabel symbol={symbol} />
          </>
        )}
      </div>
    </div>
  );
}

/**
 * TopBar 告警中心：未读（本地已读水位之后）按最严重等级着色，点击展开最近 20 条（新→旧）。
 * 水位按 db_uuid 隔离；超前于 server_us 的水位视为失效（自愈）。
 */
function AlertCenter({
  alerts,
  dbUuid,
  serverUs,
}: {
  alerts: AlertView[];
  dbUuid: string;
  serverUs: number;
}): ReactNode {
  const seenKey = seenStorageKey(dbUuid);
  const [open, setOpen] = useState(false);
  const [storedSeen, setStoredSeen] = useState<number | null>(() => readSeen(seenKey));
  const [openBaseline, setOpenBaseline] = useState<number | null>(null);
  const seenUs = effectiveSeen(storedSeen, serverUs);
  const unseen = useMemo(() => unseenAlerts(alerts, seenUs), [alerts, seenUs]);
  const keys = useMemo(() => alertKeys(alerts), [alerts]);
  const hasNew = unseen.length > 0;
  const head = headlineAlert(hasNew ? unseen : alerts);
  const tone: AlertTone = hasNew ? worstTone(unseen) : "muted";
  const headText = head ? `${head.level} ${head.code}: ${head.msg}` : "";
  const annotate = useAnnotate([headText]);

  const dispatch = useCallback(
    (action: "toggle" | "close"): void => {
      const next = alertPanelReduce({ open, seenUs, openBaseline }, action, alerts);
      setOpen(next.open);
      setOpenBaseline(next.openBaseline);
      if (next.seenUs !== null && next.seenUs !== seenUs) {
        setStoredSeen(next.seenUs);
        writeSeen(seenKey, next.seenUs);
      }
    },
    [open, seenUs, openBaseline, alerts, seenKey],
  );
  const toggle = useCallback(() => dispatch("toggle"), [dispatch]);
  const close = useCallback(() => dispatch("close"), [dispatch]);

  return (
    <span className="popover-wrap">
      <button
        type="button"
        className={`alert-trigger alert-trigger-${tone}`}
        onClick={toggle}
        aria-haspopup="dialog"
        aria-expanded={open}
        title={annotate(headText) || undefined}
      >
        <Dot tone={tone} />
        <span className="num">告警 {alertCountLabel(hasNew ? unseen.length : alerts.length)}</span>
        {hasNew && head && <span className="alert-trigger-code">{head.code}</span>}
      </button>
      <Popover open={open} onClose={close} ariaLabel="最近告警">
        <div className="alert-pop">
          <div className="alert-pop-head">
            <span>最近告警</span>
            <span className="muted">新→旧 · 最多 20 条</span>
          </div>
          <div className="alert-list">
            {alerts.map((a, i) => (
              <AlertRow
                key={keys[i]}
                a={a}
                isNew={openBaseline === null || a.ts_us > openBaseline}
              />
            ))}
          </div>
        </div>
      </Popover>
    </span>
  );
}

/** TopBar 左侧：节点健康（色点+文字双编码）、Agents x/y、未知单琥珀计数、告警中心。 */
export function HealthBadge({ health }: { health: HealthView | null }): ReactNode {
  if (!health) {
    return (
      <div className="health-badge">
        <span className="status-inline">
          <Dot tone="muted" />
          <span>连接中…</span>
        </span>
      </div>
    );
  }
  const safe = health.safe_mode;
  return (
    <div className="health-badge">
      <span className="node" title={`db_uuid=${health.db_uuid}`}>
        node {health.node_id}
      </span>
      <span className="status-inline" title={health.safe_mode_reason ?? undefined}>
        <Dot tone={safe ? "warn" : "ok"} />
        <span>{safe ? "SAFE_MODE" : "正常"}</span>
      </span>
      <span className="num">
        Agents {health.agents_connected}/{health.agents_total}
      </span>
      {health.unknown_orders > 0 && (
        <span className="status-inline" title="下单结果不明的委托：柜台可能已收到，请核对">
          <Dot tone="warn" />
          <span className="num">未知单 {health.unknown_orders}</span>
        </span>
      )}
      {health.recent_alerts.length > 0 && (
        <AlertCenter
          key={health.db_uuid}
          alerts={health.recent_alerts}
          dbUuid={health.db_uuid}
          serverUs={health.server_us}
        />
      )}
    </div>
  );
}
