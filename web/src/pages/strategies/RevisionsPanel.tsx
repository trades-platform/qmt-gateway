/* 历史版本列表：每版的差异，以及回滚（影响持仓或委托时要求确认）。 */

import { useState, type ReactNode } from "react";

import {
  newRequestId,
  strategiesApi,
  type ConfigConfirmRequired,
  type StrategyRevisionsResp,
} from "../../api/strategies";
import { Button } from "../../ui/Button";
import { SymbolsMentioned, SymbolText } from "../../ui/SymbolLabel";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import { ConfirmImpact } from "./ConfirmImpact";
import { confirmRequiredFrom, formatStrategyError } from "./helpers";

export function RevisionsPanel({
  data,
  readOnly,
  onDone,
}: {
  data: StrategyRevisionsResp;
  readOnly: boolean;
  onDone: () => void;
}): ReactNode {
  const [busyRev, setBusyRev] = useState<number | null>(null);
  const [error, setError] = useState<string | null>(null);
  // 服务端要求确认的回滚；没有影响的回滚不需要确认
  const [pending, setPending] = useState<{ rev: number; impact: ConfigConfirmRequired } | null>(null);
  const [confirmSid, setConfirmSid] = useState("");

  async function handleRollback(fromRev: number): Promise<void> {
    setBusyRev(fromRev);
    setError(null);
    try {
      await strategiesApi.rollback(data.sid, {
        from_rev: fromRev,
        expected_config_rev: data.current_rev,
        confirm_sid: pending?.rev === fromRev ? confirmSid.trim() || null : null,
        request_id: newRequestId("strat-rb"),
        actor: "web:operator",
        note: `rollback to rev ${fromRev}`,
      });
      toast(`已基于 rev ${fromRev} 创建新版本 rev ${data.current_rev + 1}`, "ok");
      setPending(null);
      onDone();
    } catch (err) {
      const impact = confirmRequiredFrom(err);
      if (impact) {
        if (pending?.rev !== fromRev) setConfirmSid("");
        setPending({ rev: fromRev, impact });
      } else {
        setPending(null);
        setError(formatStrategyError(err));
      }
    } finally {
      setBusyRev(null);
    }
  }

  return (
    <>
      {error && (
        <div className="banner banner-danger">
          <SymbolText>{error}</SymbolText>
        </div>
      )}
      {data.revisions.map((r) => (
        <div key={r.rev} className="b10-rev-card">
          <div className="b10-rev-head">
            <strong className="mono">rev #{r.rev}</strong>
            <Tag>{r.kind}</Tag>
            {r.rev === data.current_rev && <Tag tone="accent">current</Tag>}
            {r.rev === data.effective_rev && <Tag tone="ok">effective</Tag>}
            {r.rev === data.restorable_rev && <Tag tone="ok">restorable</Tag>}
            <span className="muted">
              {r.actor ?? "-"} · {r.note ?? ""}
            </span>
            <span className="spacer" />
            {!readOnly && r.rev !== data.current_rev && pending?.rev !== r.rev && (
              <Button size="sm" disabled={busyRev !== null} onClick={() => void handleRollback(r.rev)}>
                {busyRev === r.rev ? "回滚中..." : `回滚到此版本(新建 rev ${data.current_rev + 1})`}
              </Button>
            )}
          </div>
          {!readOnly && pending?.rev === r.rev && (
            <div className="b10-section">
              <ConfirmImpact sid={data.sid} impact={pending.impact} value={confirmSid} onChange={setConfirmSid} />
              <div className="b10-actions">
                <Button
                  size="sm"
                  variant="danger"
                  disabled={busyRev !== null || confirmSid.trim() !== data.sid}
                  onClick={() => void handleRollback(r.rev)}
                >
                  确认回滚到 rev {r.rev}
                </Button>
                <Button size="sm" disabled={busyRev !== null} onClick={() => setPending(null)}>
                  取消
                </Button>
              </div>
            </div>
          )}
          {Object.keys(r.diff).length > 0 && (
            <>
              <SymbolsMentioned text={JSON.stringify(r.diff)} />
              <pre className="b10-diff mono">{JSON.stringify(r.diff, null, 2)}</pre>
            </>
          )}
        </div>
      ))}
    </>
  );
}
