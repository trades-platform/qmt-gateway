/* 恢复锁核对清单与解锁页面（§5.3, R3 rule ①, B10）。 */

import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from "react";

import { restoreApi, type RestoreStatusResp } from "../../api/restore";
import { useShell } from "../../shell/context";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { SymbolLabel, SymbolsMentioned, SymbolText } from "../../ui/SymbolLabel";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import { formatStrategyError } from "../strategies/helpers";

export function computeRestoreBlockers(status: RestoreStatusResp | null): string[] {
  if (!status || !status.restore_pending) return [];
  const out: string[] = [];
  if (status.batch_mismatch) out.push(`批次校验失败：${status.batch_mismatch_reason ?? "RESTORE_BATCH_MISMATCH"}`);
  if (!status.self_audit_ok) out.push(`分账 5 项自检失败：${status.self_audit_errors.join("; ")}`);
  if (status.unreconciled_accounts.length > 0) {
    out.push(`待完成启动后全量对账账户：${status.unreconciled_accounts.join(", ")}`);
  }
  if (status.unresolved_orphans_count > 0) {
    out.push(`存在 ${status.unresolved_orphans_count} 笔未决 ORPHAN 成交`);
  }
  if (status.open_items_count > 0) out.push(`仍有 ${status.open_items_count} 项恢复待办未处理`);
  if (status.open_intents_count > 0) out.push(`仍有 ${status.open_intents_count} 笔未决下单意图 (intent_checks)`);
  return out;
}

export interface RestoreViewProps {
  status: RestoreStatusResp | null;
  safeMode: boolean;
  loading: boolean;
  busyId: string | null;
  error: string | null;
  reissuedSecret: { sid: string; version: number; secret: string } | null;
  onDismissSecret: () => void;
  onRefresh: () => void;
  onResolveItem: (itemId: string, action: string) => void;
  onResolveIntent: (sid: string, cid: string, state: "NOT_SENT" | "ACCOUNTED") => void;
  onAckOrphan?: (accountId: string, brokerTradeId: string, resolution: "EXTERNAL" | "ADJUSTED", note: string) => void;
  onUnlock: (confirmPhrase: string, operator: string) => void;
}

export function RestoreView({
  status,
  safeMode,
  loading,
  busyId,
  error,
  reissuedSecret,
  onDismissSecret,
  onRefresh,
  onResolveItem,
  onResolveIntent,
  onAckOrphan,
  onUnlock,
}: RestoreViewProps): ReactNode {
  const [confirmPhrase, setConfirmPhrase] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [orphanNote, setOrphanNote] = useState("verified_and_acknowledged");
  const blockers = computeRestoreBlockers(status);
  const unlockEnabled =
    Boolean(status?.can_unlock) &&
    !safeMode &&
    busyId === null &&
    confirmPhrase === "RESTORE-OK" &&
    operator.trim().length > 0;

  function handleUnlockSubmit(e: FormEvent): void {
    e.preventDefault();
    if (!unlockEnabled) return;
    onUnlock(confirmPhrase, operator.trim());
  }

  return (
    <div className="b10-page">
      <div className="b10-toolbar">
        <h2 className="b10-title">备份恢复核对清单</h2>
        {status?.restore_pending ? (
          <Tag tone="danger">恢复锁生效中 · batch={status.batch_id}</Tag>
        ) : (
          <Tag tone="ok">正常模式（无恢复锁）</Tag>
        )}
        <span className="spacer" />
        <Button size="sm" onClick={onRefresh} disabled={loading}>
          {loading ? <Spinner /> : "刷新"}
        </Button>
      </div>

      {error && (
        <div className="banner banner-danger">
          <SymbolText>{error}</SymbolText>
        </div>
      )}

      {reissuedSecret && (
        <div className="banner banner-warn">
          <strong>
            口令已重签发（{reissuedSecret.sid} v{reissuedSecret.version}）— 仅此一次显示！
          </strong>
          <div className="b10-secret-box mono">{reissuedSecret.secret}</div>
          <Button size="sm" onClick={onDismissSecret}>
            已妥善保存，隐藏口令
          </Button>
        </div>
      )}

      {status && !status.restore_pending && (
        <div className="banner banner-ok">
          当前数据库未携带恢复锁（<code className="mono">meta.restore_pending</code> 为空），无需执行恢复核对流程。
        </div>
      )}

      {status && status.restore_pending && (
        <>
          {/* 目标 GLOBAL 状态预览（R3 签核定稿 ①） */}
          <div className="panel">
            <div className="panel-head">
              <span className="title">GLOBAL 开关预览（R3 规则 ①）</span>
            </div>
            <div className="panel-body b10-grid-2 mono">
              <div>
                <div className="muted">当前数据库实际 GLOBAL 状态（恢复期间始终保持暂停）</div>
                <Tag tone="danger">
                  paused={String(status.actual_global_paused)} ({status.actual_global_reason ?? "-"})
                </Tag>
              </div>
              <div>
                <div className="muted">解锁后将应用的最终目标 GLOBAL 状态（随 REDO 更新）</div>
                <Tag tone={status.restore_target_global?.paused ? "danger" : "ok"}>
                  {status.restore_target_global?.paused
                    ? `保持暂停 (${status.restore_target_global.reason ?? "paused"})`
                    : "恢复交易 (paused=false)"}
                </Tag>
              </div>
            </div>
          </div>

          {/* 门控检查项汇总 */}
          <div className="panel">
            <div className="panel-head">
              <span className="title">解锁前核对门控</span>
              <span className="spacer" />
              <Tag tone={status.can_unlock ? "ok" : "warn"}>{status.can_unlock ? "全部通过" : `阻塞 ${blockers.length} 项`}</Tag>
            </div>
            <div className="panel-body">
              <div className="b10-check-row">
                <Tag tone={status.unreconciled_accounts.length === 0 ? "ok" : "danger"}>
                  全账户对账：{status.unreconciled_accounts.length === 0 ? "已完成" : `未完成(${status.unreconciled_accounts.join(",")})`}
                </Tag>
                <Tag tone={status.unresolved_orphans_count === 0 ? "ok" : "danger"}>
                  ORPHAN 成交：{status.unresolved_orphans_count}
                </Tag>
                <Tag tone={status.self_audit_ok ? "ok" : "danger"}>
                  分账 5 项自检：{status.self_audit_ok ? "通过" : "失败"}
                </Tag>
                <Tag tone={status.open_items_count === 0 ? "ok" : "warn"}>未处理待办：{status.open_items_count}</Tag>
                <Tag tone={status.open_intents_count === 0 ? "ok" : "warn"}>未决意图：{status.open_intents_count}</Tag>
              </div>
              {blockers.length > 0 && (
                <ul className="b10-list b10-blocker-list">
                  {blockers.map((b, i) => (
                    <li key={i}>{b}</li>
                  ))}
                </ul>
              )}
            </div>
          </div>

          {/* restore_items 表格 */}
          <div className="panel">
            <div className="panel-head">
              <span className="title">恢复待办清单 ({status.items.length})</span>
            </div>
            <div className="panel-body">
              <table className="b10-table">
                <thead>
                  <tr>
                    <th>#</th>
                    <th>类别</th>
                    <th>项标识</th>
                    <th>详情</th>
                    <th>状态</th>
                    <th>操作</th>
                  </tr>
                </thead>
                <tbody>
                  {status.items.map((it) => {
                    const isOpen = it.state === "OPEN";
                    const disabled = !isOpen || safeMode || busyId !== null;
                    return (
                      <tr key={it.id}>
                        <td className="mono">{it.ord}</td>
                        <td>
                          <Tag>{it.kind}</Tag>
                        </td>
                        <td className="mono">{it.item_key}</td>
                        <td className="mono">
                          <SymbolsMentioned text={JSON.stringify(it.detail)} />
                          {JSON.stringify(it.detail)}
                        </td>
                        <td>
                          <Tag tone={isOpen ? "warn" : "ok"}>{it.state}</Tag>
                        </td>
                        <td>
                          {isOpen ? (
                            <div className="b10-actions">
                              {it.kind === "OP" && (
                                <>
                                  <Button size="sm" variant="primary" disabled={disabled} onClick={() => onResolveItem(it.id, "REDO")}>
                                    REDO
                                  </Button>
                                  <Button size="sm" disabled={disabled} onClick={() => onResolveItem(it.id, "SKIP")}>
                                    SKIP
                                  </Button>
                                </>
                              )}
                              {it.kind === "PARTICIPANT" && (
                                <>
                                  <Button size="sm" variant="primary" disabled={disabled} onClick={() => onResolveItem(it.id, "CONFIRM")}>
                                    确认
                                  </Button>
                                  <Button size="sm" disabled={disabled} onClick={() => onResolveItem(it.id, "DEFERRED")}>
                                    延后(暂停)
                                  </Button>
                                  <Button size="sm" disabled={disabled} onClick={() => onResolveItem(it.id, "NA")}>
                                    NA
                                  </Button>
                                </>
                              )}
                              {it.kind === "CREDENTIAL" && (
                                <>
                                  <Button size="sm" variant="primary" disabled={disabled} onClick={() => onResolveItem(it.id, "REISSUE")}>
                                    REISSUE
                                  </Button>
                                  <Button size="sm" disabled={disabled} onClick={() => onResolveItem(it.id, "DEFERRED")}>
                                    延后(暂停)
                                  </Button>
                                </>
                              )}
                            </div>
                          ) : (
                            <span className="muted">{it.actor ?? "-"}</span>
                          )}
                        </td>
                      </tr>
                    );
                  })}
                  {status.items.length === 0 && (
                    <tr>
                      <td colSpan={6} className="muted">
                        无待办项
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          </div>

          {/* intent_checks 表格 */}
          {status.intents.length > 0 && (
            <div className="panel">
              <div className="panel-head">
                <span className="title">未决下单意图 intent_checks ({status.intents.length})</span>
              </div>
              <div className="panel-body">
                <table className="b10-table">
                  <thead>
                    <tr>
                      <th>策略 / client_order_id</th>
                      <th>账户 / 标的 / 方向</th>
                      <th>数量</th>
                      <th>状态</th>
                      <th>操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {status.intents.map((ic) => (
                      <tr key={`${ic.strategy_id}:${ic.client_order_id}`}>
                        <td className="mono">
                          {ic.strategy_id} / {ic.client_order_id}
                        </td>
                        <td className="mono">
                          {ic.account_id} · <SymbolLabel symbol={ic.symbol} /> · {ic.side}
                        </td>
                        <td className="mono">{ic.qty}</td>
                        <td>
                          <Tag tone={ic.state === "OPEN" ? "warn" : "ok"}>{ic.state}</Tag>
                        </td>
                        <td>
                          {ic.state === "OPEN" && (
                            <div className="b10-actions">
                              <Button
                                size="sm"
                                disabled={safeMode || busyId !== null}
                                onClick={() => onResolveIntent(ic.strategy_id, ic.client_order_id, "NOT_SENT")}
                              >
                                NOT_SENT
                              </Button>
                              <Button
                                size="sm"
                                variant="primary"
                                disabled={safeMode || busyId !== null}
                                onClick={() => onResolveIntent(ic.strategy_id, ic.client_order_id, "ACCOUNTED")}
                              >
                                ACCOUNTED
                              </Button>
                            </div>
                          )}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {/* B9 R2 N4: 未决 ORPHAN 成交清单（支持在线审计确认） */}
          {(status.orphans?.length ?? 0) > 0 && (
            <div className="panel">
              <div className="panel-head">
                <span className="title">未决 ORPHAN 成交 ({status.orphans!.length})</span>
                <span className="spacer" />
                <input
                  type="text"
                  aria-label="ORPHAN 确认备注"
                  placeholder="确认依据/ADJUST 备注"
                  value={orphanNote}
                  onChange={(e) => setOrphanNote(e.target.value)}
                />
              </div>
              <div className="panel-body">
                <table className="b10-table">
                  <thead>
                    <tr>
                      <th>交易日</th>
                      <th>账户 / 成交号</th>
                      <th>标的 / 方向 / 数量</th>
                      <th>操作</th>
                    </tr>
                  </thead>
                  <tbody>
                    {status.orphans!.map((o) => (
                      <tr key={`${o.account_id}:${o.broker_trade_id}`}>
                        <td className="mono">{o.trading_day}</td>
                        <td className="mono">
                          {o.account_id} / {o.broker_trade_id}
                        </td>
                        <td className="mono">
                          <SymbolLabel symbol={o.symbol} /> · {o.side} · {o.qty}
                        </td>
                        <td>
                          <div className="b10-actions">
                            <Button
                              size="sm"
                              disabled={safeMode || busyId !== null || !orphanNote.trim()}
                              onClick={() => onAckOrphan?.(o.account_id, o.broker_trade_id, "EXTERNAL", orphanNote.trim())}
                            >
                              标记 EXTERNAL
                            </Button>
                            <Button
                              size="sm"
                              variant="primary"
                              disabled={safeMode || busyId !== null || !orphanNote.trim()}
                              onClick={() => onAckOrphan?.(o.account_id, o.broker_trade_id, "ADJUSTED", orphanNote.trim())}
                            >
                              已 ADJUST 确认
                            </Button>
                          </div>
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            </div>
          )}

          {/* 解锁区 */}
          <form className="panel" onSubmit={handleUnlockSubmit}>
            <div className="panel-head">
              <span className="title">解除恢复锁 (RESTORE-OK)</span>
            </div>
            <div className="panel-body b10-unlock-row">
              <label className="b10-field">
                <span>操作人</span>
                <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} />
              </label>
              <label className="b10-field">
                <span>
                  确认词（请输入 <code className="mono">RESTORE-OK</code>）
                </span>
                <input
                  type="text"
                  placeholder="RESTORE-OK"
                  value={confirmPhrase}
                  onChange={(e) => setConfirmPhrase(e.target.value)}
                />
              </label>
              <Button type="submit" variant="danger" disabled={!unlockEnabled}>
                解除恢复锁
              </Button>
            </div>
          </form>
        </>
      )}
    </div>
  );
}

export function RestorePage(): ReactNode {
  const { health } = useShell();
  const safeMode = Boolean(health?.safe_mode);
  const [status, setStatus] = useState<RestoreStatusResp | null>(null);
  const [loading, setLoading] = useState(false);
  const [busyId, setBusyId] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [reissuedSecret, setReissuedSecret] = useState<{ sid: string; version: number; secret: string } | null>(null);

  const refresh = useCallback(async () => {
    setLoading(true);
    setError(null);
    try {
      setStatus(await restoreApi.status());
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setLoading(false);
    }
  }, []);

  useEffect(() => {
    void refresh();
  }, [refresh]);

  async function handleResolveItem(itemId: string, action: string): Promise<void> {
    setBusyId(itemId);
    setError(null);
    try {
      const res = await restoreApi.resolveItem(itemId, {
        action,
        batch_id: status?.batch_id ?? null,
        actor: "web:operator",
      });
      if (res.secret && res.credential_version !== undefined) {
        const sid = itemId.includes(":") ? itemId.split(":", 2)[1]! : itemId;
        setReissuedSecret({ sid, version: res.credential_version, secret: res.secret });
      }
      toast(`已处理 ${itemId} (${action})`, "ok");
      await refresh();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setBusyId(null);
    }
  }

  async function handleResolveIntent(sid: string, cid: string, state: "NOT_SENT" | "ACCOUNTED"): Promise<void> {
    setBusyId(`${sid}:${cid}`);
    setError(null);
    try {
      await restoreApi.resolveIntent(sid, cid, { state, actor: "web:operator" });
      toast(`已标记意图 ${cid} 为 ${state}`, "ok");
      await refresh();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setBusyId(null);
    }
  }

  async function handleUnlock(confirmPhrase: string, actor: string): Promise<void> {
    setBusyId("unlock");
    setError(null);
    try {
      const res = await restoreApi.unlock({
        confirm: confirmPhrase,
        batch_id: status?.batch_id ?? null,
        actor,
      });
      toast(
        res.global_paused
          ? `恢复锁已解除，GLOBAL 保持暂停 (${res.global_reason ?? ""})`
          : "恢复锁已解除，GLOBAL 已恢复交易",
        res.global_paused ? "warn" : "ok",
      );
      await refresh();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setBusyId(null);
    }
  }

  async function handleAckOrphan(
    accountId: string,
    brokerTradeId: string,
    resolution: "EXTERNAL" | "ADJUSTED",
    note: string,
  ): Promise<void> {
    setBusyId(`${accountId}:${brokerTradeId}`);
    setError(null);
    try {
      await restoreApi.acknowledgeOrphan(accountId, brokerTradeId, {
        resolution,
        note,
        actor: "web:operator",
      });
      toast(`已确认 ORPHAN 成交 ${brokerTradeId} (${resolution})`, "ok");
      await refresh();
    } catch (err) {
      setError(formatStrategyError(err));
    } finally {
      setBusyId(null);
    }
  }

  return (
    <RestoreView
      status={status}
      safeMode={safeMode}
      loading={loading}
      busyId={busyId}
      error={error}
      reissuedSecret={reissuedSecret}
      onDismissSecret={() => setReissuedSecret(null)}
      onRefresh={() => void refresh()}
      onResolveItem={(id, act) => void handleResolveItem(id, act)}
      onResolveIntent={(sid, cid, st) => void handleResolveIntent(sid, cid, st)}
      onAckOrphan={(acc, tid, res, note) => void handleAckOrphan(acc, tid, res, note)}
      onUnlock={(cf, op) => void handleUnlock(cf, op)}
    />
  );
}
