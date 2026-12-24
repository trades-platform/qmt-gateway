/* 两融共享分账三步启用向导与能力凭证编辑表（Batch E4 / SA-1, SA-3）。 */

import { useCallback, useEffect, useState, type FormEvent, type ReactNode } from "react";

import {
  allocationsApi,
  type CreditEvidenceClass,
  type CreditPreflightResp,
  type CreditPreflightSuggestedCap,
  type CreditTestModeView,
} from "../../api/allocations";
import { newRequestId, type FeeScheduleView } from "../../api/strategies";
import { Button } from "../../ui/Button";
import { Spinner } from "../../ui/Spinner";
import { Tag } from "../../ui/Tag";
import { toast } from "../../ui/Toast";

import { formatStrategyError } from "../strategies/helpers";
import {
  buildCreditCapsPayload,
  computeTestModeExpiresUs,
  CREDIT_CAP_META,
  CREDIT_ENABLE_ACK_BROKER,
  CREDIT_ENABLE_ACK_TEST,
  creditCapSourceLabel,
  creditFlowModeLabel,
  creditPreflightBlockerLabel,
  creditSnapshotReasonLabel,
  creditSnapshotStatusLabel,
  fmtE4OrPending,
  formatEpochUs,
  formatFeeScheduleOption,
  initCreditCapDrafts,
  yuanToE4,
  type CreditCapDraftRow,
} from "./helpers";

export interface CreditCapsEditorTableProps {
  drafts: Record<string, CreditCapDraftRow>;
  suggested?: Record<string, CreditPreflightSuggestedCap> | null;
  onChange: (field: string, patch: Partial<CreditCapDraftRow>) => void;
}

export function CreditCapsEditorTable({
  drafts,
  suggested,
  onChange,
}: CreditCapsEditorTableProps): ReactNode {
  const anyTest = Object.values(drafts).some((r) => r.valueStr.trim() !== "" && r.evidenceClass === "TEST");
  return (
    <>
      {anyTest ? (
        <div className="banner banner-danger">
          <strong>含测试凭证（TEST）— 受限测试模式：</strong>
          系统将强制施加最大融资额度上限、单笔委托上限与 ≤7 天有效期限制，到期后自动阻断并须补齐券商核验凭证。
        </div>
      ) : (
        <div className="b10-hint">
          <strong>声明为券商核验（生产模式）：</strong>
          当前全部能力凭证均为券商核验（BROKER），不启用测试模式限额与 7 天强制到期；建议定期复核能力凭证并留存实盘核验编号。
        </div>
      )}
      <div className="b10-table-scroll">
        <table className="b10-table b10-table-sticky">
          <thead>
            <tr>
              <th>门禁项</th>
              <th>能力名称</th>
              <th>取值</th>
              <th>凭证类型</th>
              <th>凭证编号（必填）</th>
              <th>到期日（可选）</th>
            </tr>
          </thead>
          <tbody>
            {CREDIT_CAP_META.map((meta) => {
              const row = drafts[meta.field] ?? {
                field: meta.field,
                valueStr: "",
                evidenceClass: "BROKER" as CreditEvidenceClass,
                evidenceKey: "",
                validUntilDate: "",
              };
              const sug = suggested?.[meta.field];
              return (
                <tr key={meta.field}>
                  <td className="mono">
                    <Tag tone={meta.requiredForS1 ? "warn" : "default"}>{meta.vc}</Tag>
                  </td>
                  <td>
                    <div>
                      <strong>{meta.label}</strong>
                      {sug && (
                        <>
                          {" "}
                          <Tag tone="default">{creditCapSourceLabel(sug.source)}</Tag>
                        </>
                      )}
                    </div>
                    <div className="b10-hint">{sug?.why || meta.hint}</div>
                  </td>
                  <td>
                    {meta.kind === "bool" ? (
                      <select
                        aria-label={`${meta.label} 取值`}
                        value={row.valueStr}
                        onChange={(e) => onChange(meta.field, { valueStr: e.target.value })}
                      >
                        <option value="true">是 (true)</option>
                        <option value="false">否 (false)</option>
                      </select>
                    ) : meta.kind === "select" && meta.options ? (
                      <select
                        aria-label={`${meta.label} 取值`}
                        value={row.valueStr}
                        onChange={(e) => onChange(meta.field, { valueStr: e.target.value })}
                      >
                        {meta.options.map((opt) => (
                          <option key={opt.value} value={opt.value}>
                            {opt.label}
                          </option>
                        ))}
                      </select>
                    ) : (
                      <input
                        type="text"
                        aria-label={`${meta.label} 取值`}
                        value={row.valueStr}
                        placeholder={meta.requiredForS1 ? "必填" : "可选"}
                        onChange={(e) => onChange(meta.field, { valueStr: e.target.value })}
                      />
                    )}
                  </td>
                  <td>
                    <select
                      aria-label={`${meta.label} 凭证类型`}
                      value={row.evidenceClass}
                      onChange={(e) =>
                        onChange(meta.field, { evidenceClass: e.target.value as CreditEvidenceClass })
                      }
                    >
                      <option value="BROKER">券商核验 (BROKER)</option>
                      <option value="TEST">测试凭证 (TEST)</option>
                    </select>
                  </td>
                  <td>
                    <input
                      type="text"
                      aria-label={`${meta.label} 凭证编号`}
                      value={row.evidenceKey}
                      placeholder="如 broker-20261224"
                      onChange={(e) => onChange(meta.field, { evidenceKey: e.target.value })}
                    />
                  </td>
                  <td>
                    <input
                      type="date"
                      aria-label={`${meta.label} 到期日`}
                      value={row.validUntilDate}
                      onChange={(e) => onChange(meta.field, { validUntilDate: e.target.value })}
                    />
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </>
  );
}

export interface CreditEnableWizardProps {
  accountId: string;
  feeSchedules: FeeScheduleView[];
  initialPreflight?: CreditPreflightResp | null;
  initialStep?: 1 | 2 | 3;
  initialDrafts?: Record<string, CreditCapDraftRow>;
  onClose: () => void;
  onDone: () => void;
}

export function CreditEnableWizard({
  accountId,
  feeSchedules,
  initialPreflight = null,
  initialStep = 1,
  initialDrafts,
  onClose,
  onDone,
}: CreditEnableWizardProps): ReactNode {
  const [step, setStep] = useState<1 | 2 | 3>(initialStep);
  const [preflight, setPreflight] = useState<CreditPreflightResp | null>(initialPreflight);
  const [loadingPreflight, setLoadingPreflight] = useState(initialPreflight === null);
  const [reconciling, setReconciling] = useState(false);
  const [preflightErr, setPreflightErr] = useState<string | null>(null);

  const [drafts, setDrafts] = useState<Record<string, CreditCapDraftRow>>(() =>
    initialDrafts ?? initCreditCapDrafts({ suggested: initialPreflight?.suggested_caps ?? null }),
  );

  // Step 3 fields
  const [ownersText, setOwnersText] = useState("");
  const [debtOwner, setDebtOwner] = useState("");
  const [adoptConfirmed, setAdoptConfirmed] = useState(false);
  const [feeVer, setFeeVer] = useState<string>(String(feeSchedules[0]?.fee_ver ?? ""));
  const [warnBp, setWarnBp] = useState("16000");
  const [blockBp, setBlockBp] = useState("15000");
  const [emergencyBp, setEmergencyBp] = useState("13000");
  const [testMaxFinYuan, setTestMaxFinYuan] = useState("10000");
  const [testMaxOrderYuan, setTestMaxOrderYuan] = useState("5000");
  const [testDays, setTestDays] = useState("7");
  const [ackText, setAckText] = useState("");
  const [confirmAcc, setConfirmAcc] = useState("");
  const [operator, setOperator] = useState("web:operator");
  const [note, setNote] = useState("");
  const [submitting, setSubmitting] = useState(false);
  const [submitErr, setSubmitErr] = useState<string | null>(null);

  const loadPreflight = useCallback(async () => {
    setLoadingPreflight(true);
    setPreflightErr(null);
    try {
      const res = await allocationsApi.creditPreflight(accountId);
      setPreflight(res);
      setDrafts((prev) =>
        Object.keys(prev).length > 0 && initialDrafts
          ? prev
          : initCreditCapDrafts({ suggested: res.suggested_caps }),
      );
    } catch (err) {
      setPreflightErr(formatStrategyError(err));
    } finally {
      setLoadingPreflight(false);
    }
  }, [accountId, initialDrafts]);

  useEffect(() => {
    if (initialPreflight === null) {
      void loadPreflight();
    }
  }, [initialPreflight, loadPreflight]);

  async function handleQuickReconcile(): Promise<void> {
    setReconciling(true);
    setPreflightErr(null);
    try {
      await allocationsApi.reconcile(accountId, {
        confirm_account_id: accountId,
        actor: operator.trim() || "web:operator",
      });
      toast("已完成全量对账，正在刷新预检结果", "ok");
      await loadPreflight();
    } catch (err) {
      setPreflightErr(formatStrategyError(err));
    } finally {
      setReconciling(false);
    }
  }

  const existingDebt = preflight?.existing_debt;
  const adoptCompacts = existingDebt?.compacts ?? [];
  const adoptIds = existingDebt?.adopt_ids ?? [];
  const requiresDebtOwner = Boolean(existingDebt?.requires_debt_owner);
  const adoptPrincipalTotalE4 = adoptCompacts.reduce((acc, c) => acc + (c.principal_e4 ?? 0), 0);
  const overdueCount = adoptCompacts.filter((c) => c.overdue).length;
  const dueSoonCount = adoptCompacts.filter((c) => c.due_soon && !c.overdue).length;

  const parsedDays = Number.parseInt(testDays, 10);
  const computedTestExpiresUs = computeTestModeExpiresUs(parsedDays);
  const daysValid = computedTestExpiresUs !== null;
  const builtCaps = buildCreditCapsPayload(drafts, { testExpiresUs: computedTestExpiresUs });
  const hasTest = builtCaps.hasTestEvidence;
  const expectedAck = hasTest ? CREDIT_ENABLE_ACK_TEST : CREDIT_ENABLE_ACK_BROKER;

  const ownerList = ownersText
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  const parsedMaxFinE4 = hasTest ? yuanToE4(testMaxFinYuan) : null;
  const parsedMaxOrderE4 = hasTest ? yuanToE4(testMaxOrderYuan) : null;
  const testModeValid =
    !hasTest ||
    (parsedMaxFinE4 !== null &&
      parsedMaxFinE4 > 0 &&
      parsedMaxOrderE4 !== null &&
      parsedMaxOrderE4 > 0 &&
      daysValid);

  const wBp = Number.parseInt(warnBp, 10);
  const bBp = Number.parseInt(blockBp, 10);
  const eBp = Number.parseInt(emergencyBp, 10);
  const bpValid =
    Number.isInteger(wBp) && Number.isInteger(bBp) && Number.isInteger(eBp) && eBp > 0 && eBp < bBp && bBp < wBp;

  const debtOwnerValid = requiresDebtOwner
    ? debtOwner !== "" && ownerList.includes(debtOwner)
    : debtOwner === "" || ownerList.includes(debtOwner);
  const adoptAckValid = !requiresDebtOwner || adoptConfirmed;
  const canSubmit =
    !submitting &&
    Boolean(preflight?.can_enable) &&
    builtCaps.errors.length === 0 &&
    ownerList.length > 0 &&
    debtOwnerValid &&
    adoptAckValid &&
    bpValid &&
    testModeValid &&
    ackText.trim() === expectedAck &&
    confirmAcc === accountId &&
    operator.trim().length > 0;

  function handleDraftChange(field: string, patch: Partial<CreditCapDraftRow>): void {
    setDrafts((prev) => ({
      ...prev,
      [field]: {
        ...(prev[field] ?? {
          field,
          valueStr: "",
          evidenceClass: "BROKER" as CreditEvidenceClass,
          evidenceKey: "",
          validUntilDate: "",
        }),
        ...patch,
      },
    }));
  }

  async function handleSubmit(e: FormEvent): Promise<void> {
    e.preventDefault();
    if (!canSubmit) return;
    setSubmitting(true);
    setSubmitErr(null);
    const expUs = hasTest ? computeTestModeExpiresUs(parsedDays) : null;
    const finalBuilt = buildCreditCapsPayload(drafts, { testExpiresUs: expUs });
    const testMode: CreditTestModeView | null =
      hasTest && expUs !== null
        ? {
            max_fin_limit_e4: parsedMaxFinE4 ?? 0,
            max_order_notional_e4: parsedMaxOrderE4 ?? 0,
            expires_us: expUs,
          }
        : null;
    try {
      await allocationsApi.creditEnable(accountId, {
        confirm_account_id: confirmAcc,
        request_id: newRequestId("credit-enable"),
        owners: ownerList,
        debt_owner: debtOwner || null,
        fee_ver: feeVer.trim() ? Number(feeVer) : null,
        caps: finalBuilt.caps,
        test_mode: testMode,
        expected_adopt_ids: adoptIds,
        config: {
          credit: {
            warn_bp: wBp,
            block_bp: bBp,
            emergency_bp: eBp,
          },
        },
        ack_text: ackText.trim(),
        actor: operator.trim(),
        note: note.trim() || null,
      });
      toast("两融共享分账已启用", "ok");
      onDone();
      onClose();
    } catch (err) {
      setSubmitErr(formatStrategyError(err));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="modal-backdrop" role="dialog" aria-modal="true">
      <div className="modal b10-modal-wide">
        <div className="modal-head">
          <span className="title">启用两融共享分账 · {accountId}（第 {step} / 3 步）</span>
          <Button size="sm" variant="ghost" onClick={onClose}>
            ✕
          </Button>
        </div>

        <form className="modal-body" onSubmit={(e) => void handleSubmit(e)}>
          <div className="b10-actions">
            <Tag tone={step === 1 ? "ok" : "default"}>1. 预检</Tag>
            <Tag tone={step === 2 ? "ok" : "default"}>2. 能力证据 (VC-1~12)</Tag>
            <Tag tone={step === 3 ? "ok" : "default"}>3. 成员、债务主与确认</Tag>
          </div>

          {submitErr && <div className="banner banner-danger">{submitErr}</div>}

          {step === 1 && (
            <>
              <div className="b10-actions">
                <Button size="sm" type="button" onClick={() => void loadPreflight()} disabled={loadingPreflight || reconciling}>
                  {loadingPreflight ? <Spinner /> : "重新预检"}
                </Button>
                <Button size="sm" type="button" onClick={() => void handleQuickReconcile()} disabled={reconciling || loadingPreflight}>
                  {reconciling ? <Spinner /> : "立即全量对账"}
                </Button>
                {preflight && (
                  <Tag tone={preflight.can_enable ? "ok" : "danger"}>
                    {preflight.can_enable ? "预检通过，允许进入下一步" : `存在 ${preflight.blockers.length} 项阻断`}
                  </Tag>
                )}
              </div>
              {preflightErr && <div className="banner banner-danger">{preflightErr}</div>}
              {loadingPreflight && !preflight && <div className="b10-hint">正在执行只读预检，请稍候…</div>}
              {preflight && (
                <>
                  <div className="b10-alloc-tiles">
                    <div className="b10-alloc-tile">
                      <span className="b10-alloc-tile-label">券商负债 / 未平合约</span>
                      <strong className="b10-alloc-tile-val mono">
                        {fmtE4OrPending(preflight.broker.total_debt_e4)} 元
                      </strong>
                      <span className="b10-alloc-tile-sub mono">
                        融资 {fmtE4OrPending(preflight.broker.fin_debt_e4)} · 融券{" "}
                        {fmtE4OrPending(preflight.broker.slo_debt_e4)} · 合约{" "}
                        {preflight.broker.open_compacts ?? "待核实"} 笔
                      </span>
                    </div>
                    <div className="b10-alloc-tile">
                      <span className="b10-alloc-tile-label">两融夹读快照状态</span>
                      <strong className="b10-alloc-tile-val mono">
                        {creditSnapshotStatusLabel(preflight.snapshot.status)}
                      </strong>
                      <span className="b10-alloc-tile-sub mono">
                        {preflight.snapshot.reasons.length > 0
                          ? preflight.snapshot.reasons.map(creditSnapshotReasonLabel).join("；")
                          : `快照时间 ${formatEpochUs(preflight.snapshot.t2_us)}`}
                      </span>
                    </div>
                    <div className="b10-alloc-tile">
                      <span className="b10-alloc-tile-label">流水水位 / 在途委托</span>
                      <strong className="b10-alloc-tile-val mono">
                        {creditFlowModeLabel(preflight.flow.mode)} · {preflight.flow.gap ? "水位缺口" : "连续"}
                      </strong>
                      <span className="b10-alloc-tile-sub mono">
                        在途 {preflight.open_orders.non_terminal} 笔 · 未证明 {preflight.open_orders.unproven} 笔
                      </span>
                    </div>
                  </div>

                  {adoptCompacts.length > 0 && (
                    <div className="panel">
                      <div className="panel-head">
                        <span className="title">
                          存量融资负债（共 {adoptCompacts.length} 笔，本金合计 {fmtE4OrPending(adoptPrincipalTotalE4)} 元 — 启用时将由债务主创世承接）
                        </span>
                      </div>
                      <div className="panel-body">
                        {(overdueCount > 0 || dueSoonCount > 0) && (
                          <div className="banner banner-warn">
                            存在 {overdueCount} 笔已逾期合约、{dueSoonCount} 笔临近到期合约；启用后系统将自动计入还款出口门禁（可能阻断新融资买入 27，放行卖券/直接还款 31/32）。
                          </div>
                        )}
                        <div className="b10-table-scroll">
                          <table className="b10-table b10-table-sticky">
                            <thead>
                              <tr>
                                <th>合约编号</th>
                                <th>股票代码</th>
                                <th className="b10-num">剩余本金（元）</th>
                                <th className="b10-num">应付利息（元）</th>
                                <th>开仓日</th>
                                <th>到期日</th>
                                <th>提示</th>
                              </tr>
                            </thead>
                            <tbody>
                              {adoptCompacts.map((c) => (
                                <tr key={c.compact_id}>
                                  <td className="mono">{c.compact_id}</td>
                                  <td className="mono">{c.symbol || "—"}</td>
                                  <td className="mono b10-num">{fmtE4OrPending(c.principal_e4)}</td>
                                  <td className="mono b10-num">{fmtE4OrPending(c.interest_e4)}</td>
                                  <td className="mono">{c.open_date ?? "待核实"}</td>
                                  <td className="mono">{c.due_date ?? "待核实"}</td>
                                  <td>
                                    {c.overdue ? (
                                      <Tag tone="danger">已逾期</Tag>
                                    ) : c.due_soon ? (
                                      <Tag tone="warn">临近到期</Tag>
                                    ) : (
                                      <Tag tone="ok">正常</Tag>
                                    )}
                                  </td>
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                      </div>
                    </div>
                  )}

                  {(preflight.pre_enable_external_today.orders > 0 ||
                    preflight.pre_enable_external_today.trades > 0) && (
                    <div className="banner banner-warn">
                      当日启用前检测到 {preflight.pre_enable_external_today.orders} 笔非网关委托、
                      {preflight.pre_enable_external_today.trades} 笔非网关成交；启用时将自动记录为当日基线，避免后续对账误报外部活动阻断。
                    </div>
                  )}

                  {preflight.blockers.length > 0 && (
                    <div className="banner banner-danger">
                      <strong>预检阻断项（须全部清零后才可启用）：</strong>
                      <ul className="b10-list">
                        {preflight.blockers.map((b) => (
                          <li key={b}>{creditPreflightBlockerLabel(b)}</li>
                        ))}
                      </ul>
                      {preflight.snapshot.reasons.length > 0 && (
                        <div className="b10-hint">
                          快照明细：{preflight.snapshot.reasons.map(creditSnapshotReasonLabel).join("；")}
                        </div>
                      )}
                    </div>
                  )}
                </>
              )}
              <div className="modal-foot">
                <Button type="button" onClick={onClose}>
                  取消
                </Button>
                <Button
                  type="button"
                  variant="primary"
                  disabled={!preflight?.can_enable}
                  onClick={() => setStep(2)}
                >
                  下一步：核对能力证据
                </Button>
              </div>
            </>
          )}

          {step === 2 && (
            <>
              <CreditCapsEditorTable
                drafts={drafts}
                suggested={preflight?.suggested_caps ?? null}
                onChange={handleDraftChange}
              />
              {builtCaps.errors.length > 0 && (
                <div className="banner banner-danger">
                  <strong>能力证据校验未通过：</strong>
                  <ul className="b10-list">
                    {builtCaps.errors.map((e, i) => (
                      <li key={i}>{e}</li>
                    ))}
                  </ul>
                </div>
              )}
              <div className="modal-foot">
                <Button type="button" onClick={() => setStep(1)}>
                  上一步：预检
                </Button>
                <Button
                  type="button"
                  variant="primary"
                  disabled={builtCaps.errors.length > 0}
                  onClick={() => setStep(3)}
                >
                  下一步：成员与确认
                </Button>
              </div>
            </>
          )}

          {step === 3 && (
            <>
              {hasTest ? (
                <div className="banner banner-danger">
                  <strong>受限测试凭证模式（含 {builtCaps.testFields.length} 项 TEST 凭证）：</strong>
                  {builtCaps.testFields.join(", ")}。须设置测试上限与 ≤7 天有效期，到期后自动阻断。
                </div>
              ) : (
                <div className="b10-hint">
                  <strong>生产模式（全部凭证声明为券商核验 BROKER）：</strong>无测试模式额度与 7 天强制到期限制。
                </div>
              )}

              <div className="b10-grid-2">
                <label className="b10-field">
                  <span>初始共享成员列表（逗号分隔，必填）</span>
                  <input
                    type="text"
                    placeholder="如 s1,s2"
                    value={ownersText}
                    onChange={(e) => setOwnersText(e.target.value)}
                    required
                  />
                </label>
                <label className="b10-field">
                  <span>
                    单一融资债务主（debt_owner，{requiresDebtOwner ? "存在存量负债，必选" : "须在成员中或留空"}）
                  </span>
                  <select
                    aria-label="单一融资债务主"
                    value={debtOwner}
                    onChange={(e) => setDebtOwner(e.target.value)}
                    required={requiresDebtOwner}
                  >
                    <option value="">{requiresDebtOwner ? "请选择承接存量负债的债务主" : "暂不指定（后续可切换）"}</option>
                    {ownerList.map((o) => (
                      <option key={o} value={o}>
                        {o}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="b10-field">
                  <span>费率模板 (fee_ver)</span>
                  <select value={feeVer} onChange={(e) => setFeeVer(e.target.value)}>
                    <option value="">默认模板</option>
                    {feeSchedules.map((fs) => (
                      <option key={fs.fee_ver} value={String(fs.fee_ver)}>
                        {formatFeeScheduleOption(fs)}
                      </option>
                    ))}
                  </select>
                </label>
                <label className="b10-field">
                  <span>维保预警线 / 阻断线 / 紧急线（基点 bp）</span>
                  <div className="b10-actions">
                    <input
                      type="number"
                      aria-label="预警线基点"
                      value={warnBp}
                      onChange={(e) => setWarnBp(e.target.value)}
                    />
                    <input
                      type="number"
                      aria-label="阻断线基点"
                      value={blockBp}
                      onChange={(e) => setBlockBp(e.target.value)}
                    />
                    <input
                      type="number"
                      aria-label="紧急线基点"
                      value={emergencyBp}
                      onChange={(e) => setEmergencyBp(e.target.value)}
                    />
                  </div>
                  {!bpValid && <span className="b10-hint warn">须满足 0 &lt; 紧急线 &lt; 阻断线 &lt; 预警线</span>}
                </label>
              </div>

              {requiresDebtOwner && (
                <div className="banner banner-warn">
                  <label className="b10-check-row">
                    <input
                      type="checkbox"
                      aria-label="确认承接存量融资负债"
                      checked={adoptConfirmed}
                      onChange={(e) => setAdoptConfirmed(e.target.checked)}
                    />{" "}
                    <span>
                      确认由「{debtOwner || "所选债务主"}」承接全部存量融资负债（共 {adoptCompacts.length} 笔，本金{" "}
                      {fmtE4OrPending(adoptPrincipalTotalE4)} 元），并自动划入等额融资额度；担保品持仓与现金仍保留在未归属余量，启用后按需通过资金/持仓划拨分配。
                    </span>
                  </label>
                </div>
              )}

              {hasTest && (
                <div className="b10-grid-2">
                  <label className="b10-field">
                    <span>测试模式新增融资额度上限（元）</span>
                    <input
                      type="text"
                      inputMode="decimal"
                      value={testMaxFinYuan}
                      onChange={(e) => setTestMaxFinYuan(e.target.value)}
                      required
                    />
                    <span className="b10-hint">仅限制承接存量本金之外的新增融资敞口，存量超限仍允许启用。</span>
                  </label>
                  <label className="b10-field">
                    <span>测试模式单笔委托上限（元）</span>
                    <input
                      type="text"
                      inputMode="decimal"
                      value={testMaxOrderYuan}
                      onChange={(e) => setTestMaxOrderYuan(e.target.value)}
                      required
                    />
                  </label>
                  <label className="b10-field">
                    <span>测试模式有效期（天，1–7 天）</span>
                    <input
                      type="number"
                      min={1}
                      max={7}
                      value={testDays}
                      onChange={(e) => setTestDays(e.target.value)}
                      required
                    />
                  </label>
                </div>
              )}

              <div className="b10-confirm-box">
                <label className="b10-field">
                  <span>
                    确认口令（须精确输入：<code>{expectedAck}</code>）
                  </span>
                  <input
                    type="text"
                    aria-label="启用确认口令"
                    placeholder={expectedAck}
                    value={ackText}
                    onChange={(e) => setAckText(e.target.value)}
                    required
                  />
                </label>
                <div className="b10-grid-2">
                  <label className="b10-field">
                    <span>
                      二次确认账户 ID（请输入 <code>{accountId}</code>）
                    </span>
                    <input
                      type="text"
                      placeholder={accountId}
                      value={confirmAcc}
                      onChange={(e) => setConfirmAcc(e.target.value)}
                      required
                    />
                  </label>
                  <label className="b10-field">
                    <span>操作员 (actor)</span>
                    <input type="text" value={operator} onChange={(e) => setOperator(e.target.value)} required />
                  </label>
                </div>
                <label className="b10-field">
                  <span>启用备注（可选）</span>
                  <input type="text" value={note} onChange={(e) => setNote(e.target.value)} />
                </label>
              </div>

              <div className="modal-foot">
                <Button type="button" onClick={() => setStep(2)}>
                  上一步：能力证据
                </Button>
                <Button type="submit" variant="primary" disabled={!canSubmit}>
                  {submitting ? "启用中…" : "确认启用两融共享分账"}
                </Button>
              </div>
            </>
          )}
        </form>
      </div>
    </div>
  );
}
