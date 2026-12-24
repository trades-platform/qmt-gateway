import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import { ApiHttpError } from "../../api/client";
import {
  followStrategyLogs,
  newRequestId,
  shouldReconnectLogSse,
  type StrategiesListResp,
  type StrategySummaryView,
} from "../../api/strategies";
import {
  buildDefaultParamsFromSchema,
  DISCONNECT_GRACE_HINT,
  DUPLICATE_SESSION_OPTIONS,
  EMPTY_LOG_STATE,
  extractEnvVarName,
  formatEnvRef,
  formatStrategyError,
  formatStrategyLabel,
  isPendingRestart,
  launchRevisionOptions,
  mergeEditedStrategyConfig,
  mergeParamsOnEntrySwitch,
  normalizeDescribeEntries,
  ON_START_ORDERS_OPTIONS,
  reconcileRestoreSelection,
  reduceSseLogEvent,
  resolveParamsProperties,
  STOP_ORDERS_OPTIONS,
  STRATEGY_KIND_OPTIONS,
  STRATEGY_MODE_OPTIONS,
  strategyStatusBadge,
  validateParamsAgainstSchema,
} from "./helpers";
import { ParamsForm } from "./ParamsForm";
import { StrategiesView } from "./StrategiesPage";
import { ConfirmActionDialog, CredentialOnceModal, RenameStrategyDialog, StrategyConfigDialog } from "./StrategyDialogs";
import { StrategyLogPanelView } from "./StrategyLogPanel";

const NOOP = (): void => undefined;

const SAMPLE_LIVE: StrategySummaryView = {
  sid: "s_live",
  kind: "managed",
  mode: "live",
  state: "ACTIVE",
  proc_state: "RUNNING",
  connected: true,
  takeover_confirmed: true,
  run_id: "run-abc",
  pid: 12345,
  action: "none",
  action_rev: 3,
  desired: "running",
  config_rev: 1,
  current_rev: 2,
  effective_rev: 1,
  restorable_rev: 1,
  target_rev: 1,
  auto_restore: true,
  auto_restore_version: 2,
  limits_version: 1,
  credential_state: null,
  credential_version: null,
  risk_paused: true,
  last_exit_code: null,
  last_reason: null,
  crash_count_5m: 0,
  allowed_accounts: ["acc_a"],
  can_trade: true,
  entry: "strategies.sma_cross:SmaCrossStrategy",
};

const SAMPLE_FAILED: StrategySummaryView = {
  ...SAMPLE_LIVE,
  sid: "s_fail",
  proc_state: "FAILED",
  connected: false,
  takeover_confirmed: false,
  run_id: null,
  pid: null,
  current_rev: 1,
  effective_rev: 1,
  risk_paused: false,
  last_exit_code: 3,
  last_reason: "policy_refused",
  action: "switch_wait",
  target_rev: 2,
};

const LIST_DATA: StrategiesListResp = {
  gen_id: 9,
  runner_enabled: true,
  restore_pending: false,
  safe_to_shutdown: {
    safe: false,
    blockers: [{ code: "OPEN_CANCEL_JOB", detail: "job #7 OPEN", data: {} }],
  },
  last_run: {
    restorable: [{ sid: "s_live", rev: 1 }],
    count: 1,
    auto_restore_gate_ok: true,
    auto_restore_gate_reasons: [],
  },
  items: [SAMPLE_LIVE, SAMPLE_FAILED],
};

describe("StrategiesPage、弹窗与 SSE 日志测试 (B10)", () => {
  it("渲染状态徽标、版本指针/待重启、switch_wait、risk_paused、safe_to_shutdown 与上次运行恢复横幅", () => {
    expect(strategyStatusBadge(SAMPLE_LIVE)).toEqual({ label: "RUNNING", tone: "ok" });
    expect(strategyStatusBadge(SAMPLE_FAILED)).toEqual({
      label: "FAILED(exit=3/policy_refused)",
      tone: "danger",
    });
    expect(isPendingRestart(SAMPLE_LIVE)).toBe(true);
    expect(isPendingRestart(SAMPLE_FAILED)).toBe(false);

    const html = renderToStaticMarkup(
      <StrategiesView
        data={LIST_DATA}
        selectedSid="s_live"
        selectedStatus={null}
        selectedRestoreSids={new Set(["s_live"])}
        busySid={null}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onSelectSid={NOOP}
        onToggleRestoreSid={NOOP}
        onRestoreSelected={NOOP}
        onOpenStopAll={NOOP}
        onOpenCreate={NOOP}
        onStart={NOOP}
        onResume={NOOP}
        onOpenConfirm={NOOP}
        onOpenEdit={NOOP}
        onOpenRevisions={NOOP}
        onOpenLimits={NOOP}
        onOpenCredential={NOOP}
        onApplyExternal={NOOP}
        onCancelApply={NOOP}
        onArchiveToggle={NOOP}
        logPanel={<div data-testid="stub-log" />}
      />,
    );
    expect(html).toContain("RUNNING");
    expect(html).toContain("FAILED(exit=3/policy_refused)");
    expect(html).toContain("待重启生效");
    expect(html).toContain("风控已暂停");
    expect(html).toContain("switch_wait");
    expect(html).toContain("safe_to_shutdown: 阻塞(1)");
    expect(html).toContain("OPEN_CANCEL_JOB");
    expect(html).toContain("一键恢复上次运行");
    expect(html).toContain("全部停止 (STOP-ALL)");
  });

  it("ConfirmActionDialog 要求输入 confirm_sid、展示 CAS 版本与 409 冲突文案，且每次生成全新 request_id", () => {
    const id1 = newRequestId("stop");
    const id2 = newRequestId("stop");
    expect(id1).not.toEqual(id2);

    const casMsg = formatStrategyError(
      new ApiHttpError(409, "E_CONFLICT", "stale", { reason: "stale_rev", resource: "strategy_desired" }, ""),
    );
    expect(casMsg).toContain("409 stale_rev");
    expect(casMsg).toContain("strategy_desired");

    const html = renderToStaticMarkup(
      <ConfirmActionDialog
        strategy={SAMPLE_LIVE}
        action="stop"
        initialError={casMsg}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(html).toContain("停止策略 s_live");
    expect(html).toContain("action_rev=3");
    expect(html).toContain("409 stale_rev");
    // 未输入 confirm_sid 前提交按钮处于禁用状态
    expect(html).toContain('disabled="">确认执行</button>');
  });

  it("SSE 日志归约（log/gap/seg/end）与纯文本转义（<script> 严禁注入 DOM）", () => {
    let st = EMPTY_LOG_STATE;
    st = reduceSseLogEvent(st, "log", {
      level: "ERROR",
      msg: "<script>alert(1)</script>",
      cursor: "1:42",
    });
    st = reduceSseLogEvent(st, "seg", { seg: 2 });
    st = reduceSseLogEvent(st, "gap", { reason: "lag_exceeded", cursor: "2:100" });
    st = reduceSseLogEvent(st, "end", { reason: "server_stop" });

    expect(st.cursor).toBe("2:100");
    expect(st.segments).toEqual([2]);
    expect(st.gaps).toEqual(["lag_exceeded"]);
    expect(st.endedReason).toBe("server_stop");

    const html = renderToStaticMarkup(
      <StrategyLogPanelView
        sid="s_live"
        stream="app"
        onStreamChange={NOOP}
        level=""
        onLevelChange={NOOP}
        following={false}
        onToggleFollow={NOOP}
        onReload={NOOP}
        logsStatus="permission_denied"
        remoteStatus="remote-mounted"
        state={{ ...st, truncated: true }}
        error={null}
      />,
    );
    // <script> 必须被转义为 &lt;script&gt;，绝不出现裸 <script> 标签！
    expect(html).toContain("&lt;script&gt;alert(1)&lt;/script&gt;");
    expect(html).not.toContain("<script>alert(1)</script>");
    expect(html).toContain("lag_exceeded");
    expect(html).toContain("切段 #2");
    expect(html).toContain("已截断");
    expect(html).toContain("server_stop");
    expect(html).toContain("permission_denied");
    expect(html).toContain("remote-mounted");
  });

  it("followStrategyLogs 按游标重连，且在收到 end 或 401/403/404/429 时立即停止重连", async () => {
    expect(shouldReconnectLogSse(true, null)).toBe(false);
    for (const status of [401, 403, 404, 429]) {
      expect(shouldReconnectLogSse(false, new ApiHttpError(status, "E_ERR", "x", null, ""))).toBe(false);
    }
    expect(shouldReconnectLogSse(false, new ApiHttpError(503, "E_ERR", "x", null, ""))).toBe(true);

    // 模拟第 1 次断流后按最新游标重连，第 2 次收到 end 停止
    const urls: string[] = [];
    let calls = 0;
    const ac = new AbortController();
    await followStrategyLogs({
      sid: "s_live",
      stream: "app",
      initialCursor: "1:0",
      signal: ac.signal,
      retryDelayMs: 1,
      onEvent: NOOP,
      sseOpener: async (url, opts) => {
        urls.push(url);
        calls += 1;
        if (calls === 1) {
          opts.onEvent("log", { msg: "a", cursor: "1:55" });
          return { ended: false };
        }
        opts.onEvent("end", { reason: "server_stop" });
        return { ended: true };
      },
    });
    expect(urls.length).toBe(2);
    expect(urls[0]).toContain("cursor=1%3A0");
    expect(urls[1]).toContain("cursor=1%3A55");

    // 收到 429 时立即停止，不重连
    let calls429 = 0;
    let fatalSeen = false;
    await followStrategyLogs({
      sid: "s_live",
      stream: "app",
      signal: new AbortController().signal,
      retryDelayMs: 1,
      onEvent: NOOP,
      onError: (_e, fatal) => {
        fatalSeen = fatal;
      },
      sseOpener: async () => {
        calls429 += 1;
        throw new ApiHttpError(429, "E_BUSY", "limit", null, "");
      },
    });
    expect(calls429).toBe(1);
    expect(fatalSeen).toBe(true);
  });

  it("CredentialOnceModal 一次性展示口令与警告，重放 already_issued 不暴露明文", () => {
    const htmlOnce = renderToStaticMarkup(
      <CredentialOnceModal
        sid="s_ext"
        currentVersion={null}
        initialResult={{ sid: "s_ext", credential_version: 1, already_issued: false, secret: "ONCE_SECRET_VALUE_999" }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(htmlOnce).toContain("仅此一次显示");
    expect(htmlOnce).toContain("ONCE_SECRET_VALUE_999");

    const htmlReplay = renderToStaticMarkup(
      <CredentialOnceModal
        sid="s_ext"
        currentVersion={1}
        initialResult={{ sid: "s_ext", credential_version: 1, already_issued: true }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(htmlReplay).toContain("already_issued");
    expect(htmlReplay).not.toContain("ONCE_SECRET_VALUE_999");
  });

  it("B10-01 & N7: reconcileRestoreSelection 保留取消勾选，列表变化时只移除消失项且仅默认勾选新增项", () => {
    const restorable = [
      { sid: "s_keep", rev: 1 },
      { sid: "s_unchecked", rev: 1 },
    ];
    // 首次加载初始化勾选全部
    const init = reconcileRestoreSelection(new Set(), null, restorable);
    expect(Array.from(init.selected).sort()).toEqual(["s_keep", "s_unchecked"]);

    // 用户取消勾选全部（空集合）后，4s 轮询收到相同列表 -> 必须保持空集合，绝不重新勾选！
    const afterUncheckAll = reconcileRestoreSelection(new Set(), init.knownSids, restorable);
    expect(afterUncheckAll.selected.size).toBe(0);

    // 用户仅勾选 s_keep 并点击恢复后，s_keep 从 restorable 消失 -> s_unchecked 绝不可被重新勾选！
    const afterKeepRestored = reconcileRestoreSelection(
      new Set(["s_keep"]),
      init.knownSids,
      [{ sid: "s_unchecked", rev: 1 }],
    );
    expect(afterKeepRestored.selected.size).toBe(0);

    // 新增 s_new 出现在列表时，仅默认勾选 s_new，s_unchecked 保持未勾选！
    const afterNewAppears = reconcileRestoreSelection(
      afterKeepRestored.selected,
      afterKeepRestored.knownSids,
      [
        { sid: "s_unchecked", rev: 1 },
        { sid: "s_new", rev: 2 },
      ],
    );
    expect(Array.from(afterNewAppears.selected)).toEqual(["s_new"]);

    // 视图在 selectedRestoreSids 为空时禁用「一键恢复上次运行」按钮
    const htmlEmpty = renderToStaticMarkup(
      <StrategiesView
        data={LIST_DATA}
        selectedSid="s_live"
        selectedStatus={null}
        selectedRestoreSids={new Set()}
        busySid={null}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onSelectSid={NOOP}
        onToggleRestoreSid={NOOP}
        onRestoreSelected={NOOP}
        onOpenStopAll={NOOP}
        onOpenCreate={NOOP}
        onStart={NOOP}
        onResume={NOOP}
        onOpenConfirm={NOOP}
        onOpenEdit={NOOP}
        onOpenRevisions={NOOP}
        onOpenLimits={NOOP}
        onOpenCredential={NOOP}
        onApplyExternal={NOOP}
        onCancelApply={NOOP}
        onArchiveToggle={NOOP}
        logPanel={<div />}
      />,
    );
    expect(htmlEmpty).toContain('disabled="">一键恢复上次运行</button>');
  });

  it("B10-02: mergeEditedStrategyConfig 原样保留所有未编辑的安全/访问/运行字段（round-trip 零丢失）", () => {
    const existing: Record<string, unknown> = {
      schema: 1,
      kind: "external_host",
      mode: "live",
      entry: "strategies.sma_cross:SmaCrossStrategy",
      allowed_accounts: ["acc_a"],
      can_trade: true,
      cancel_on_disconnect: true,
      takeover_required: true,
      exclusive_accounts: false,
      duplicate_session: "replace",
      stop_orders: "leave",
      on_start_orders: "adopt",
      disconnect_grace_ms: 8000,
      allowed_ips: ["10.1.2.3/32"],
      tls_client_cert_sha256: ["deadbeef"],
      zmq_curve_public_keys: ["curve-key-1"],
      max_quote_symbols: 50,
      observe_all: true,
      allow_download: true,
      allow_account_catalog: true,
      env_passthrough: ["TICKFLOW_TOKEN"],
      params: { account: "acc_a", symbol: "600519.SH" },
    };

    // 模拟打开弹窗不做任何修改直接保存
    const merged = mergeEditedStrategyConfig(existing, {
      kind: "external_host",
      mode: "live",
      entry: "strategies.sma_cross:SmaCrossStrategy",
      allowed_accounts: ["acc_a"],
      can_trade: true,
      cancel_on_disconnect: true,
      takeover_required: true,
      exclusive_accounts: false,
      duplicate_session: "replace",
      stop_orders: "leave",
      on_start_orders: "adopt",
      disconnect_grace_ms: 8000,
      env_passthrough: ["TICKFLOW_TOKEN"],
      params: { account: "acc_a", symbol: "600519.SH" },
    });
    expect(merged).toEqual(existing);
  });

  it("B10-03: 消费真实后端 describe 响应 {strategies: {...}}，解析 $ref/$defs 与 secret_ref_fields", () => {
    // 真实捕获自 `python -m qgw_strategy describe --strategies-dir strategies`
    const realDescribePayload = {
      strategies: {
        "strategies.sma_cross:SmaCrossStrategy": {
          doc: "Dual simple-moving-average crossover strategy.",
          entry: "strategies.sma_cross:SmaCrossStrategy",
          params_schema: {
            $defs: {
              SmaCrossParams: {
                additionalProperties: false,
                properties: {
                  account: { type: "string" },
                  fast_window: { default: 3, type: "integer" },
                  market_token: { anyOf: [{ type: "string" }, { type: "null" }], default: null },
                  slow_window: { default: 5, type: "integer" },
                  symbol: { type: "string" },
                },
                required: ["account", "symbol"],
                title: "SmaCrossParams",
                type: "object",
              },
            },
            $ref: "#/$defs/SmaCrossParams",
          },
          secret_ref_fields: ["market_token"],
        },
      },
    };

    const entries = normalizeDescribeEntries(realDescribePayload);
    expect(entries.length).toBe(1);
    expect(entries[0]!.entry).toBe("strategies.sma_cross:SmaCrossStrategy");

    const props = resolveParamsProperties(entries[0]!.params_schema);
    expect(Object.keys(props).sort()).toEqual(["account", "fast_window", "market_token", "slow_window", "symbol"]);

    const defaults = buildDefaultParamsFromSchema(entries[0]);
    expect(defaults.fast_window).toBe(3);
    expect(defaults.slow_window).toBe(5);
    // 可空 SecretRef | None 默认必须为 null（绝不填非法 "${ENV:}"）
    expect(defaults.market_token).toBeNull();

    const dlgHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="create"
        existing={null}
        entries={entries}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(dlgHtml).toContain("strategies.sma_cross:SmaCrossStrategy");
    expect(dlgHtml).toContain("表单模式");
    expect(dlgHtml).toContain("JSON 源码");
    expect(dlgHtml).toContain("fast_window");
    expect(dlgHtml).toContain("market_token");
    expect(dlgHtml).toContain("当前未设置（将提交为 null）");
  });

  it("N1 & N5: archive/apply 均须二次确认 confirm_sid，start 弹窗允许选择 current/effective/restorable 版本", () => {
    const opts = launchRevisionOptions(SAMPLE_LIVE);
    expect(opts.map((o) => o.rev)).toEqual([2, 1]);
    expect(opts[0]!.label).toContain("current");
    expect(opts[1]!.label).toContain("effective / restorable");

    const startHtml = renderToStaticMarkup(
      <ConfirmActionDialog strategy={SAMPLE_LIVE} action="start" onClose={NOOP} onDone={NOOP} />,
    );
    expect(startHtml).toContain("启动策略 s_live");
    expect(startHtml).toContain("rev 2 (current)");
    expect(startHtml).toContain("rev 1 (effective / restorable)");

    const archHtml = renderToStaticMarkup(
      <ConfirmActionDialog strategy={SAMPLE_LIVE} action="archive" onClose={NOOP} onDone={NOOP} />,
    );
    expect(archHtml).toContain("归档策略 s_live");
    expect(archHtml).toContain("立即吊销");
    expect(archHtml).toContain('disabled="">确认执行</button>');

    const applyHtml = renderToStaticMarkup(
      <ConfirmActionDialog strategy={SAMPLE_LIVE} action="apply" onClose={NOOP} onDone={NOOP} />,
    );
    expect(applyHtml).toContain("应用外部策略配置 s_live");
    expect(applyHtml).toContain('disabled="">确认执行</button>');
  });

  it("StrategyConfigDialog 展示纯中文标签、下拉项与动态说明（高风险项使用 .b10-hint.warn，保留底层 option value）", () => {
    expect(STRATEGY_KIND_OPTIONS.map((o) => o.value)).toEqual(["managed", "external_host", "unmanaged_sdk"]);
    expect(STRATEGY_MODE_OPTIONS.map((o) => o.value)).toEqual(["live", "paper", "observe"]);
    expect(DUPLICATE_SESSION_OPTIONS.map((o) => o.value)).toEqual(["reject", "replace"]);
    expect(STOP_ORDERS_OPTIONS.map((o) => o.value)).toEqual(["cancel", "leave"]);
    expect(ON_START_ORDERS_OPTIONS.map((o) => o.value)).toEqual(["cancel", "adopt"]);

    // 1. 新建弹窗默认状态（managed / paper / reject / cancel / cancel）
    const createHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="create"
        existing={null}
        entries={[]}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    for (const label of [
      "授权账户",
      "允许下单交易",
      "断线自动撤单",
      "启动前需接管确认",
      "独占账户（禁止共享）",
      "策略托管方式",
      "运行模式",
      "重复连接处理",
      "策略与网关断线宽限（毫秒）",
      "停止时未成交挂单",
      "启动时遗留挂单",
      "透传环境变量白名单（逗号分隔，仅限网关配置允许项）",
      "变更备注",
    ]) {
      expect(createHtml).toContain(`<span>${label}</span>`);
    }
    for (const rawKey of [
      "<span>can_trade</span>",
      "<span>cancel_on_disconnect</span>",
      "<span>takeover_required</span>",
      "<span>exclusive_accounts</span>",
      "(allowed_accounts)",
      "(env_passthrough",
    ]) {
      expect(createHtml).not.toContain(rawKey);
    }
    expect(createHtml).toContain('<option value="managed" selected="">由网关托管运行</option>');
    expect(createHtml).toContain('<option value="external_host">外部进程运行</option>');
    expect(createHtml).toContain('<option value="unmanaged_sdk">独立 SDK 接入</option>');
    expect(createHtml).toContain('<option value="live">实盘</option>');
    expect(createHtml).toContain('<option value="paper" selected="">模拟盘</option>');
    expect(createHtml).toContain('<option value="observe">只读观察</option>');
    expect(createHtml).toContain('<option value="reject" selected="">拒绝新连接（防双开）</option>');
    expect(createHtml).toContain('<option value="replace">新连接踢掉旧连接</option>');
    expect(createHtml).toContain('<option value="cancel" selected="">立即撤单</option>');
    expect(createHtml).toContain('<option value="leave">暂留挂单</option>');
    expect(createHtml).toContain('<option value="cancel" selected="">先全部撤掉</option>');
    expect(createHtml).toContain('<option value="adopt">接管继续跟踪</option>');

    expect(createHtml).toContain('<span class="b10-hint">网关负责自动拉起、监控和重启这个策略进程。</span>');
    expect(createHtml).toContain('<span class="b10-hint">用真实行情在本地模拟成交，不会往券商发任何真实委托。</span>');
    expect(createHtml).toContain(
      '<span class="b10-hint">同一个策略如果已有在线连接，就拒绝新连入，避免误双开重复下单。</span>',
    );
    expect(createHtml).toContain(`<span class="b10-hint">${DISCONNECT_GRACE_HINT}</span>`);
    expect(createHtml).toContain('<span class="b10-hint">点停止/重启时先封禁新单，再由网关把在途挂单全部撤掉。</span>');
    expect(createHtml).toContain('<span class="b10-hint">启动接管前先把这个策略之前留下的未成交挂单撤掉，更干净。</span>');
    expect(createHtml).not.toContain('class="b10-hint warn"');

    // 2. 编辑弹窗高风险组合（external_host / live / replace / leave / adopt）
    const editRiskyHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="edit"
        existing={{
          sid: "s_ext",
          kind: "external_host",
          state: "ACTIVE",
          current_rev: 1,
          effective_rev: 1,
          restorable_rev: 1,
          action_rev: 1,
          run_id: null,
          action: "none",
          auto_restore: false,
          auto_restore_version: 1,
          limits: {
            version: 1,
            max_daily_buy_notional_e4: null,
            max_open_orders: null,
            max_consecutive_rejects: null,
          },
          credential: { state: null, version: null },
          current_config: {
            kind: "external_host",
            mode: "live",
            entry: "strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts: ["acc_a"],
            duplicate_session: "replace",
            stop_orders: "leave",
            on_start_orders: "adopt",
            disconnect_grace_ms: 5000,
          },
          effective_config: null,
        }}
        entries={[]}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(editRiskyHtml).toContain('<span class="b10-hint">策略进程在外部自行启动，通过北向接口接入网关。</span>');
    expect(editRiskyHtml).toContain(
      '<span class="b10-hint warn">真实下单到券商；启动前会强制校验接管确认和断线撤单保护。</span>',
    );
    expect(editRiskyHtml).toContain(
      '<span class="b10-hint warn">直接踢掉旧连接改用新连接；实盘和共享账户下禁止使用。</span>',
    );
    expect(editRiskyHtml).toContain(
      '<span class="b10-hint warn">停机时不马上撤单；但如果超过断线宽限还没重连，网关仍会撤。</span>',
    );
    expect(editRiskyHtml).toContain('<span class="b10-hint">保留之前的挂单并纳入本轮跟踪，不自动撤掉。</span>');

    // 3. 独立 SDK 模式：显示对应托管说明，运行模式下拉禁用且不显示误导性 warn 提示
    const editSdkHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="edit"
        existing={{
          sid: "s_sdk",
          kind: "unmanaged_sdk",
          state: "ACTIVE",
          current_rev: 1,
          effective_rev: 1,
          restorable_rev: null,
          action_rev: 1,
          run_id: null,
          action: "none",
          auto_restore: false,
          auto_restore_version: 1,
          limits: {
            version: 1,
            max_daily_buy_notional_e4: null,
            max_open_orders: null,
            max_consecutive_rejects: null,
          },
          credential: { state: null, version: null },
          current_config: {
            kind: "unmanaged_sdk",
            mode: null,
            allowed_accounts: ["acc_a"],
            duplicate_session: "reject",
            stop_orders: "cancel",
            on_start_orders: "cancel",
            disconnect_grace_ms: 3000,
          },
          effective_config: null,
        }}
        entries={[]}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(editSdkHtml).toContain('<span class="b10-hint">任意使用北向 SDK 的程序自行连接网关，不受托管限制。</span>');
    expect(editSdkHtml).not.toContain('class="b10-hint warn"');
  });

  it("策略显示名称 display_name：formatStrategyLabel、创建弹窗输入、列表主副行与改名弹窗", () => {
    expect(formatStrategyLabel("s1", "沪深300双均线")).toBe("沪深300双均线（s1）");
    expect(formatStrategyLabel("s1", "  中证500  ")).toBe("中证500（s1）");
    expect(formatStrategyLabel("s1", null)).toBe("s1");
    expect(formatStrategyLabel("s1", "   ")).toBe("s1");

    const namedLive: StrategySummaryView = { ...SAMPLE_LIVE, display_name: "沪深300双均线" };
    const listHtml = renderToStaticMarkup(
      <StrategiesView
        data={{ ...LIST_DATA, items: [namedLive, SAMPLE_FAILED] }}
        selectedSid="s_live"
        selectedStatus={null}
        selectedRestoreSids={new Set(["s_live"])}
        busySid={null}
        safeMode={false}
        loading={false}
        error={null}
        onRefresh={NOOP}
        onSelectSid={NOOP}
        onToggleRestoreSid={NOOP}
        onRestoreSelected={NOOP}
        onOpenStopAll={NOOP}
        onOpenCreate={NOOP}
        onStart={NOOP}
        onResume={NOOP}
        onOpenConfirm={NOOP}
        onOpenRename={NOOP}
        onOpenEdit={NOOP}
        onOpenRevisions={NOOP}
        onOpenLimits={NOOP}
        onOpenCredential={NOOP}
        onApplyExternal={NOOP}
        onCancelApply={NOOP}
        onArchiveToggle={NOOP}
        logPanel={<div />}
      />,
    );
    expect(listHtml).toContain("策略名称 / ID");
    expect(listHtml).toContain("<strong>沪深300双均线</strong>");
    expect(listHtml).toContain('<div class="muted mono">s_live</div>');
    expect(listHtml).toContain("沪深300双均线（s_live） (rev 1)");
    expect(listHtml).toContain(">改名</button>");

    const createHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="create"
        existing={null}
        entries={[]}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(createHtml).toContain("策略名称（展示用，可留空）");
    expect(createHtml).toContain("随时可改且不重启策略");

    const renameHtml = renderToStaticMarkup(
      <RenameStrategyDialog strategy={namedLive} onClose={NOOP} onDone={NOOP} />,
    );
    expect(renameHtml).toContain("修改策略显示名称 · s_live");
    expect(renameHtml).toContain('value="沪深300双均线"');
    expect(renameHtml).toContain("不会重启策略");
  });

  it("StrategyConfigDialog 新建模式为已启用共享账户展开初始资金/持仓与核对；编辑模式不重复划拨且提示未加入成员", () => {
    const FORBIDDEN_JARGON = /\b(V1|V2|v1|v2|R7\.5-C|SA-[1-6]|B10|C4b|E4|CAS)\b/;

    const activeCreditAlloc = {
      account_id: "acc_credit",
      account_type: "CREDIT" as const,
      enabled: true,
      state: "ACTIVE" as const,
      owners: [
        {
          owner: "s_existing",
          state: "ACTIVE" as const,
          trade_suspended: false,
          version: 1,
          cash_e4: 4_000_000_000,
          reserved_cash_e4: 0,
          free_cash_e4: 4_000_000_000,
          unrealized_pnl_e4: 0,
          pnl_stale: false,
          positions: [],
        },
      ],
      unassigned: null,
      deficits: [],
      credit: {
        ready: true,
        thresholds: { r_min_bp: 15000, warn_bp: 16000, due_warn_days: 7 },
        owners: {},
        compacts: [],
        due_soon_compacts: [],
        deviation_alerts: [],
        account: {
          total_asset_e4: 30_000_000_000,
          total_debt_e4: 15_000_000_000,
          available_cash_e4: 1_000_000_000,
          fin_quota_available_e4: 10_000_000_000,
          available_margin_e4: 10_000_000_000,
          maintenance_ratio_bp: 20000,
          broker_maintenance_ratio_bp: 20000,
          delta_l_max_e4: 10_000_000_000,
          capacity_e4: 11_000_000_000,
          sum_strategy_fin_debt_e4: 0,
          has_slo: false,
          fin_compact_count: 0,
          fin_principal_sum_e4: 0,
          fin_interest_sum_e4: 0,
        },
      },
    };

    const precheckCredit = {
      account_id: "acc_credit",
      account_type: "CREDIT" as const,
      ok: true,
      items: [
        {
          code: "CREDIT_CAPACITY",
          ok: true,
          need_e4: 5_000_000_000,
          have_e4: 7_000_000_000,
          detail: "ok",
        },
      ],
      warnings: ["SLO_PRESENT"],
      available_cash_e4: 1_000_000_000,
      delta_l_max_e4: 10_000_000_000,
      capacity_e4: 11_000_000_000,
      total_requested_cash_e4: 5_000_000_000,
      existing_claimed_cash_e4: 4_000_000_000,
      remaining_capacity_e4: 7_000_000_000,
      broker_positions: [],
    };

    const createSharedHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="create"
        existing={null}
        entries={[]}
        availableAccounts={["acc_credit"]}
        initialSharedAllocs={{ acc_credit: activeCreditAlloc }}
        initialAllocPrechecks={{ acc_credit: precheckCredit }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(createSharedHtml).toContain("共享账户初始资金与持仓划拨（可选）");
    expect(createSharedHtml).toContain("初始资金（元）");
    expect(createSharedHtml).toContain("初始已有持仓（可选）");
    expect(createSharedHtml).toContain(">核对<");
    expect(createSharedHtml).toContain("已有成员占用");
    expect(createSharedHtml).toContain("400,000.00");
    expect(createSharedHtml).toContain("剩余可分配");
    expect(createSharedHtml).toContain("700,000.00");
    expect(createSharedHtml).toContain("融券负债");
    expect(FORBIDDEN_JARGON.test(createSharedHtml)).toBe(false);

    // 编辑模式：不重复展示初始划拨表单；若策略尚未加入已启用共享账户成员，则给出纯中文提醒
    const editUnjoinedHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="edit"
        existing={{
          sid: "s_other",
          kind: "unmanaged_sdk",
          state: "ACTIVE",
          current_rev: 1,
          effective_rev: 1,
          restorable_rev: 1,
          action_rev: 1,
          run_id: null,
          action: "none",
          auto_restore: false,
          auto_restore_version: 1,
          limits: {
            version: 1,
            max_daily_buy_notional_e4: null,
            max_open_orders: null,
            max_consecutive_rejects: null,
          },
          credential: { state: null, version: null },
          current_config: {
            kind: "unmanaged_sdk",
            allowed_accounts: ["acc_credit"],
            can_trade: true,
          },
          effective_config: null,
        }}
        entries={[]}
        availableAccounts={["acc_credit"]}
        initialSharedAllocs={{ acc_credit: activeCreditAlloc }}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(editUnjoinedHtml).not.toContain("共享账户初始资金与持仓划拨（可选）");
    expect(editUnjoinedHtml).toContain("尚未成为有效共享成员");
    expect(editUnjoinedHtml).toContain("前往「共享账户分账」页面添加成员");
    expect(FORBIDDEN_JARGON.test(editUnjoinedHtml)).toBe(false);
  });

  it("ParamsForm：表单渲染（中文标签/必填/可空/秘钥引用与白名单警告/数组/嵌套对象/未知字段清理/无Schema与JSON切换）", () => {
    const richEntry = {
      entry: "strategies.demo:DemoStrategy",
      secret_ref_fields: ["api_key"],
      params_schema: {
        $ref: "#/$defs/DemoParams",
        $defs: {
          RiskCfg: {
            type: "object",
            properties: {
              max_slip_bp: { type: "integer", title: "最大滑点（基点）", default: 20, minimum: 0 },
              dry_run: { type: "boolean", title: "演练开关", default: false },
            },
            required: ["max_slip_bp"],
          },
          DemoParams: {
            type: "object",
            additionalProperties: false,
            required: ["account", "order_mode", "lot_size"],
            properties: {
              account: { type: "string", title: "交易账户", description: "选择下单账户" },
              order_mode: { type: "string", title: "执行方式", enum: ["TWAP", "VWAP"], default: "TWAP" },
              lot_size: { type: "integer", title: "单笔股数", minimum: 100, multipleOf: 100, default: 100 },
              symbols: { type: "array", title: "标的列表", items: { type: "string" }, default: [] },
              risk: { $ref: "#/$defs/RiskCfg", title: "风控子参数" },
              extra_map: { type: "object", title: "自定义权重映射" },
              api_key: {
                anyOf: [{ type: "string" }, { type: "null" }],
                default: null,
                title: "行情接口密钥",
                "x-qgw-secret-ref": true,
              },
              opt_note: { anyOf: [{ type: "string" }, { type: "null" }], default: null, title: "可选备注" },
            },
          },
        },
      },
    };

    // 1. 默认值生成：可空 SecretRef 必须为 null，嵌套对象递归填默认
    const defaults = buildDefaultParamsFromSchema(richEntry);
    expect(defaults.api_key).toBeNull();
    expect(defaults.opt_note).toBeNull();
    expect(defaults.order_mode).toBe("TWAP");
    expect(defaults.risk).toEqual({ max_slip_bp: 20, dry_run: false });

    // 2. 环境变量引用辅助与严格校验（含 env_passthrough 警告、小数拒绝、必填空值拒绝）
    expect(extractEnvVarName("${ENV:TICKFLOW_TOKEN}")).toBe("TICKFLOW_TOKEN");
    expect(formatEnvRef("TICKFLOW_TOKEN")).toBe("${ENV:TICKFLOW_TOKEN}");

    const vBad = validateParamsAgainstSchema(
      {
        account: "",
        order_mode: "TWAP",
        lot_size: 150.5,
        symbols: ["600519.SH"],
        risk: { max_slip_bp: -1, dry_run: false },
        api_key: "${ENV:TICKFLOW_TOKEN}",
        opt_note: null,
      },
      richEntry,
      [], // TICKFLOW_TOKEN 不在白名单
    );
    expect(vBad.errors.account).toContain("必填");
    expect(vBad.errors.lot_size).toContain("整数");
    expect(vBad.errors["risk.max_slip_bp"]).toContain("不能小于 0");
    expect(vBad.envWarnings.api_key).toContain("TICKFLOW_TOKEN");
    expect(vBad.envWarnings.api_key).toContain("透传环境变量白名单");
    expect(vBad.errors.opt_note).toBeUndefined();

    // 3. 表单模式渲染：中文标签 + 灰字键名 + account 下拉 + enum + tag 数组 + 嵌套折叠 + 秘钥白名单告警 + 未知字段黄条
    const formVal: Record<string, unknown> = {
      account: "acc_a",
      order_mode: "VWAP",
      lot_size: 200,
      symbols: ["600519.SH", "000001.SZ"],
      risk: { max_slip_bp: 15, dry_run: true },
      extra_map: { k: 1 },
      api_key: "${ENV:MY_SECRET}",
      opt_note: null,
      legacy_removed_key: 42,
    };
    const formHtml = renderToStaticMarkup(
      <ParamsForm
        entrySchema={richEntry}
        value={formVal}
        rawJsonText={JSON.stringify(formVal, null, 2)}
        mode="form"
        allowedAccounts={["acc_a", "acc_b"]}
        envPassthrough={[]}
        isEditMode={true}
        onModeChange={NOOP}
        onChangeValue={NOOP}
        onChangeRawJson={NOOP}
      />,
    );
    expect(formHtml).toContain("表单模式");
    expect(formHtml).toContain("JSON 源码");
    expect(formHtml).toContain("交易账户");
    expect(formHtml).toContain('<option value="acc_a" selected="">acc_a</option>');
    expect(formHtml).toContain('<option value="acc_b">acc_b</option>');
    expect(formHtml).toContain('<option value="VWAP" selected="">VWAP</option>');
    expect(formHtml).toContain("600519.SH");
    expect(formHtml).toContain("风控子参数");
    expect(formHtml).toContain("最大滑点（基点）");
    expect(formHtml).toContain("已开启");
    expect(formHtml).toContain("${ENV:MY_SECRET}");
    expect(formHtml).toContain("MY_SECRET 尚未加入上方「透传环境变量白名单」");
    expect(formHtml).toContain("不设置");
    expect(formHtml).toContain("当前未设置（将提交为 null）");
    expect(formHtml).toContain("检测到未在当前参数定义中的已有字段");
    expect(formHtml).toContain("legacy_removed_key");
    expect(formHtml).toContain("一键清理未知字段");

    // 4. JSON 源码模式渲染
    const jsonHtml = renderToStaticMarkup(
      <ParamsForm
        entrySchema={richEntry}
        value={formVal}
        rawJsonText={JSON.stringify(formVal, null, 2)}
        mode="json"
        allowedAccounts={["acc_a"]}
        envPassthrough={[]}
        isEditMode={false}
        onModeChange={NOOP}
        onChangeValue={NOOP}
        onChangeRawJson={NOOP}
      />,
    );
    expect(jsonHtml).toContain("策略参数 JSON 源码");
    expect(jsonHtml).toContain("表单模式");

    // 5. 无 Schema 策略入口自动回退 JSON 模式并显示中文提示
    const noSchemaHtml = renderToStaticMarkup(
      <ParamsForm
        entrySchema={undefined}
        value={{ custom: 1 }}
        rawJsonText='{"custom": 1}'
        mode="form"
        allowedAccounts={[]}
        envPassthrough={[]}
        isEditMode={false}
        onModeChange={NOOP}
        onChangeValue={NOOP}
        onChangeRawJson={NOOP}
      />,
    );
    expect(noSchemaHtml).toContain("该策略入口未提供参数说明，请直接按策略文档以 JSON 格式填写参数");
    expect(noSchemaHtml).not.toContain(">表单模式<");

    // 6. 切换策略入口迁移同名兼容字段并列出移除/新增项
    const sw = mergeParamsOnEntrySwitch(
      { account: "acc_a", old_only: 9, lot_size: "not_int" },
      richEntry,
    );
    expect(sw.merged.account).toBe("acc_a");
    expect(sw.merged.lot_size).toBe(100);
    expect(sw.droppedKeys).toContain("old_only");
    expect(sw.droppedKeys).toContain("lot_size");
    expect(sw.addedKeys).toContain("order_mode");

    // 7. unmanaged_sdk 隐藏策略参数区域
    const sdkHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="edit"
        existing={{
          sid: "s_sdk_hide",
          kind: "unmanaged_sdk",
          state: "ACTIVE",
          current_rev: 1,
          effective_rev: 1,
          restorable_rev: null,
          action_rev: 1,
          run_id: null,
          action: "none",
          auto_restore: false,
          auto_restore_version: 1,
          limits: {
            version: 1,
            max_daily_buy_notional_e4: null,
            max_open_orders: null,
            max_consecutive_rejects: null,
          },
          credential: { state: null, version: null },
          current_config: { kind: "unmanaged_sdk", allowed_accounts: ["acc_a"], params: {} },
          effective_config: null,
        }}
        entries={[richEntry]}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(sdkHtml).not.toContain("策略参数配置");
  });

  it("P1 回归：编辑态仅含必填字段的最小参数（省略带默认值可选字段）校验 0 错误且不阻断保存", () => {
    const smaEntry = {
      entry: "strategies.sma_cross:SmaCrossStrategy",
      secret_ref_fields: ["market_token"],
      params_schema: {
        $ref: "#/$defs/SmaCrossParams",
        $defs: {
          SmaCrossParams: {
            type: "object",
            additionalProperties: false,
            required: ["account", "symbol"],
            properties: {
              account: { type: "string", title: "交易账户" },
              symbol: { type: "string", title: "标的证券代码" },
              fast_window: { type: "integer", title: "快均线周期", default: 3, minimum: 1 },
              slow_window: { type: "integer", title: "慢均线周期", default: 5, minimum: 2 },
              qty: { type: "integer", title: "单笔下单股数", default: 100, minimum: 1 },
              price_offset_e4: { type: "integer", title: "委托价格偏移（万分之一元）", default: 0 },
              backoff_base_us: { type: "integer", title: "风控暂停初始退避（微秒）", default: 5_000_000, minimum: 0 },
              backoff_max_us: { type: "integer", title: "风控暂停最大退避（微秒）", default: 60_000_000, minimum: 0 },
              market_token: {
                anyOf: [{ type: "string" }, { type: "null" }],
                default: null,
                title: "行情接口令牌（可选）",
                "x-qgw-secret-ref": true,
              },
            },
          },
        },
      },
    };

    const minimalParams = { account: "acc_a", symbol: "600519.SH" };
    const vMin = validateParamsAgainstSchema(minimalParams, smaEntry, []);
    expect(vMin.errors).toEqual({});
    expect(vMin.envWarnings).toEqual({});

    // 显式传 null 给非可空可选字段仍必须报错（不弱化校验）
    const vNullNonNullable = validateParamsAgainstSchema(
      { account: "acc_a", symbol: "600519.SH", fast_window: null },
      smaEntry,
      [],
    );
    expect(vNullNonNullable.errors.fast_window).toContain("不可为空");

    // 省略必填字段仍必须报错
    const vMissingReq = validateParamsAgainstSchema({ account: "acc_a" }, smaEntry, []);
    expect(vMissingReq.errors.symbol).toContain("必填");

    // 编辑态渲染最小参数：不出现虚假必填报错，且占位符提示默认值
    const editMinHtml = renderToStaticMarkup(
      <StrategyConfigDialog
        mode="edit"
        existing={{
          sid: "s_sma_min",
          kind: "managed",
          state: "ACTIVE",
          current_rev: 1,
          effective_rev: 1,
          restorable_rev: 1,
          action_rev: 1,
          run_id: null,
          action: "none",
          auto_restore: false,
          auto_restore_version: 1,
          limits: {
            version: 1,
            max_daily_buy_notional_e4: null,
            max_open_orders: null,
            max_consecutive_rejects: null,
          },
          credential: { state: null, version: null },
          current_config: {
            kind: "managed",
            mode: "paper",
            entry: "strategies.sma_cross:SmaCrossStrategy",
            allowed_accounts: ["acc_a"],
            params: minimalParams,
          },
          effective_config: null,
        }}
        entries={[smaEntry]}
        availableAccounts={["acc_a"]}
        onClose={NOOP}
        onDone={NOOP}
      />,
    );
    expect(editMinHtml).toContain("快均线周期");
    expect(editMinHtml).toContain("留空使用默认：3");
    expect(editMinHtml).toContain("留空使用默认：100");
    expect(editMinHtml).not.toContain("该项为必填项，请填写有效值");
  });
});
