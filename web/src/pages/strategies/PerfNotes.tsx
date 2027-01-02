/* 「口径与覆盖」：按钮和浮层，须直接放在整行容器 `.perf-anchor` 里。 */

import { useCallback, useState, type ReactNode } from "react";

import type { PerfExcludedView, PerfGroup, StrategiesPerformanceResp } from "../../api/strategies";
import { useAnnotate } from "../../lib/symbolNames";
import { Popover } from "../../ui/Popover";

import { BASES, flagsOf } from "./perf";
import { reasonCodeText } from "./pnl";

const BASIS_NAME = { cash: "现金", credit_limit: "两融" } as const;

const FLAG_TEXT: readonly [string, string][] = [
  ["suspected_ex_rights", "有持仓疑似除权但还没有录入公司行为，今日收益可能不准。"],
  ["legacy_ledger", "有策略现在是模拟盘或只读，显示的是它以前实盘时的账本。"],
  ["rebased_capital", "更早的收盘价缺失，本金改用重新起算日的权益。"],
  ["gap_bridged", "有几天缺收盘价，这几天的收益合并计算；回撤在缺价处重新起算。"],
  ["flow_pairing_mismatch", "有划转记录两边对不上，已按外部资金进出计算。"],
  ["not_finalized", "最近一个交易日还没有日终确认，结果可能微调。"],
];

function Section({ title, lines }: { title: string; lines: readonly (string | false)[] }): ReactNode {
  const shown = lines.filter(Boolean);
  return (
    shown.length > 0 && (
      <section>
        <h4>{title}</h4>
        <ul>
          {shown.map((text, i) => (
            <li key={i}>{text}</li>
          ))}
        </ul>
      </section>
    )
  );
}

/** 浮层的内容；来自组合面板或历史回看。 */
export interface NotesSource {
  /** 单个策略不写名单和「按当前名单回看」 */
  single: boolean;
  /** 实际参与计算的策略数 */
  included: number;
  excluded: readonly PerfExcludedView[];
  /** 不统计的策略和原因 */
  untracked: readonly { sid: string; reason: string | null }[];
  /** 各项金额没有计入的策略 */
  amounts: readonly { label: string; sids: readonly string[] }[];
  mixed: boolean;
  flags: ReadonlySet<string>;
  flowDays: number;
  /** 未运行、也没有分账的策略数 */
  noLedger: number;
}

export function groupNotes(g: PerfGroup, data: StrategiesPerformanceResp): NotesSource {
  const sides = g.perf.by_basis ? BASES.map((b) => g.perf.by_basis![b]) : [g.perf];
  const pnlOf = new Map(data.items.map((i) => [i.sid, i.pnl]));
  return {
    single: false,
    included: new Set(sides.flatMap((p) => p.coverage?.sids ?? [])).size,
    excluded: g.excluded,
    untracked: g.untracked_sids.map((sid) => ({ sid, reason: pnlOf.get(sid)?.reasons[0] ?? null })),
    amounts: [
      { label: "今日", sids: g.pnl.today_excluded_sids },
      { label: "累计", sids: g.pnl.total_excluded_sids },
    ],
    mixed: g.perf.by_basis !== null,
    flags: flagsOf(g.perf),
    flowDays: Math.max(0, ...sides.map((p) => p.rates?.window.flow_days ?? 0)),
    noLedger: data.not_running_with_capital.untracked_sids.length,
  };
}

interface NotesProps {
  source: NotesSource;
  nameOf: (sid: string) => string;
}

function NotesBody({ source: s, nameOf }: NotesProps): ReactNode {
  const annotate = useAnnotate([...s.excluded, ...s.untracked].map((x) => nameOf(x.sid)));
  const names = (sids: readonly string[]): string => annotate(sids.map(nameOf).join("、"));
  const left = new Set(s.excluded.map((x) => x.sid));
  const differs = s.amounts.some(({ sids }) => sids.length !== left.size || sids.some((sid) => !left.has(sid)));
  return (
    <div className="perf-notes">
      <Section
        title="名单"
        lines={[
          !s.single && `参与 ${s.included} 个策略。`,
          ...s.excluded.map(
            (x) =>
              `缺数未计入：${names([x.sid])}${s.mixed ? `（${BASIS_NAME[x.basis]}账户）` : ""}，${reasonCodeText(x.reason)}。`,
          ),
          ...s.untracked.map((x) => `不统计：${names([x.sid])}${x.reason ? `，${reasonCodeText(x.reason)}` : ""}。`),
          !s.single && s.mixed && "同时用两种账户的策略在两行里都算，所以两行的策略数之和可能大于总数。",
          s.noLedger > 0 && `${s.noLedger} 个未运行策略没有分账，不知道是否有资金。`,
        ]}
      />
      <Section
        title="金额与比率的名单不同"
        lines={
          differs
            ? [
                ...s.amounts.map(({ label, sids }) => sids.length > 0 && `${label}金额未计入：${names(sids)}。`),
                "金额按指标逐项排除缺数的策略，比率把缺数的策略整个排除。",
              ]
            : []
        }
      />
      <Section
        title="本次结果"
        lines={[
          ...FLAG_TEXT.map(([flag, text]) => s.flags.has(flag) && text),
          s.flags.has("flow_timing_assumed") && s.flowDays > 0 && `所选区间含 ${s.flowDays} 个资金进出日。`,
        ]}
      />
      <Section
        title="怎么算"
        lines={[
          "收益率按日连乘。当天转入的钱按开盘前到账算，转出的钱按收盘后离开算。",
          "资金在不同时间多少不同，所以收益金额和收益率可能一正一负，这是正确结果。",
          "年化收益率把区间收益率按自然日数折算到 365 天，只算到收盘；没有资金的日子也计入天数，不足 120 天不折算。",
          "年化旁边写的是实际天数。未满一年的年化是推算，不是已经实现的收益，也不是预测。",
          !s.single && "组合的年化按组合净值计算，不是各策略年化的平均。",
          "回撤按每日收盘计算，不含盘中最低点。",
          !s.single && "组合按当前名单回看，不是历史上每天实际在运行的策略。",
          "两融按买入额度计算，不是净资产收益率，未扣融资利息。",
        ]}
      />
    </div>
  );
}

export function PerfNotes({ align, ...props }: NotesProps & { align?: "left" | "right" }): ReactNode {
  const [open, setOpen] = useState(false);
  const close = useCallback(() => setOpen(false), []);
  return (
    <>
      <button
        type="button"
        className="link-btn"
        aria-haspopup="dialog"
        aria-expanded={open}
        onClick={() => setOpen((v) => !v)}
      >
        口径与覆盖
      </button>
      <Popover open={open} onClose={close} align={align} ariaLabel="口径与覆盖">
        <NotesBody {...props} />
      </Popover>
    </>
  );
}
