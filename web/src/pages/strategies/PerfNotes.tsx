/* 「口径与覆盖」：按钮和浮层，须直接放在整行容器 `.perf-anchor` 里。 */

import { useCallback, useState, type ReactNode } from "react";

import type { PerfGroup, StrategiesPerformanceResp } from "../../api/strategies";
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

interface NotesProps {
  group: PerfGroup;
  data: StrategiesPerformanceResp;
  nameOf: (sid: string) => string;
}

function NotesBody({ group: g, data, nameOf }: NotesProps): ReactNode {
  const pnlOf = new Map(data.items.map((i) => [i.sid, i.pnl]));
  const mixed = g.perf.by_basis !== null;
  const annotate = useAnnotate([...g.excluded.map((x) => x.sid), ...g.untracked_sids].map(nameOf));
  const names = (sids: readonly string[]): string => annotate(sids.map(nameOf).join("、"));

  const left = new Set(g.excluded.map((x) => x.sid));
  const amounts = (["today", "total"] as const).map((m) => [m, g.pnl[`${m}_excluded_sids`]] as const);
  const differs = amounts.some(([, sids]) => sids.length !== left.size || sids.some((sid) => !left.has(sid)));

  const flags = flagsOf(g.perf);
  const sides = mixed ? BASES.map((b) => g.perf.by_basis![b].rates) : [g.perf.rates];
  const parts = mixed ? BASES.map((b) => g.perf.by_basis![b].coverage) : [g.perf.coverage];
  const included = new Set(parts.flatMap((c) => c?.sids ?? [])).size;
  const flowDays = Math.max(0, ...sides.map((r) => r?.window.flow_days ?? 0));
  const noLedger = data.not_running_with_capital.untracked_sids.length;

  return (
    <div className="perf-notes">
      <Section
        title="名单"
        lines={[
          `参与 ${included} 个策略。`,
          ...g.excluded.map(
            (x) =>
              `缺数未计入：${names([x.sid])}${mixed ? `（${BASIS_NAME[x.basis]}账户）` : ""}，${reasonCodeText(x.reason)}。`,
          ),
          ...g.untracked_sids.map(
            (sid) => `不统计：${names([sid])}，${reasonCodeText(pnlOf.get(sid)?.reasons[0] ?? null)}。`,
          ),
          mixed && "同时用两种账户的策略在两行里都算，所以两行的策略数之和可能大于总数。",
          noLedger > 0 && `${noLedger} 个未运行策略没有分账，不知道是否有资金。`,
        ]}
      />
      <Section
        title="金额与比率的名单不同"
        lines={
          differs
            ? [
                ...amounts.map(
                  ([m, sids]) =>
                    sids.length > 0 && `${m === "today" ? "今日" : "累计"}金额未计入：${names(sids)}。`,
                ),
                "金额按指标逐项排除缺数的策略，比率把缺数的策略整个排除。",
              ]
            : []
        }
      />
      <Section
        title="本次结果"
        lines={[
          ...FLAG_TEXT.map(([flag, text]) => flags.has(flag) && text),
          flags.has("flow_timing_assumed") && flowDays > 0 && `所选区间含 ${flowDays} 个资金进出日。`,
        ]}
      />
      <Section
        title="怎么算"
        lines={[
          "收益率按日连乘。当天转入的钱按开盘前到账算，转出的钱按收盘后离开算。",
          "资金在不同时间多少不同，所以收益金额和收益率可能一正一负，这是正确结果。",
          "回撤按每日收盘计算，不含盘中最低点。",
          "组合按当前名单回看，不是历史上每天实际在运行的策略。",
          "两融按买入额度计算，不是净资产收益率，未扣融资利息。",
        ]}
      />
    </div>
  );
}

export function PerfNotes(props: NotesProps): ReactNode {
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
      <Popover open={open} onClose={close} ariaLabel="口径与覆盖">
        <NotesBody {...props} />
      </Popover>
    </>
  );
}
