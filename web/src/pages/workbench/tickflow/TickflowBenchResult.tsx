import { useState, type ReactNode } from "react";

import type { TickflowBenchView } from "../../../api/tickflowBench";
import { fmtE4, fmtEpochMs, fmtEpochUs, fmtInt } from "../../../lib/format";
import { inferVolumeUnit } from "../../../lib/quoteFallback";
import { groupBenchErrors, summarizeBench } from "../../../lib/tickflowBench";
import { Dot } from "../../../ui/Dot";
import { Segmented } from "../../../ui/Segmented";
import { SymbolLabel } from "../../../ui/SymbolLabel";
import { SeqChart } from "../bench/SeqChart";
import { StatsGrid } from "../bench/StatsGrid";

function volumeText(volume: number | null, amountE4: number | null, lastE4: number | null): string {
  return volume === null ? "--" : `${fmtInt(volume)}（${inferVolumeUnit(amountE4, lastE4, volume)}）`;
}

/** 模式 4 右栏：结论、行情 / 五档各自的延时统计与逐笔图、逐标的对照。 */
export function TickflowBenchResult({ result }: { result: TickflowBenchView | null }): ReactNode {
  const [api, setApi] = useState<"quotes" | "depth">("quotes");
  const calls = result?.[api] ?? null;
  const summary = result && summarizeBench(result);
  const errors = result ? groupBenchErrors(result.errors) : [];

  return (
    <div className="wb-bench-right has-extra">
      <div className="panel">
        <div className="panel-head">
          {summary && result ? (
            <>
              <Dot tone={summary.tone} />
              <span className="title">{summary.text}</span>
              <span className="muted num">{fmtEpochUs(result.started_us, "datetime")}</span>
            </>
          ) : (
            <span className="title">测试结果</span>
          )}
          <span className="spacer" />
          <Segmented
            ariaLabel="统计接口"
            options={[
              { value: "quotes", label: "行情" },
              { value: "depth", label: "五档" },
            ]}
            value={api}
            onChange={setApi}
          />
          <span className="num">
            成功 {calls?.ok_count ?? "--"} · 失败 {calls?.error_count ?? "--"}
          </span>
        </div>
        {summary && (summary.notes.length > 0 || errors.length > 0) && (
          <ul className="tf-notes">
            {summary.notes.map((n) => (
              <li key={n}>{n}</li>
            ))}
            {errors.map((e) => (
              <li key={e.label}>
                {e.label} × {e.count}
                <span className="muted">（首次在第 {e.first} 次）</span>
              </li>
            ))}
          </ul>
        )}
      </div>
      <StatsGrid stats={calls?.stats ?? null} />
      <div className="panel">
        <div className="panel-head">
          <span className="title">逐笔延时</span>
          <span className="muted">含建立 HTTPS 连接，与备用期间的实际请求一致</span>
        </div>
        <div className="panel-body flush">
          <SeqChart
            samplesUs={calls?.samples_us ?? []}
            p50Us={calls?.stats?.p50_us ?? null}
            p99Us={calls?.stats?.p99_us ?? null}
          />
        </div>
      </div>
      <div className="panel">
        <div className="panel-head">
          <span className="title">行情对照</span>
          <span className="muted">成交量为原始值，括号内为按成交额推算的单位</span>
        </div>
        <div className="tf-samples">
          <table className="data-table">
            <thead>
              <tr>
                <th>标的</th>
                <th className="num">行情时间</th>
                <th className="num">TickFlow 最新价</th>
                <th className="num">TickFlow 成交量</th>
                <th>五档</th>
                <th className="num">QMT 最新价</th>
                <th className="num">QMT 成交量</th>
              </tr>
            </thead>
            <tbody>
              {(result?.samples ?? []).map((s) => (
                <tr key={s.symbol}>
                  <td>
                    <SymbolLabel symbol={s.symbol} />
                  </td>
                  <td className="num">{fmtEpochMs(s.exch_ts_ms, "datetime")}</td>
                  <td className="num">{fmtE4(s.last_e4)}</td>
                  <td className="num">{volumeText(s.raw_volume, s.amount_e4, s.last_e4)}</td>
                  <td>{s.bid_px_e4.length > 0 || s.ask_px_e4.length > 0 ? "有" : "无"}</td>
                  <td className="num">{fmtE4(s.qmt_last_e4)}</td>
                  <td className="num">{volumeText(s.qmt_volume, s.qmt_amount_e4, s.qmt_last_e4)}</td>
                </tr>
              ))}
            </tbody>
          </table>
          {(result?.samples.length ?? 0) === 0 && <div className="table-empty">暂无行情</div>}
        </div>
      </div>
    </div>
  );
}
