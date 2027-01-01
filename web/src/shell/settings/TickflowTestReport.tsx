import type { ReactNode } from "react";

import type { TickflowTestResult } from "../../api/systemSettings";
import { fmtE4, fmtEpochMs, fmtInt } from "../../lib/format";
import { describeTest, inferVolumeUnit } from "../../lib/quoteFallback";
import { Dot } from "../../ui/Dot";
import { SymbolLabel } from "../../ui/SymbolLabel";

/** 测试连接结果；附带两侧原始成交量，用于核对单位（股 / 手）。 */
export function TickflowTestReport({ result }: { result: TickflowTestResult }): ReactNode {
  const { tone, text } = describeTest(result);
  const s = result.sample;
  return (
    <div className="settings-test-report">
      <span className="status-inline">
        <Dot tone={tone} />
        <span>{text}</span>
        <span className="muted num">{result.latency_ms} ms</span>
      </span>
      {s !== null && (
        <table>
          <thead>
            <tr>
              <th>
                <SymbolLabel symbol={s.symbol} />
              </th>
              <th>最新价</th>
              <th>原始成交量</th>
              <th>推算单位</th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <td title={`行情时间 ${fmtEpochMs(s.exch_ts_ms, "datetime")}`}>TickFlow</td>
              <td>{fmtE4(s.last_e4)}</td>
              <td>{fmtInt(s.raw_volume)}</td>
              <td>{inferVolumeUnit(s.amount_e4, s.last_e4, s.raw_volume)}</td>
            </tr>
            <tr>
              <td>QMT</td>
              {s.qmt_last_e4 === null ? (
                <td colSpan={3} className="muted">
                  未订阅该标的，无法对照
                </td>
              ) : (
                <>
                  <td>{fmtE4(s.qmt_last_e4)}</td>
                  <td>{fmtInt(s.qmt_volume)}</td>
                  <td>{inferVolumeUnit(s.qmt_amount_e4, s.qmt_last_e4, s.qmt_volume)}</td>
                </>
              )}
            </tr>
          </tbody>
        </table>
      )}
    </div>
  );
}
