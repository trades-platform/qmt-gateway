import type { ReactNode } from "react";

import type { TagCheck } from "../../../api/types";
import { Dot } from "../../../ui/Dot";

/** 5 段中文微标签（1+1+3+5+1），title 保留英文段键。 */
const SEGMENTS: readonly { key: keyof TagCheck["segments"]; label: string; len: number }[] = [
  { key: "prefix", label: "前缀", len: 1 },
  { key: "node_id", label: "节点", len: 1 },
  { key: "day", label: "交易日", len: 3 },
  { key: "counter", label: "序号", len: 5 },
  { key: "check", label: "校验位", len: 1 },
];

/** 11 位 broker_tag 分段校验视图：Q|1|0AB|0001Z|7，期望标签 vs 柜台回声逐字符比对，不等处标红。 */
export function TagCheckView({ check }: { check: TagCheck }): ReactNode {
  const segs = check.segments;
  const expected = check.broker_tag;
  const echo = check.echoed_remark ?? "";
  const len = Math.max(expected.length, echo.length);
  const echoChars: { ch: string; ok: boolean }[] = [];
  for (let i = 0; i < len; i += 1) {
    echoChars.push({ ch: echo[i] ?? "·", ok: echo[i] !== undefined && echo[i] === expected[i] });
  }

  return (
    <div className="tag-check" title="broker_tag 分段校验：prefix|node_id|day|counter|check（1+1+3+5+1）">
      <div className="tag-segments" title="prefix|node_id|day|counter|check">
        {SEGMENTS.map((s, i) => (
          <span key={s.key} style={{ display: "contents" }}>
            {i > 0 && <span className="seg-sep">|</span>}
            <span className="tag-seg">
              <span className="tag-seg-k" title={`${s.key}（${s.len} 位）`}>
                {s.label}
              </span>
              <span className={`seg${check.length_ok ? "" : " bad"}`}>{segs[s.key] || "∅"}</span>
            </span>
          </span>
        ))}
      </div>
      <div className="tag-compare-row">
        <span className="tc-k" title="broker_tag">
          期望标签
        </span>
        <span className="tag-compare">
          {expected.split("").map((ch, i) => (
            <span key={i} className="ch">
              {ch}
            </span>
          ))}
        </span>
      </div>
      <div className="tag-compare-row">
        <span className="tc-k" title="echoed_remark">
          柜台回声
        </span>
        {echo === "" ? (
          <span className="err-text">（空 / 未回传）</span>
        ) : (
          <span className="tag-compare" title={`柜台回声: ${echo}`}>
            {echoChars.map((c, i) => (
              <span key={i} className={`ch${c.ok ? "" : " bad"}`}>
                {c.ch}
              </span>
            ))}
          </span>
        )}
      </div>
      <div className="tag-flags">
        <span className="status-inline" title="length_ok">
          <Dot tone={check.length_ok ? "ok" : "danger"} />
          <span>长度 (11位)</span>
        </span>
        <span className="status-inline" title="checksum_ok">
          <Dot tone={check.checksum_ok ? "ok" : "danger"} />
          <span>校验位有效</span>
        </span>
        <span className="status-inline" title="equal">
          <Dot tone={check.equal ? "ok" : "danger"} />
          <span>回声完全一致</span>
        </span>
        {check.broker_order_id && (
          <span title="broker_order_id">
            柜台合同号 <span className="tc-v">{check.broker_order_id}</span>
          </span>
        )}
      </div>
    </div>
  );
}
