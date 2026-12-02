import type { ReactNode } from "react";

import type { TagCheck } from "../../../api/types";
import { Dot } from "../../../ui/Dot";

/** 11 位 broker_tag 分段校验视图：Q|1|0AB|0001Z|7（1+1+3+5+1），不等处标红。 */
export function TagCheckView({ check }: { check: TagCheck }): ReactNode {
  const segs = check.segments;
  const echo = check.echoed_remark ?? "";

  // 期望串与回声串逐字符比对
  const expected = check.broker_tag;
  const chars: { ch: string; ok: boolean }[] = [];
  const len = Math.max(expected.length, echo.length);
  for (let i = 0; i < len; i += 1) {
    chars.push({ ch: expected[i] ?? echo[i] ?? "", ok: expected[i] !== undefined && expected[i] === echo[i] });
  }

  return (
    <div className="tag-check">
      <div className="tag-segments" title="prefix|node_id|day|counter|check">
        {[segs.prefix, segs.node_id, segs.day, segs.counter, segs.check].map((s, i) => (
          <span key={i} style={{ display: "contents" }}>
            {i > 0 && <span className="seg-sep">|</span>}
            <span className={`seg${check.length_ok ? "" : " bad"}`}>{s || "∅"}</span>
          </span>
        ))}
      </div>
      <div className="tag-compare" title={`柜台回声: ${echo || "（空）"}`}>
        {chars.map((c, i) => (
          <span key={i} className={`ch${c.ok ? "" : " bad"}`}>
            {c.ch}
          </span>
        ))}
      </div>
      <div className="tag-flags">
        <span className="status-inline">
          <Dot tone={check.length_ok ? "ok" : "danger"} />
          <span>长度</span>
        </span>
        <span className="status-inline">
          <Dot tone={check.checksum_ok ? "ok" : "danger"} />
          <span>校验位</span>
        </span>
        <span className="status-inline">
          <Dot tone={check.equal ? "ok" : "danger"} />
          <span>回声一致</span>
        </span>
        {check.broker_order_id && <span>broker_order_id={check.broker_order_id}</span>}
      </div>
    </div>
  );
}
