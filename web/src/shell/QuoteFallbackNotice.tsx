import type { ReactNode } from "react";

import type { QuoteFallbackHealth } from "../api/types";
import { fmtEpochUs } from "../lib/format";
import { standbyNotice } from "../lib/quoteFallback";
import { Dot } from "../ui/Dot";

/** 顶栏下方的全宽提示：备用行情生效（实盘下单暂停）期间常驻，点击查看详情。 */
export function QuoteFallbackNotice({
  status,
  onOpen,
}: {
  status: QuoteFallbackHealth;
  onOpen: () => void;
}): ReactNode {
  const notice = standbyNotice(status);
  if (notice === null) return null;
  return (
    <div className={`shell-notice shell-notice-${notice.tone}`} role="status">
      <button type="button" onClick={onOpen}>
        <Dot tone={notice.tone} />
        <strong>{notice.text}</strong>
        {status.since_us !== null && <span className="num">{fmtEpochUs(status.since_us, "time")} 起</span>}
        <span className="shell-notice-link">查看详情</span>
      </button>
    </div>
  );
}
