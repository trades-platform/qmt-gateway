import { useState, type FormEvent, type ReactNode } from "react";

import { setToken } from "../api/client";
import { Button } from "../ui/Button";

/**
 * 401 / 无令牌时的令牌录入模态。令牌存 sessionStorage["qgw.token"]。
 */
export function TokenGate({ onDone }: { onDone: () => void }): ReactNode {
  const [value, setValue] = useState("");
  const [error, setError] = useState<string | null>(null);

  const submit = (e: FormEvent): void => {
    e.preventDefault();
    const token = value.trim();
    if (token.length === 0) {
      setError("请输入访问令牌");
      return;
    }
    setToken(token);
    setError(null);
    onDone();
  };

  return (
    <div className="token-gate-mask">
      <div className="token-gate" role="dialog" aria-modal="true" aria-label="访问令牌">
        <h2>需要访问令牌</h2>
        <p>
          服务端启用了 Bearer 鉴权。请粘贴启动日志中打印的令牌（
          <span className="num">#token=…</span> 链接会自动填入）。
        </p>
        <form onSubmit={submit}>
          <input
            type="password"
            autoFocus
            placeholder="QGW_WEB_TOKEN"
            value={value}
            onChange={(e) => setValue(e.target.value)}
          />
          <Button variant="primary" type="submit">
            进入
          </Button>
        </form>
        {error && <p className="err-text">{error}</p>}
      </div>
    </div>
  );
}
