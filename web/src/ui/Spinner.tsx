import type { ReactNode } from "react";

export function Spinner(): ReactNode {
  return <span className="spinner" role="progressbar" aria-label="进行中" />;
}
