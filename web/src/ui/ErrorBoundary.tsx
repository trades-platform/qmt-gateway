import { Component, type ReactNode } from "react";

import { Button } from "./Button";

interface Props {
  /** 出错区域的名称，用于提示 */
  name: string;
  children: ReactNode;
}

/** 把渲染错误限制在这一块区域内；换内容时用 key 重建。 */
export class ErrorBoundary extends Component<Props, { error: Error | null }> {
  state: { error: Error | null } = { error: null };

  static getDerivedStateFromError(error: unknown): { error: Error } {
    return { error: error instanceof Error ? error : new Error(String(error)) };
  }

  render(): ReactNode {
    const { error } = this.state;
    if (!error) return this.props.children;
    return (
      <div className="banner banner-danger" role="alert">
        「{this.props.name}」显示出错：{error.message}{" "}
        <Button size="sm" onClick={() => this.setState({ error: null })}>
          重试
        </Button>
      </div>
    );
  }
}
