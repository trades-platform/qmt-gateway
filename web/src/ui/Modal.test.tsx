// @vitest-environment happy-dom
import { expect, it, vi } from "vitest";

import { mountDom } from "../test/dom";

import { Modal } from "./Modal";

it("点击遮罩不关闭弹窗，点击关闭按钮才关闭；提交中关闭按钮不可用", async () => {
  const onClose = vi.fn();
  const dom = await mountDom(
    <Modal title="新建策略" onClose={onClose}>
      <input />
    </Modal>,
  );
  await dom.click(dom.find(".modal-mask"));
  expect(onClose).not.toHaveBeenCalled();
  await dom.click(dom.find('[aria-label="关闭"]'));
  expect(onClose).toHaveBeenCalledTimes(1);
  await dom.unmount();

  const busy = await mountDom(
    <Modal title="新建策略" busy onClose={onClose}>
      <input />
    </Modal>,
  );
  await busy.click(busy.find('[aria-label="关闭"]'));
  expect(onClose).toHaveBeenCalledTimes(1);
  await busy.unmount();
});
