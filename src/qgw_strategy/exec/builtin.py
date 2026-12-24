"""Built-in execution policies: ``builtin:limit`` and ``builtin:passive_then_chase`` (doc §6.1, §6.4)."""

from __future__ import annotations

from typing import Annotated, Literal

import msgspec

from qgw_strategy.api import ChildOrderView, Params, QuoteView
from qgw_strategy.exec.api import ExecPolicy, ExecValidationError, PolicyContext


class LimitParams(Params, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Parameters for ``builtin:limit`` (direct limit / top-of-book placement with optional timeout)."""

    price: Annotated[
        Literal["limit", "bid1", "ask1", "last"],
        msgspec.Meta(
            title="挂单定价方式",
            description="limit 使用母单保护价；bid1/ask1/last 按实时行情对应价位挂单",
        ),
    ] = "limit"
    timeout_s: Annotated[
        Annotated[int, msgspec.Meta(ge=1, le=14400)] | None,
        msgspec.Meta(
            title="超时自动撤单（秒）",
            description="连续竞价下超时未完全成交则撤单过期；留空则沿用母单 TTL 预算",
        ),
    ] = None
    max_slippage_bp: Annotated[
        Annotated[int, msgspec.Meta(ge=0, le=1000)] | None,
        msgspec.Meta(
            title="最大滑点保护（基点）",
            description="相对首笔参考价允许的最大滑点，留空表示不额外限制",
        ),
    ] = None
    no_quote: Annotated[
        Literal["wait", "fail"],
        msgspec.Meta(
            title="无有效行情处理",
            description="行情缺失或陈旧时继续等待还是直接失败",
        ),
    ] = "wait"


class LimitPolicy(ExecPolicy):
    """Direct limit order placement with optional continuous-auction timeout."""

    Params = LimitParams
    name = "保护价直挂（Limit）"

    async def on_start(self, pc: PolicyContext) -> None:
        await self._try_place(pc)

    async def _resolve_price(self, pc: PolicyContext) -> int | None:
        p: LimitParams = pc.params
        if p.price == "limit":
            if pc.parent.limit_price_e4 is None or pc.parent.limit_price_e4 <= 0:
                pc.finish("FAILED", "missing_limit_price")
                return None
            return pc.parent.limit_price_e4

        q = pc.quote()
        if q is None:
            return None
        if p.price == "bid1":
            return q.bid1_e4 if (q.bid1_e4 is not None and q.bid1_e4 > 0) else None
        if p.price == "ask1":
            return q.ask1_e4 if (q.ask1_e4 is not None and q.ask1_e4 > 0) else None
        return q.last_price_e4 if q.last_price_e4 > 0 else None

    async def _try_place(self, pc: PolicyContext) -> None:
        if pc.parent.is_terminal or pc.parent.open_child_qty > 0 or pc.remaining_qty() <= 0:
            return
        p: LimitParams = pc.params
        px = await self._resolve_price(pc)
        if pc.parent.is_terminal:
            return
        if px is None:
            if p.no_quote == "fail":
                pc.finish("FAILED", "no_valid_quote")
            else:
                pc.state["waiting_quote"] = True
                pc.set_timer("retry_quote", 1.0)
            return

        pc.state["waiting_quote"] = False
        pc.clear_timer("retry_quote")
        ref = await pc.place_child(px)
        if ref is not None and not pc.parent.is_terminal:
            if p.timeout_s is not None:
                pc.set_timer("timeout", float(p.timeout_s))

    async def on_quote(self, pc: PolicyContext, q: QuoteView) -> None:
        if pc.state.get("waiting_quote") and pc.parent.open_child_qty == 0 and pc.remaining_qty() > 0:
            await self._try_place(pc)

    async def on_timer(self, pc: PolicyContext, name: str) -> None:
        if name == "retry_quote":
            await self._try_place(pc)
        elif name == "timeout" and not pc.parent.is_terminal:
            pc.finish("EXPIRED", "limit_timeout")

    async def on_child(self, pc: PolicyContext, child: ChildOrderView) -> None:
        if pc.parent.filled_qty >= pc.parent.qty:
            pc.finish("DONE", "filled")


class PassiveThenChaseParams(Params, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Parameters for ``builtin:passive_then_chase`` (passive bid1/ask1 -> wait -> chase opposite side)."""

    wait_s: Annotated[
        int,
        msgspec.Meta(
            title="挂单等待秒数",
            description="连续竞价下等待多久未成即撤单改价",
            ge=1,
            le=300,
        ),
    ] = 10
    max_chases: Annotated[
        int,
        msgspec.Meta(
            title="最大追价次数",
            description="单笔母单允许撤单改价的次数上限",
            ge=0,
            le=10,
        ),
    ] = 2
    chase_to: Annotated[
        Literal["opposite_best", "opposite_best_plus_ticks"],
        msgspec.Meta(
            title="追价目标价位",
            description="追价时挂对手一档，或按对手一档加偏移跳数",
        ),
    ] = "opposite_best"
    extra_ticks: Annotated[
        int,
        msgspec.Meta(
            title="追价偏移（跳）",
            description="追对手价时额外让价的最小变动价位数",
            ge=0,
            le=5,
        ),
    ] = 0
    min_reprice_interval_s: Annotated[
        int,
        msgspec.Meta(
            title="最小改价间隔（秒）",
            description="两次撤单改价之间的最小间隔（防撤单风暴）",
            ge=1,
            le=300,
        ),
    ] = 3
    max_slippage_bp: Annotated[
        int,
        msgspec.Meta(
            title="最大滑点保护（基点）",
            description="相对首笔参考价允许的最大滑点，50 表示 0.50%",
            ge=0,
            le=500,
        ),
    ] = 50
    chase_to_limit: Annotated[
        bool,
        msgspec.Meta(
            title="涨跌停时挂板价",
            description="无对手盘一档时是否回退挂涨跌停价",
        ),
    ] = False
    no_quote: Annotated[
        Literal["wait", "fail"],
        msgspec.Meta(
            title="无有效行情处理",
            description="行情缺失或陈旧时继续等待还是直接失败",
        ),
    ] = "wait"


class PassiveThenChasePolicy(ExecPolicy):
    """Post passively at bid1 (BUY) / ask1 (SELL), then cancel and chase opposite side after ``wait_s``."""

    Params = PassiveThenChaseParams
    name = "先挂后追（防滑点）"

    async def on_start(self, pc: PolicyContext) -> None:
        pc.state.setdefault("chases", 0)
        pc.state.setdefault("want_chase", False)
        pc.state.setdefault("waiting_quote", False)
        await self._place_passive(pc)

    async def _place_passive(self, pc: PolicyContext) -> None:
        if pc.parent.is_terminal or pc.parent.open_child_qty > 0 or pc.remaining_qty() <= 0:
            return
        p: PassiveThenChaseParams = pc.params
        q = pc.quote()
        px = (q.bid1_e4 if pc.parent.side == "BUY" else q.ask1_e4) if q is not None else None
        if px is None or px <= 0:
            if p.no_quote == "fail":
                pc.finish("FAILED", "no_valid_quote")
            else:
                pc.state["waiting_quote"] = True
                pc.state["wait_stage"] = "passive"
                pc.set_timer("retry_quote", 1.0)
            return

        pc.state["waiting_quote"] = False
        pc.clear_timer("retry_quote")
        ref = await pc.place_child(px)
        if ref is not None and not pc.parent.is_terminal:
            pc.set_timer("chase", float(p.wait_s))

    async def _place_chase(self, pc: PolicyContext) -> None:
        if pc.parent.is_terminal or pc.parent.open_child_qty > 0 or pc.remaining_qty() <= 0:
            return
        p: PassiveThenChaseParams = pc.params
        chases = int(pc.state.get("chases", 0))
        if chases >= p.max_chases:
            pc.finish("EXPIRED", "max_chases_reached")
            return

        q = pc.quote()
        if q is None:
            if p.no_quote == "fail":
                pc.finish("FAILED", "no_valid_quote")
            else:
                pc.state["waiting_quote"] = True
                pc.state["wait_stage"] = "chase"
                pc.set_timer("retry_quote", 1.0)
            return

        inst = pc.instrument()
        opp = q.ask1_e4 if pc.parent.side == "BUY" else q.bid1_e4
        if opp is None or opp <= 0:
            if p.chase_to_limit:
                opp = inst.up_limit_e4 if pc.parent.side == "BUY" else inst.down_limit_e4
                if opp is None or opp <= 0:
                    pc.finish("EXPIRED", "limit_locked_no_opposite_quote")
                    return
            else:
                pc.finish("EXPIRED", "limit_locked_no_opposite_quote")
                return

        ticks = p.extra_ticks
        if p.chase_to == "opposite_best_plus_ticks" and ticks == 0:
            ticks = 1
        delta = ticks * inst.price_tick_e4
        px = (opp + delta) if pc.parent.side == "BUY" else (opp - delta)

        pc.state["waiting_quote"] = False
        pc.clear_timer("retry_quote")
        ref = await pc.place_child(px)
        if ref is not None:
            pc.state["chases"] = chases + 1
            if not pc.parent.is_terminal:
                next_wait = max(float(p.wait_s), float(p.min_reprice_interval_s))
                pc.set_timer("chase", next_wait)
        elif not pc.parent.is_terminal and pc.parent.state == "WORKING":
            pc.state["waiting_quote"] = True
            pc.state["wait_stage"] = "chase"
            pc.set_timer("retry_quote", 1.0)

    async def on_quote(self, pc: PolicyContext, q: QuoteView) -> None:
        if not pc.state.get("waiting_quote") or pc.parent.open_child_qty > 0 or pc.remaining_qty() <= 0:
            return
        if pc.state.get("wait_stage") == "chase":
            await self._place_chase(pc)
        else:
            await self._place_passive(pc)

    async def on_timer(self, pc: PolicyContext, name: str) -> None:
        if name == "retry_quote":
            if pc.state.get("wait_stage") == "chase":
                await self._place_chase(pc)
            else:
                await self._place_passive(pc)
        elif name == "chase" and pc.parent.open_child_qty > 0:
            pc.state["want_chase"] = True
            await pc.cancel_all_children()

    async def on_child(self, pc: PolicyContext, child: ChildOrderView) -> None:
        if pc.parent.filled_qty >= pc.parent.qty:
            pc.finish("DONE", "filled")
            return
        # Wait until ALL open children settle with unproven_qty == 0 before consuming want_chase (I2).
        if not child.is_terminal or child.unproven_qty > 0 or pc.parent.open_child_qty > 0:
            return
        if not pc.state.pop("want_chase", False):
            return
        await self._place_chase(pc)


BUILTIN_POLICIES: dict[str, type[ExecPolicy]] = {
    "builtin:limit": LimitPolicy,
    "builtin:passive_then_chase": PassiveThenChasePolicy,
}


def resolve_builtin_policy(entry: str) -> type[ExecPolicy]:
    """Resolve a ``builtin:<name>`` policy class or raise ``ExecValidationError``."""
    cls = BUILTIN_POLICIES.get(entry)
    if cls is None:
        raise ExecValidationError(f"unknown execution policy: {entry!r}")
    return cls


__all__ = [
    "BUILTIN_POLICIES",
    "LimitParams",
    "LimitPolicy",
    "PassiveThenChaseParams",
    "PassiveThenChasePolicy",
    "resolve_builtin_policy",
]
