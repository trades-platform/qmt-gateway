"""Order desk: intents, verified rounds, unknown outcomes, settlement, integrity halts and submission rules."""

from __future__ import annotations

import json
from collections.abc import Awaitable, Callable
from typing import Any

import msgspec
import pytest

from qgw_strategy.api import (
    FreezeView,
    InstrumentView,
    OrderQueryResult,
    OrderRef,
    OrderRejected,
    QuoteView,
    RiskPausedError,
    SessionGeneration,
    UnprovenView,
)
from qgw_strategy.testing import FakeBroker, InMemoryStateStore, NullLogger, PaperBroker, make_test_context
from strategies._common.desk import INTENTS_KEY, Desk, Fill, Placement, Round

ACC = "acc_sim"
SYM = "510300.SH"
TODAY = "20251222"
TOMORROW = "20251223"
INST = InstrumentView(symbol=SYM, exchange="SH", price_tick=0.001, up_limit=4.4, down_limit=3.6)
S = 1_000_000


class _Killed(BaseException):
    """The process dies here: nothing after this point runs or is saved."""


class _Store(InMemoryStateStore):
    """Keeps what a restart would find; ``fail`` breaks the next saves, ``kill`` dies instead of saving."""

    def __init__(self, disk: dict[str, Any]) -> None:
        super().__init__(json.loads(json.dumps(disk)))
        self.disk = disk
        self.fail = 0
        self.kill = False

    def save(self) -> None:
        if self.kill:
            raise _Killed
        if self.fail:
            self.fail -= 1
            raise OSError("disk full")
        super().save()
        self.disk = json.loads(json.dumps(self.data))


class _Broker(FakeBroker):
    def __init__(self, **kw: Any) -> None:
        super().__init__(auto_fill=False, **kw)
        self.sent: list[str] = []
        self.reads: list[str] = []
        self.kill_place: str = ""

    async def place(self, *args: Any, cid: str | None = None, **kw: Any) -> OrderRef:
        if self.kill_place == "before":
            raise _Killed
        self.sent.append(cid or "")
        ref = await super().place(*args, cid=cid, **kw)
        if self.kill_place == "after":
            raise _Killed
        return ref

    async def _before_read(self, method: str) -> None:
        self.reads.append(method)
        await super()._before_read(method)


class _Rig:
    def __init__(self, held: int = 0, *, mode: Any = "live") -> None:
        self.broker: Any = _Broker()
        self.mode = mode
        self.fills: list[Fill] = []
        self.drifts: list[tuple[int, str]] = []
        self.log = NullLogger()
        self.store = _Store({})
        if held:
            self.hold(held)
        self.start()

    def hold(self, qty: int) -> None:
        self.broker.set_position(ACC, SYM, total_qty=qty, sellable_qty=qty)

    def start(self) -> None:
        """Start (again) from what was saved last."""
        self.store = _Store(self.store.disk)
        ctx: Any = make_test_context("s", None, self.broker, mode=self.mode)
        ctx.state, ctx.log = self.store, self.log
        self.desk = Desk(
            ctx,
            account=ACC,
            symbol=SYM,
            prefix="t-1",
            on_fill=self.fills.append,
            on_drift=lambda shares, day: self.drifts.append((shares, day)),
        )

    async def round(self) -> Round:
        return await self.desk.reconcile()

    async def ready(self) -> None:
        r = await self.desk.reconcile()
        assert r.ready, r.reason

    async def buy(self, qty: int = 500, price: float = 4.0, binding: Any = None, **kw: Any) -> Placement:
        return await self.order("BUY", qty, price, binding, **kw)

    async def sell(self, qty: int = 500, price: float = 4.1, binding: Any = None, **kw: Any) -> Placement:
        return await self.order("SELL", qty, price, binding, **kw)

    async def order(self, side: Any, qty: int, price: float, binding: Any = None, *, last: float = 4.05) -> Placement:
        return await self.desk.place(
            side, qty, price, tick=0.001, instrument=INST, last_price=last, binding=binding
        )

    async def opened(self, side: str = "BUY", **kw: Any) -> str:
        """Place one accepted order after a ready round and return its id."""
        await self.ready()
        placed = await (self.buy(**kw) if side == "BUY" else self.sell(**kw))
        assert placed.cid and not placed.reason, placed.reason
        return placed.cid

    def uid(self, cid: str) -> int:
        return int(self.broker._by_cid[cid])

    def order_of(self, cid: str) -> Any:
        return self.broker._orders[self.uid(cid)]

    def levels(self, level: str) -> list[str]:
        return [msg for lv, msg, _f in self.log.records if lv == level]


# ------------------------------------------------------------------ intents


async def test_order_is_sent_only_after_its_intent_was_saved() -> None:
    rig = _Rig()
    await rig.ready()
    rig.store.fail = 1
    placed = await rig.buy()
    assert placed.cid is None and rig.broker.sent == [] and rig.desk.orders == []

    await rig.ready()
    rig.broker.fail_next_place("not_sent")
    assert (await rig.buy()).cid is None
    assert rig.desk.orders == [] and json.dumps(rig.store.disk).count('"cid"') == 0
    assert (await rig.buy()).cid is None  # one attempt per side and round

    binding: dict[str, Any] = {"target": -1, "path": [1, {"x": None}], "note": "格"}
    given = json.loads(json.dumps(binding))
    cid = await rig.opened(binding=given)
    given["path"].append("changed by the caller")
    assert rig.desk.orders[0].binding == binding
    assert len(set(rig.broker.sent)) == len(rig.broker.sent) == 2 and cid == rig.broker.sent[-1]
    rig.start()
    assert [(o.cid, o.binding) for o in rig.desk.orders] == [(cid, binding)]


async def test_any_other_failure_leaves_the_outcome_unknown_and_blocks_both_sides() -> None:
    rig = _Rig(1000)
    await rig.ready()
    rig.broker.inject_error = ConnectionError("reset by peer")
    placed = await rig.buy()
    assert placed == Placement("t-1-1", "outcome unknown")
    rig.broker.inject_error = None
    assert (await rig.sell()).cid is None
    r = await rig.round()
    assert not r.ready and "t-1-1" in r.reason
    assert (await rig.sell()).cid is None and rig.broker.sent == ["t-1-1"]


async def test_killed_at_any_point_around_a_request_never_sends_twice() -> None:
    for point in ("before", "after", "on_result_save"):
        rig = _Rig()
        await rig.ready()
        if point == "on_result_save":
            original = rig.broker.place

            async def place_then_die(*args: Any, **kw: Any) -> OrderRef:
                ref = await original(*args, **kw)
                rig.store.kill = True
                return ref

            rig.broker.place = place_then_die
        else:
            rig.broker.kill_place = point
        with pytest.raises(_Killed):
            await rig.buy(binding="b")
        rig.broker.kill_place = ""
        if point == "on_result_save":
            rig.broker.place = original

        rig.start()
        r = await rig.round()
        arrived = point != "before"
        assert r.ready is arrived and len(rig.broker.sent) == int(arrived), point
        assert (await rig.buy()).cid is None, point
        if not arrived:
            rig.broker.complete_resync()  # a restart confirms a new takeover
            await rig.ready()
            assert (await rig.buy()).cid == "t-1-2"
        else:
            await rig.broker.fill_order(1)
            rig.store.kill = True
            with pytest.raises(_Killed):  # settled in memory, lost with the process
                await rig.round()
            rig.fills.clear()
            rig.start()
            await rig.ready()
            assert [(f.cid, f.qty, f.binding) for f in rig.fills] == [("t-1-1", 500, "b")], point
            assert rig.desk.book_qty == 500
        assert len(set(rig.broker.sent)) == len(rig.broker.sent), point


# ------------------------------------------------------------------ verified rounds


async def test_reads_at_different_watermarks_are_never_settled() -> None:
    rig = _Rig()
    cid = await rig.opened()
    other = OrderRef(account=ACC, cid=cid, order_uid=rig.uid(cid))

    def fill_between_reads() -> None:
        rig.broker.before_next_query("account_snapshot", lambda: rig.broker.fill_order(other.order_uid, qty=100))

    fill_between_reads()
    rig.broker.reads.clear()
    await rig.ready()  # read again at once, and only that attempt counts
    assert rig.broker.reads.count("account_snapshot") == 2
    assert rig.drifts == [] and rig.desk.orders[0].filled == 100

    for _ in range(3):
        fill_between_reads()
    r = await rig.round()
    assert (r.ready, r.snapshot) == (False, None) and "while reading" in r.reason
    assert rig.desk.orders[0].filled == 100 and (await rig.sell()).cid is None
    assert rig.order_of(cid).state == "CANCELLED"  # pulled while nothing can be verified


async def test_takeover_change_or_a_missing_page_voids_the_round() -> None:
    rig = _Rig()
    cid = await rig.opened()
    for _ in range(3):
        rig.broker.before_next_query("account_snapshot", rig.broker.complete_resync)
    r = await rig.round()
    assert not r.ready and "takeover changed" in r.reason

    rig = _Rig()
    cid = await rig.opened()
    full = rig.broker.query_open_orders

    async def without_last_page(account: str) -> OrderQueryResult:
        return msgspec.structs.replace(await full(account), orders=())

    rig.broker.query_open_orders = without_last_page
    r = await rig.round()
    assert not r.ready and "disagree" in r.reason and rig.fills == []
    assert rig.desk.orders[0].cid == cid

    not_ready = _Rig()
    not_ready.broker.set_ready(ACC, False)
    assert not (await not_ready.round()).ready
    not_ready.broker.set_ready(ACC, True)
    not_ready.broker.trading_day = lambda: TOMORROW  # the account has not moved to the new day yet
    assert not (await not_ready.round()).ready


async def test_without_known_ids_no_id_query_is_sent() -> None:
    rig = _Rig()
    await rig.ready()
    assert rig.broker.reads == ["query_open_orders", "account_snapshot"]


async def test_more_ids_than_one_query_takes_are_split() -> None:
    rig = _Rig()
    batches: list[int] = []
    query = rig.broker.query_orders_by_cids

    async def counted(account: str, cids: Any) -> OrderQueryResult:
        batches.append(len(cids))
        return await query(account, cids)

    rig.broker.query_orders_by_cids = counted
    for _ in range(101):
        cid = await rig.opened(qty=100)
        await rig.broker.cancel(rig.order_of(cid).ref)
    batches.clear()
    await rig.ready()
    assert batches == [100, 1]


async def test_unmanaged_order_is_cancelled_and_blocks_until_it_ended() -> None:
    rig = _Rig()
    await rig.broker.place(ACC, "510500.SH", "BUY", 100, price=4.0, cid="other-symbol")
    ref = await rig.broker.place(ACC, SYM, "BUY", 100, price=4.0, cid="stray")
    rig.broker.fail_next_cancel("timeout_lost")
    for _ in range(2):  # not cancelled again right away
        assert not (await rig.round()).ready
    assert not rig.broker._orders[ref.order_uid].is_terminal
    rig.broker.advance_us(31 * S)
    assert not (await rig.round()).ready
    await rig.ready()
    assert rig.broker._orders[ref.order_uid].state == "CANCELLED"
    assert not rig.broker._orders[1].is_terminal


async def test_without_a_watermark_two_equal_reads_are_needed() -> None:
    rig = _Rig()
    rig.broker.watermark_available = False
    cid = await rig.opened()
    rig.broker.reads.clear()
    await rig.ready()
    assert rig.broker.reads.count("query_open_orders") == rig.broker.reads.count("account_snapshot") == 2
    for _ in range(3):
        rig.broker.before_next_query("account_snapshot", lambda: None)
        rig.broker.before_next_query("account_snapshot", lambda: rig.broker.fill_order(rig.uid(cid), qty=100))
    r = await rig.round()
    assert not r.ready and rig.desk.orders[0].filled == 0 and rig.drifts == []


async def test_without_a_watermark_any_change_of_the_account_is_read_again() -> None:
    def spend(rig: _Rig) -> None:
        rig.broker._cash[ACC] -= 10_000

    def revise(rig: _Rig) -> None:
        rig.broker._version[ACC] += 1

    changes: dict[str, Callable[[_Rig], Any]] = {
        "frozen": lambda rig: rig.broker.set_frozen(ACC, []),
        "ready": lambda rig: rig.broker.set_ready(ACC, True),
        "trading_day": lambda rig: rig.broker.start_trading_day(TOMORROW),
        "cash": spend,
        "version": revise,
    }
    for name, change in changes.items():
        rig = _Rig()
        rig.broker.watermark_available = False
        if name == "frozen":
            rig.broker.set_frozen(ACC, [FreezeView(symbol=SYM, side="BUY", reason="ops")])
            rig.broker._version[ACC] -= 1  # seen on its own, without the version giving it away
        if name == "ready":
            rig.broker.set_ready(ACC, False)

        def between(rig: _Rig = rig, change: Callable[[_Rig], Any] = change, name: str = name) -> Any:
            result = change(rig)
            if name == "frozen":
                rig.broker._version[ACC] -= 1
            return result

        rig.broker.before_next_query("account_snapshot", lambda: None)
        rig.broker.before_next_query("account_snapshot", between)
        await rig.ready()
        assert rig.broker.reads.count("account_snapshot") == 4, name


async def test_failed_query_is_not_an_empty_result() -> None:
    rig = _Rig()
    await rig.ready()
    rig.broker.fail_next_place("timeout_lost")
    await rig.buy()
    await rig.round()
    rig.broker.complete_resync()
    for method in ("query_open_orders", "query_orders_by_cids", "account_snapshot"):
        rig.broker.fail_next_query(method)
        r = await rig.round()
        assert not r.ready and r.snapshot is None, method
        assert [o.state for o in rig.desk.orders] == ["unknown"], method
    await rig.ready()
    assert rig.desk.orders == []


async def test_unproven_order_blocks_today_and_halts_tomorrow() -> None:
    rig = _Rig(1000)
    cid = await rig.opened("SELL")
    await rig.broker.fill_order(rig.uid(cid), qty=200)
    await rig.broker.cancel(rig.order_of(cid).ref)
    unproven = UnprovenView(order_uid=rig.uid(cid), symbol=SYM, side="SELL", qty=300)
    rig.broker.set_unproven(ACC, [unproven])
    rig.hold(700)  # the ledger may already contain shares the order does not show yet
    r = await rig.round()
    assert not r.ready and "unproven" in r.reason and rig.fills == [] and rig.drifts == []

    rig.hold(800)
    rig.broker.set_unproven(ACC, [])
    await rig.ready()
    assert [(f.qty, f.late) for f in rig.fills] == [(200, False)] and rig.drifts == []

    rig.broker.set_unproven(ACC, [unproven])
    assert not (await rig.round()).ready and rig.desk.halted is None
    await rig.broker.start_trading_day(TOMORROW)
    await rig.round()
    assert rig.desk.halted is not None and rig.desk.halted[0] == "unproven_order"

    overnight = _Rig(1000)  # not running when the order became unproven
    cid = await overnight.opened("SELL")
    await overnight.broker.start_trading_day(TOMORROW)
    overnight.broker.set_unproven(ACC, [msgspec.structs.replace(unproven, order_uid=overnight.uid(cid))])
    overnight.start()
    await overnight.round()
    assert overnight.desk.halted is not None and overnight.fills == []


async def test_shares_booked_by_hand_for_an_unproven_order_are_not_taken_for_a_transfer() -> None:
    # The gateway's manual write-off credits the ledger but leaves the order's own filled quantity as it was.
    for restarted in (False, True):
        rig = _Rig(1000)
        cid = await rig.opened("BUY")
        await rig.broker.cancel(rig.order_of(cid).ref)
        rig.broker.set_unproven(ACC, [UnprovenView(order_uid=rig.uid(cid), symbol=SYM, side="BUY", qty=500)])
        assert not (await rig.round()).ready
        if restarted:
            rig.start()
        rig.broker.set_unproven(ACC, [])
        rig.hold(1500)
        assert not (await rig.round()).ready
        assert rig.desk.halted is not None and rig.desk.halted[0] == "order_integrity" and cid in rig.desk.halted[1]
        assert rig.drifts == [] and (await rig.buy()).cid is None and len(rig.broker.sent) == 1

    # Written off as unfilled: nothing is missing, and a later transfer is an ordinary one again.
    rig = _Rig(1000)
    cid = await rig.opened("BUY")
    await rig.broker.cancel(rig.order_of(cid).ref)
    rig.broker.set_unproven(ACC, [UnprovenView(order_uid=rig.uid(cid), symbol=SYM, side="BUY", qty=500)])
    await rig.round()
    rig.broker.set_unproven(ACC, [])
    await rig.ready()
    rig.hold(1500)
    await rig.ready()
    assert rig.drifts == [(500, TODAY)]


# ------------------------------------------------------------------ unknown outcomes


async def test_unknown_order_that_shows_up_is_managed_or_settled() -> None:
    accepted = _Rig()
    await accepted.ready()
    accepted.broker.fail_next_place("timeout_accepted")
    await accepted.buy(binding="b")
    await accepted.ready()
    assert [(o.state, o.binding) for o in accepted.desk.orders] == [("working", "b")]
    assert (await accepted.buy()).cid is None

    late = _Rig()
    await late.ready()
    late.broker.fail_next_place("timeout_late", after_queries=3)
    await late.buy()
    # The symbol was cleared while the outcome was unknown, which includes this order once it is found.
    assert [(await late.round()).ready for _ in range(4)] == [False, False, False, True]
    assert late.order_of("t-1-1").state == "CANCELLED"
    assert late.broker.sent == ["t-1-1"]


async def test_waiting_never_voids_an_unknown_order_but_a_new_takeover_does() -> None:
    rig = _Rig(1000)
    sell = await rig.opened("SELL")
    rig.broker.fail_next_place("timeout_lost")
    await rig.buy()
    await rig.round()
    assert not rig.broker.resync_pending
    assert rig.order_of(sell).state == "CANCELLED"  # the other side does not stay out meanwhile

    rig.broker.advance_us(30 * S)
    await rig.round()
    assert rig.broker.resync_pending and [o.state for o in rig.desk.orders] == ["unknown"]
    assert not (await rig.round()).ready
    assert sum("new takeover is needed" in m for m in rig.levels("WARNING")) == 1

    rig.broker.complete_resync()
    await rig.ready()
    assert rig.desk.orders == []
    assert (await rig.buy()).cid == "t-1-3"

    # Neither a day change nor a restart is evidence by itself.
    rig = _Rig()
    await rig.ready()
    rig.broker.fail_next_place("timeout_lost")
    await rig.buy()
    await rig.broker.start_trading_day(TOMORROW)
    rig.start()
    assert not (await rig.round()).ready and [o.state for o in rig.desk.orders] == ["unknown"]


async def test_unknown_order_is_kept_while_the_holding_does_not_add_up() -> None:
    rig = _Rig(1000)
    await rig.ready()
    rig.broker.fail_next_place("timeout_lost")
    await rig.buy(500)
    rig.hold(1500)
    rig.broker.complete_resync()
    r = await rig.round()
    assert not r.ready and [o.state for o in rig.desk.orders] == ["unknown"]
    assert rig.drifts == [] and any("off by 500" in m for m in rig.levels("ERROR"))
    rig.hold(1000)
    rig.broker.set_unproven(ACC, [UnprovenView(order_uid=99, symbol=SYM, side="BUY", qty=500)])
    assert not (await rig.round()).ready and rig.desk.orders
    rig.broker.set_unproven(ACC, [])
    await rig.ready()


async def test_gateway_restart_is_a_new_takeover_even_with_a_lower_round() -> None:
    rig = _Rig()
    rig.broker.set_generation(SessionGeneration(seq_epoch="e", takeover_id="a", round=7))
    await rig.ready()
    rig.broker.fail_next_place("timeout_lost")
    await rig.buy()
    rig.broker.set_generation(SessionGeneration(seq_epoch="e", takeover_id=None, round=0))
    assert not (await rig.round()).ready  # not confirmed yet
    rig.broker.set_generation(SessionGeneration(seq_epoch="e", takeover_id="b", round=1))
    await rig.ready()


async def test_restored_gateway_data_halts_only_if_an_order_is_missing() -> None:
    restored = SessionGeneration(seq_epoch="restored", takeover_id="b", round=1)
    lost = _Rig()
    await lost.ready()
    lost.broker.fail_next_place("timeout_lost")
    await lost.buy()
    lost.broker.set_generation(restored)
    lost.start()
    r = await lost.round()
    assert lost.desk.halted is not None and lost.desk.halted[0] == "order_integrity" and "t-1-1" in r.reason

    found = _Rig()
    await found.opened()
    found.broker.set_generation(restored)
    found.start()
    await found.round()
    await found.ready()
    assert found.desk.halted is None


async def test_paper_restart_starts_a_new_ledger_without_halting() -> None:
    rig = _Rig(mode="paper")
    clock = [1_766_370_000_000_000]
    rig.broker = PaperBroker(accounts=(ACC,), now_us_fn=lambda: clock[0])
    rig.broker._now_us = clock[0]
    rig.start()
    await rig.ready()
    await rig.buy(500, 4.0)
    await rig.broker.on_quote(QuoteView(symbol=SYM, last_price=4.0, bid1=3.999, ask1=4.0))
    await rig.ready()
    assert (await rig.buy(300, 3.9)).cid == "t-1-2"
    assert rig.desk.book_qty == 500

    rig.broker = PaperBroker(accounts=(ACC,), now_us_fn=lambda: clock[0])
    rig.broker._now_us = clock[0]
    rig.start()
    await rig.ready()
    assert rig.desk.halted is None and rig.desk.orders == [] and rig.drifts == [(-500, TODAY)]
    assert (await rig.buy(300, 3.9)).cid == "t-1-3"


async def test_voided_order_that_arrives_after_all_is_cancelled_and_its_fills_reported() -> None:
    rig = _Rig()
    await rig.ready()
    rig.broker.fail_next_place("timeout_late", after_queries=3)
    await rig.buy(500, binding={"rung": -1})
    rig.broker.complete_resync()
    await rig.ready()  # given up on
    await rig.ready()
    rig.broker.before_next_query("account_snapshot", lambda: rig.broker.fill_order(1, qty=200))
    r = await rig.round()
    assert not r.ready and rig.order_of("t-1-1").state == "CANCELLED"
    await rig.ready()
    assert [(f.cid, f.binding, f.qty, f.late) for f in rig.fills] == [("t-1-1", {"rung": -1}, 200, True)]
    assert rig.drifts == [] and rig.desk.book_qty == 200 and rig.broker.sent == ["t-1-1"]


async def test_finished_ids_are_looked_up_until_the_next_days_first_round() -> None:
    rig = _Rig()
    await rig.ready()
    rig.broker.fail_next_place("timeout_lost")
    await rig.buy()
    rig.broker.complete_resync()
    await rig.ready()
    cid = await rig.opened()
    await rig.broker.cancel(rig.order_of(cid).ref)
    await rig.ready()

    def kept() -> list[str]:
        return [o["cid"] for o in rig.store.disk[INTENTS_KEY]["desks"][f"{ACC}:{SYM}"]["orders"]]

    assert kept() == ["t-1-1", "t-1-2"]
    await rig.broker.start_trading_day(TOMORROW)
    await rig.broker.late_fill(rig.uid(cid), 100)
    await rig.ready()
    assert [(f.cid, f.qty, f.late) for f in rig.fills] == [(cid, 100, True)]
    assert kept() == [] and rig.drifts == []
    assert await rig.opened() == "t-1-3"


# ------------------------------------------------------------------ settlement and integrity


async def test_fills_after_an_order_was_closed_are_reported_as_the_difference() -> None:
    rig = _Rig(1000)
    cid = await rig.opened("SELL", binding=7)
    await rig.broker.fill_order(rig.uid(cid), qty=100)
    await rig.ready()
    # Filled in part and still open: known to the desk, not a change without a fill, reported once it ended.
    assert rig.fills == [] and rig.drifts == [] and rig.desk.book_qty == 900
    await rig.broker.cancel(rig.order_of(cid).ref)
    await rig.ready()
    await rig.broker.late_fill(rig.uid(cid), 50)
    rig.start()
    await rig.ready()
    await rig.ready()
    assert [(f.qty, f.total, f.binding, f.late) for f in rig.fills] == [(100, 100, 7, False), (50, 150, 7, True)]
    assert rig.drifts == [] and rig.desk.book_qty == 850


async def test_contradictory_orders_pull_everything_and_halt_for_good() -> None:
    def shrink(rig: _Rig, o: Any) -> None:
        o.filled_qty -= 50

    def other_order(rig: _Rig, o: Any) -> None:
        o.side = "SELL"

    def renumber(rig: _Rig, o: Any) -> None:
        o.order_uid += 100

    def vanish(rig: _Rig, o: Any) -> None:
        del rig.broker._orders[o.order_uid]

    async def overfill(rig: _Rig, o: Any) -> None:
        await rig.broker.late_fill(o.order_uid, 1000)

    async def revive(rig: _Rig, o: Any) -> None:
        await rig.broker.revive_order(o.order_uid)

    cases: list[Callable[[_Rig, Any], Awaitable[None] | None]] = [
        shrink,
        other_order,
        renumber,
        vanish,
        overfill,
        revive,
    ]
    for fault in cases:
        rig = _Rig(1000)
        cid = await rig.opened()
        await rig.broker.fill_order(rig.uid(cid), qty=100)
        await rig.broker.cancel(rig.order_of(cid).ref)
        await rig.ready()
        other = (await rig.sell()).cid
        assert other is not None
        result = fault(rig, rig.order_of(cid))
        if result is not None:
            await result
        r = await rig.round()
        assert not r.ready and rig.desk.halted is not None, fault.__name__
        assert rig.desk.halted[0] == "order_integrity" and cid in rig.desk.halted[1], fault.__name__
        assert rig.order_of(other).state == "CANCELLED", fault.__name__
        assert len(rig.fills) == 1 and rig.drifts == [], fault.__name__

    rig.start()
    assert not (await rig.round()).ready and (await rig.buy()).cid is None
    errors = len(rig.levels("ERROR"))
    await rig.round()
    assert len(rig.levels("ERROR")) == errors
    await rig.broker.start_trading_day(TOMORROW)
    await rig.round()
    assert len(rig.levels("ERROR")) == errors + 1  # a reminder each day

    with pytest.raises(ValueError):
        rig.desk.reset("t-1")
    rig.desk.reset("t-2")
    await rig.ready()
    assert (await rig.buy()).cid == "t-2-1" and rig.drifts == []

    await rig.desk.halt("state_missing", "asked for by the strategy")
    assert rig.order_of("t-2-1").state == "CANCELLED"
    rig.start()
    assert not (await rig.round()).ready and rig.desk.halted == ("state_missing", "asked for by the strategy")


async def test_changes_without_a_fill_are_reported_apart_from_fills() -> None:
    rig = _Rig(1000)
    cid = await rig.opened()
    await rig.broker.fill_order(rig.uid(cid))
    rig.hold(1500 + 300)
    await rig.ready()
    assert [f.qty for f in rig.fills] == [500] and rig.drifts == [(300, TODAY)]
    rig.start()
    await rig.ready()
    assert rig.drifts == [(300, TODAY)] and rig.desk.book_qty == 1800
    await rig.broker.start_trading_day(TOMORROW)
    rig.hold(1700)
    await rig.ready()
    assert rig.drifts[1:] == [(-100, TOMORROW)]


async def test_failed_save_after_settling_blocks_and_is_made_up_for() -> None:
    rig = _Rig()
    cid = await rig.opened()
    await rig.broker.fill_order(rig.uid(cid))
    rig.store.fail = 2
    r = await rig.round()
    assert not r.ready and "saved" in r.reason
    await rig.ready()
    assert len(rig.fills) == 1
    rig.start()
    await rig.ready()
    assert len(rig.fills) == 1 and rig.desk.book_qty == 500


# ------------------------------------------------------------------ replacing, cancelling


async def test_replacement_waits_until_the_old_order_is_seen_ended() -> None:
    rig = _Rig()
    old = await rig.opened()
    await rig.desk.cancel(old)
    assert (await rig.buy(500, 3.95)).cid is None
    await rig.ready()
    assert (await rig.buy(500, 3.95)).cid == "t-1-2"

    filled = _Rig()  # filled before the cancel got there
    old = await filled.opened()
    await filled.broker.fill_order(filled.uid(old))
    await filled.desk.cancel(old)
    assert (await filled.buy()).cid is None
    await filled.ready()
    assert [f.qty for f in filled.fills] == [500]

    for fault in ("timeout_lost", "timeout_accepted", "rejected"):
        rig = _Rig(1000)
        old = await rig.opened()
        rig.broker.fail_next_cancel(fault)
        await rig.desk.cancel(old)
        done = fault == "timeout_accepted"
        await rig.ready()
        assert ((await rig.buy()).cid is not None) is done, fault
        assert (await rig.sell()).cid is not None, fault  # the other side is not affected
        if not done:
            await rig.desk.cancel(old)
            assert not rig.order_of(old).is_terminal, fault
            rig.broker.advance_us(31 * S)
            await rig.desk.cancel(old)
            await rig.ready()
            assert (await rig.buy()).cid is not None, fault


async def test_after_a_protective_cancel_both_sides_wait_for_every_order_to_end() -> None:
    for trigger in ("strategy", "failed read", "unproven"):
        rig = _Rig(1000)
        buy = await rig.opened("BUY")
        rig.broker.fail_next_cancel("timeout_lost")
        if trigger == "strategy":
            await rig.desk.cancel_all()
        elif trigger == "failed read":
            rig.broker.fail_next_query()
            await rig.round()
        else:
            rig.broker.set_unproven(ACC, [UnprovenView(order_uid=99, symbol=SYM, side="SELL", qty=100)])
            await rig.round()
            rig.broker.set_unproven(ACC, [])
        r = await rig.round()
        assert not r.ready and "cancel" in r.reason, trigger
        assert (await rig.sell()).cid is None and not rig.order_of(buy).is_terminal, trigger
        rig.start()  # still waiting, and the cancel is sent again
        assert not (await rig.round()).ready, trigger
        await rig.ready()
        assert rig.order_of(buy).is_terminal and (await rig.sell()).cid is not None, trigger
        replaced = (await rig.buy()).cid  # from here on a single cancel holds back its own side only
        assert replaced is not None
        rig.broker.fail_next_cancel("timeout_lost")
        await rig.desk.cancel(replaced)
        await rig.ready()


async def test_order_found_after_a_protective_cancel_is_cancelled_too() -> None:
    rig = _Rig(1000)
    await rig.ready()
    rig.broker.fail_next_place("timeout_accepted")
    await rig.buy()
    await rig.desk.cancel_all()  # nothing known to cancel yet
    r = await rig.round()
    assert not r.ready and (await rig.sell()).cid is None
    assert rig.order_of("t-1-1").state == "CANCELLED"
    await rig.ready()
    assert (await rig.sell()).cid is not None


async def test_reconnect_clears_open_orders_before_new_ones() -> None:
    rig = _Rig(1000)
    cid = await rig.opened()
    rig.broker.complete_resync()
    assert (await rig.sell()).cid is None  # the last round belongs to the old takeover
    assert not (await rig.round()).ready
    assert rig.order_of(cid).state == "CANCELLED"
    await rig.ready()
    await rig.desk.cancel_all()
    assert (await rig.buy()).cid is None  # needs a new round


async def test_order_report_during_a_desk_call_does_not_start_a_second_round() -> None:
    rig = _Rig()
    seen: list[Round] = []

    async def on_order(_order: Any) -> None:
        seen.append(await rig.desk.reconcile())

    rig.broker.on_order_cb = on_order
    cid = await rig.opened()
    await rig.desk.cancel(cid)
    assert [r.ready for r in seen] == [False] and rig.fills == []
    await rig.ready()


# ------------------------------------------------------------------ submission rules


async def test_malformed_order_halts_but_a_price_outside_the_limits_only_waits() -> None:
    for side, qty, price in (
        ("BUY", 500, 4.0005),
        ("BUY", 500, 0.0),
        ("BUY", 150, 4.0),
        ("BUY", 0, 4.0),
        ("BUY", 500, 4.1),  # the desk's own sell order is at 4.1
    ):
        rig = _Rig(1000)
        sell = await rig.opened("SELL", price=4.1)
        placed = await rig.order(side, qty, price)
        assert placed.cid is None and rig.desk.halted is not None, (side, qty, price)
        assert rig.desk.halted[0] == "invariant" and rig.order_of(sell).state == "CANCELLED", (side, qty, price)
        assert len(rig.broker.sent) == 1
    rig = _Rig(1000)
    await rig.opened("BUY", price=4.0)
    await rig.sell(500, 4.0)
    assert rig.desk.halted is not None

    rig = _Rig(1000)
    await rig.ready()
    assert (await rig.buy(500, 3.599)).cid is None and (await rig.sell(500, 4.401)).cid is None
    assert rig.desk.halted is None
    assert (await rig.buy(500, 3.6)).cid is not None and (await rig.sell(500, 4.4)).cid is not None


async def test_three_rejections_stop_that_side_for_the_day() -> None:
    rig = _Rig(1000)
    cid = await rig.opened()
    order = rig.order_of(cid)
    order.state = "REJECTED"  # refused by the broker after the gateway had accepted it
    rig.broker._touch(order)
    for _ in range(2):
        await rig.ready()
        rig.broker.inject_error = OrderRejected("E_ALLOC_CASH", "no cash")
        assert (await rig.buy()).cid is None
    rig.broker.inject_error = None
    rig.start()
    await rig.ready()
    assert "rejected too often" in (await rig.buy()).reason and (await rig.sell()).cid is not None
    await rig.broker.start_trading_day(TOMORROW)
    await rig.ready()
    assert (await rig.buy()).cid is not None

    conflict = _Rig()
    await conflict.ready()
    conflict.broker.inject_error = OrderRejected("E_IDEMPOTENCY_CONFLICT", "")
    await conflict.buy()
    assert conflict.desk.halted is not None and conflict.desk.halted[0] == "idempotency_conflict"


async def test_rejection_from_an_earlier_day_does_not_count_today() -> None:
    rig = _Rig()
    order = rig.order_of(await rig.opened())
    order.state = "REJECTED"
    rig.broker._touch(order)
    await rig.broker.start_trading_day(TOMORROW)
    for _ in range(2):
        await rig.ready()
        rig.broker.inject_error = OrderRejected("E_ALLOC_CASH", "no cash")
        await rig.buy()
        rig.broker.inject_error = None
    await rig.ready()
    assert (await rig.buy()).cid is not None


async def test_gateway_briefly_unavailable_is_retried_and_not_counted() -> None:
    for code in ("E_BUSY", "E_AGENT_DEGRADED", "E_SAFE_MODE"):
        rig = _Rig()
        for _ in range(4):
            await rig.ready()
            rig.broker.inject_error = OrderRejected(code, "")
            assert code in (await rig.buy()).reason
            rig.broker.inject_error = None
            await rig.ready()
            assert "paused" in (await rig.buy()).reason, code
            rig.broker.advance_us(10 * S)
        await rig.ready()
        assert (await rig.buy()).cid is not None, code


async def test_risk_codes_pause_by_kind_and_are_not_rejections() -> None:
    async def refused(code: str) -> _Rig:
        rig = _Rig(1000)
        for _ in range(3):  # three of them would stop the side if they counted as rejections
            await rig.ready()
            rig.broker.inject_error = RiskPausedError(code, "")
            await rig.buy(500, 3.9, last=4.0)
            rig.broker.inject_error = None
        assert len(rig.broker.sent) == 1, code
        rig.start()
        await rig.ready()
        return rig

    async def allowed(rig: _Rig, after_s: int, last: float) -> bool:
        rig.broker.advance_us(after_s * S)
        await rig.ready()
        return (await rig.buy(500, 3.9, last=last)).cid is not None

    band = await refused("E_RISK_PRICE_BAND")
    assert not await allowed(band, 59, 3.92)
    assert not await allowed(band, 1, 4.0)
    assert await allowed(band, 0, 3.99)

    other = await refused("E_RISK_RATE")
    assert not await allowed(other, 59, 4.0)
    assert (await other.sell()).cid is not None
    assert await allowed(other, 1, 4.0)

    self_trade = await refused("E_RISK_SELF_TRADE")
    assert any("self-trade" in m for m in self_trade.levels("ERROR"))
    assert not await allowed(self_trade, 599, 3.91)
    assert await allowed(self_trade, 1, 4.0)

    spent = await refused("E_RISK_DAILY_ACTIONS")
    assert not await allowed(spent, 3600, 3.91) and (await spent.sell()).cid is None
    await spent.broker.start_trading_day(TOMORROW)
    assert await allowed(spent, 0, 4.0)


async def test_frozen_side_is_not_submitted_and_not_counted() -> None:
    rig = _Rig(1000)
    rig.broker.set_frozen(ACC, [FreezeView(symbol=SYM, side="BUY", reason="ops")])
    for _ in range(4):
        await rig.ready()
        assert "frozen" in (await rig.buy()).reason
    assert rig.broker.sent == [] and (await rig.sell()).cid is not None
    rig.broker.set_frozen(ACC, [])
    await rig.ready()
    assert (await rig.buy()).cid is not None


async def test_desks_share_their_state_keys_and_refuse_unknown_versions() -> None:
    rig = _Rig()
    cid = await rig.opened()
    ctx: Any = make_test_context("s", None, rig.broker)
    ctx.state = rig.store
    args: dict[str, Any] = {"account": ACC, "on_fill": rig.fills.append, "on_drift": lambda *_: None}
    other = Desk(ctx, symbol="510500.SH", prefix="u", **args)
    assert (await other.reconcile()).ready and other.orders == []
    await rig.ready()
    rig.start()
    assert [o.cid for o in rig.desk.orders] == [cid]
    with pytest.raises(ValueError):
        Desk(ctx, symbol=SYM, prefix="bad prefix", **args)
    ctx.state.set(INTENTS_KEY, {"v": 99})
    with pytest.raises(ValueError):
        Desk(ctx, symbol=SYM, prefix="t-1", **args)
