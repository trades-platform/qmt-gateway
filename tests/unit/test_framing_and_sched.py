"""Unit & Hypothesis tests for framing, DualPriorityScheduler, and Backoff (T-FRM-01/02/04, T-SCH-01..07, T-TRN-03)."""

from __future__ import annotations

import struct
import tracemalloc

from hypothesis import given, settings
from hypothesis import strategies as st
import pytest

from qmt_agent import framing as agent_framing
from qmt_gateway.transport.backoff import Backoff
from qmt_gateway.transport.framing import FrameDecoder, FrameError, encode_frame
from qmt_gateway.transport.sched import DualPriorityScheduler


@settings(max_examples=80, deadline=None)
@given(
    payloads=st.lists(st.binary(min_size=1, max_size=256), min_size=1, max_size=15),
    chunk_sizes=st.lists(st.integers(min_value=1, max_value=30), min_size=1, max_size=50),
)
def test_frm_01_hypothesis_arbitrary_chunk_boundaries(
    payloads: list[bytes],
    chunk_sizes: list[int],
) -> None:
    stream = b"".join(encode_frame(p) for p in payloads)
    dec = FrameDecoder(max_frame_bytes=65536)
    got: list[bytes] = []
    pos = 0
    idx = 0
    while pos < len(stream):
        cs = chunk_sizes[idx % len(chunk_sizes)]
        got.extend(dec.feed(stream[pos : pos + cs]))
        pos += cs
        idx += 1
    assert got == payloads


def test_frm_02_zero_and_oversized_no_buffer_allocation() -> None:
    dec = FrameDecoder(max_frame_bytes=1024)
    with pytest.raises(FrameError):
        dec.feed(struct.pack(">I", 0))

    tracemalloc.start()
    try:
        dec2 = FrameDecoder(max_frame_bytes=1024)
        with pytest.raises(FrameError):
            dec2.feed(struct.pack(">I", 500_000_000) + b"abcd")
        _cur, peak = tracemalloc.get_traced_memory()
        assert peak < (1 << 20), f"unexpected allocation peak {peak}"
    finally:
        tracemalloc.stop()


def test_frm_04_agent_gateway_framing_byte_parity() -> None:
    for payload in (b"{}", b'{"v":1,"t":"hb","ts_us":123}', b"\x81\xa1a\x01"):
        assert encode_frame(payload) == agent_framing.encode_frame(payload)


def test_sch_01_02_05_06_07_dual_priority_scheduler() -> None:
    wakes = 0

    def wake() -> None:
        nonlocal wakes
        wakes += 1

    sched = DualPriorityScheduler(hi_max_bytes=20, lo_max_keys=3, wake=wake)
    # T-SCH-02: LO coalescing preserves queue position
    sched.push_lo("A", b"A1")
    sched.push_lo("B", b"B1")
    sched.push_lo("A", b"A2")
    assert sched.coalesced == 1
    assert sched.pop_lo() == b"A2"
    assert sched.pop_lo() == b"B1"

    # T-SCH-01: HI always precedes LO
    sched.push_lo("K1", b"lo1")
    assert sched.push_hi(b"hi1") is True
    assert sched.push_hi(b"hi2") is True
    assert sched.pop_hi() == b"hi1"
    assert sched.pop_hi() == b"hi2"
    assert sched.pop_hi() is None
    assert sched.pop_lo() == b"lo1"

    # T-SCH-05: drop_lo & clear_lo
    sched.push_lo("X", b"x")
    sched.push_lo("Y", b"y")
    assert sched.drop_lo(["X", "Z"]) == 1
    assert sched.pop_lo() == b"y"
    sched.push_lo("P", b"p")
    sched.clear_lo()
    assert not sched.has_lo()

    # T-SCH-06: lo_max_keys eviction
    sched.push_lo("1", b"1")
    sched.push_lo("2", b"2")
    sched.push_lo("3", b"3")
    sched.push_lo("4", b"4")
    assert sched.lo_evicted == 1
    assert [sched.pop_lo(), sched.pop_lo(), sched.pop_lo()] == [b"2", b"3", b"4"]

    # T-SCH-07: push_hi overflow returns False without side-effect close
    assert sched.push_hi(b"0123456789") is True
    assert sched.push_hi(b"0123456789X") is False
    assert sched.hi_bytes == 21


@settings(max_examples=80, deadline=None)
@given(
    ops=st.lists(
        st.one_of(
            st.tuples(st.just("hi"), st.integers(min_value=0, max_value=1000)),
            st.tuples(
                st.just("lo"), st.sampled_from(["S1", "S2", "S3", "S4"]), st.integers(min_value=0, max_value=1000)
            ),
            st.tuples(st.just("pop")),
        ),
        min_size=5,
        max_size=100,
    )
)
def test_sch_03_hypothesis_hi_fifo_and_lo_latest(ops: list[tuple[object, ...]]) -> None:
    sched = DualPriorityScheduler(hi_max_bytes=1 << 20, lo_max_keys=10, wake=lambda: None)
    expected_hi: list[bytes] = []
    latest_lo: dict[str, bytes] = {}
    popped_hi: list[bytes] = []

    for op in ops:
        if op[0] == "hi":
            payload = f"H:{op[1]}".encode()
            sched.push_hi(payload)
            expected_hi.append(payload)
        elif op[0] == "lo":
            k = str(op[1])
            payload = f"L:{k}:{op[2]}".encode()
            sched.push_lo(k, payload)
            latest_lo[k] = payload
        else:
            f = sched.pop_hi()
            if f is not None:
                popped_hi.append(f)
            else:
                lf = sched.pop_lo()
                if lf is not None:
                    sym = lf.decode().split(":")[1]
                    assert lf == latest_lo.pop(sym)

    while True:
        f = sched.pop_hi()
        if f is None:
            break
        popped_hi.append(f)
    assert popped_hi == expected_hi

    while True:
        lf = sched.pop_lo()
        if lf is None:
            break
        sym = lf.decode().split(":")[1]
        assert lf == latest_lo.pop(sym)
    assert not latest_lo


def test_trn_03_backoff_jitter_cap_reset_and_duplicate() -> None:
    bo = Backoff(base=0.2, cap=5.0, floor=0.05, stable_reset_s=10.0, rng=lambda: 1.0)
    delays = [bo.next_delay() for _ in range(7)]
    assert delays[0] == pytest.approx(0.2)
    assert delays[1] == pytest.approx(0.4)
    assert delays[-1] == pytest.approx(5.0)

    # Full jitter floor respected
    bo_min = Backoff(base=0.2, cap=5.0, floor=0.05, rng=lambda: 0.0)
    assert bo_min.next_delay() == pytest.approx(0.05)

    # Duplicate agent instance fixed 30s
    assert bo.delay_for_error("E_DUPLICATE_AGENT_INSTANCE") == 30.0
    assert bo.delay_for_error("E_AGENT_QUARANTINED", retry_after_ms=45000) == 45.0

    # Reset only after stable_reset_s post-handshake
    bo.on_handshake_ok(100.0)
    assert bo.maybe_reset(105.0) is False and bo.attempt > 0
    assert bo.maybe_reset(110.5) is True and bo.attempt == 0
