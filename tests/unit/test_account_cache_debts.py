"""Unit tests for AccountCache.debts_snapshot and degraded _fetch_debts cache protection (Issue #34)."""

from __future__ import annotations

from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.constants import E_AGENT_DEGRADED, E_AGENT_OFFLINE
from qmt_gateway.core.account_cache import AccountCache
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import AccountType
from qmt_gateway.domain.models import CreditDebt
from qmt_gateway.errors import GatewayError

CREDIT_ACCT = AccountRef(
    account_id="htsc_credit_01",
    agent_id="htsc-01",
    provider="htsc",
    broker_account_id="8880002",
    account_type=AccountType.CREDIT,
)

STOCK_ACCT = AccountRef(
    account_id="htsc_stock_01",
    agent_id="htsc-01",
    provider="htsc",
    broker_account_id="8880001",
    account_type=AccountType.STOCK,
)


def test_debts_snapshot_unfetched_stock_and_expired_copy() -> None:
    clock = FakeClock(now_us=1_796_390_000_000_000)
    cache = AccountCache(clock=clock)

    # Never fetched -> None for CREDIT; ([], 0) for STOCK
    assert cache.debts_snapshot(CREDIT_ACCT) is None
    assert cache.debts_snapshot(STOCK_ACCT) == ([], 0)

    # Populate valid debt snapshot
    row = CreditDebt(compact_id="C1", kind="FIN", symbol="600000.SH", rate_bp=329)
    cache.set_snapshot_direct(CREDIT_ACCT.account_id, debts=[row])
    t0 = clock.now_us()

    # Advance well past TTL: peek_debts returns None, debts_snapshot still returns a defensive copy + original obs_us
    clock.advance_ms(60_000)
    assert cache.peek_debts(CREDIT_ACCT, max_age_ms=5000) is None
    snap = cache.debts_snapshot(CREDIT_ACCT)
    assert snap is not None
    rows, obs_us = snap
    assert obs_us == t0
    assert rows == [row]

    # Mutating returned copy must not affect internal cache
    rows.clear()
    snap2 = cache.debts_snapshot(CREDIT_ACCT)
    assert snap2 is not None and len(snap2[0]) == 1

    # Confirmed empty snapshot distinguishes ([], obs_us > 0) from unfetched None
    clock.advance_ms(1000)
    cache.set_snapshot_direct(CREDIT_ACCT.account_id, debts=[])
    snap_empty = cache.debts_snapshot(CREDIT_ACCT)
    assert snap_empty == ([], clock.now_us())


@pytest.mark.parametrize(
    "bad_payload",
    [
        {"account": {"broker_account_id": "8880002", "account_type": "CREDIT"}},  # missing "debts"
        {"account": {"broker_account_id": "8880002", "account_type": "CREDIT"}, "debts": None},
        {"account": {"broker_account_id": "8880002", "account_type": "CREDIT"}, "debts": "not-a-list"},
        {"account": {"broker_account_id": "8880002", "account_type": "CREDIT"}, "debts": [], "debts_degraded": True},
        {"account": {"broker_account_id": "8880002", "account_type": "CREDIT"}, "debts": [12345]},  # malformed row
    ],
)
async def test_fetch_debts_degraded_or_missing_field_preserves_good_cache(bad_payload: dict[str, Any]) -> None:
    clock = FakeClock(now_us=1_796_390_000_000_000)
    cache = AccountCache(clock=clock)
    good = CreditDebt(compact_id="C1", kind="FIN", symbol="600000.SH", remaining_amount_e4=50_000_000, rate_bp=329)
    cache.set_snapshot_direct(CREDIT_ACCT.account_id, debts=[good])
    good_obs = clock.now_us()

    async def _bad_rpc(_acct: AccountRef, _method: str, _params: dict[str, Any]) -> dict[str, Any]:
        return bad_payload

    cache.set_rpc_caller(_bad_rpc)
    clock.advance_ms(10_000)

    with pytest.raises(GatewayError) as exc_info:
        await cache.get_debts(CREDIT_ACCT, max_age_ms=-1)
    assert exc_info.value.code == E_AGENT_DEGRADED

    # Previous good cache and its obs_us remain intact
    snap = cache.debts_snapshot(CREDIT_ACCT)
    assert snap == ([good], good_obs)


async def test_fetch_debts_offline_error_preserves_good_cache() -> None:
    clock = FakeClock(now_us=1_796_390_000_000_000)
    cache = AccountCache(clock=clock)
    good = CreditDebt(compact_id="C2", kind="SLO", symbol="510300.SH", remaining_qty=0, rate_bp=None)
    cache.set_snapshot_direct(CREDIT_ACCT.account_id, debts=[good])
    good_obs = clock.now_us()

    async def _offline_rpc(_acct: AccountRef, _method: str, _params: dict[str, Any]) -> dict[str, Any]:
        raise GatewayError(E_AGENT_OFFLINE, "agent disconnected")

    cache.set_rpc_caller(_offline_rpc)
    clock.advance_ms(10_000)

    with pytest.raises(GatewayError) as exc_info:
        await cache.get_debts(CREDIT_ACCT, max_age_ms=-1)
    assert exc_info.value.code == E_AGENT_OFFLINE
    assert cache.debts_snapshot(CREDIT_ACCT) == ([good], good_obs)
