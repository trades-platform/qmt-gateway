"""Deterministic cross-language req_fingerprint v1 (§7.4)."""

from __future__ import annotations

import hashlib

from qmt_gateway.domain.enums import OrderBiz, PriceType
from qmt_gateway.domain.mapping import NormalizedOrder


def canonical_fingerprint_string(
    *,
    account_id: str,
    symbol: str | None,
    biz: OrderBiz | str,
    price_type: PriceType | str,
    qty: int | None,
    price_e4: int | None,
    protect_price_e4: int | None,
    amount_e4: int | None,
) -> str:
    biz_s = biz.value if isinstance(biz, OrderBiz) else biz
    pt_s = price_type.value if isinstance(price_type, PriceType) else price_type
    return (
        f"v1|{account_id}|{symbol or ''}|{biz_s}|{pt_s}|"
        f"{qty or 0}|{price_e4 or 0}|{protect_price_e4 or 0}|{amount_e4 or 0}"
    )


def fingerprint_v1_from_str(canonical: str) -> str:
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def fingerprint_v1(norm: NormalizedOrder) -> str:
    canonical = canonical_fingerprint_string(
        account_id=norm.account_id,
        symbol=norm.symbol,
        biz=norm.biz,
        price_type=norm.price_type,
        qty=norm.qty,
        price_e4=norm.price_e4,
        protect_price_e4=norm.protect_price_e4,
        amount_e4=norm.amount_e4,
    )
    return fingerprint_v1_from_str(canonical)
