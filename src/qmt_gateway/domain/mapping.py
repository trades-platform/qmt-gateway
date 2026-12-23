"""Exact passorder mapping and order command normalization/validation (§6.4)."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass

from qmt_gateway.constants import (
    E_INVALID_PARAM,
    OP_BUY,
    OP_BUY_TO_RETURN,
    OP_COLLATERAL_BUY,
    OP_COLLATERAL_SELL,
    OP_DIRECT_REPAY,
    OP_MARGIN_BUY,
    OP_RETURN_STOCK,
    OP_SELL,
    OP_SELL_TO_REPAY,
    OP_SHORT_SELL,
    ORDER_TYPE_AMOUNT,
    ORDER_TYPE_VOLUME,
    PR_COUNTER_BEST,
    PR_LATEST,
    PR_LIMIT,
    PR_OWN_BEST,
    PR_SH_BEST5_IOC,
    PR_SH_BEST5_TO_LIMIT,
    PR_SZ_BEST5_IOC,
    PR_SZ_FOK,
    PR_SZ_IOC,
)
from qmt_gateway.domain.accounts import AccountRef
from qmt_gateway.domain.enums import (
    AccountType,
    InstrumentClass,
    OrderBiz,
    PriceType,
    RiskClass,
    Side,
)
from qmt_gateway.domain.money import E4, e4_to_float, is_tick_aligned
from qmt_gateway.domain.symbols import (
    DIRECT_REPAY_SYMBOL_RE,
    classify_symbol,
    default_tick_e4,
    normalize_symbol,
    validate_buy_qty,
)
from qmt_gateway.errors import GatewayError

STRATEGY_ID_RE = re.compile(r"^[A-Za-z0-9_.-]{1,64}$")
MAX_CID_BYTES = 128
MAX_TAGS_BYTES = 1024


@dataclass(frozen=True, slots=True)
class BizSpec:
    op_type: int
    side: Side
    risk_class: RiskClass
    allowed_account_types: frozenset[AccountType]


BIZ_SPECS: dict[OrderBiz, BizSpec] = {
    OrderBiz.BUY: BizSpec(OP_BUY, Side.BUY, RiskClass.OPEN_LONG, frozenset({AccountType.STOCK})),
    OrderBiz.SELL: BizSpec(OP_SELL, Side.SELL, RiskClass.REDUCE, frozenset({AccountType.STOCK})),
    OrderBiz.COLLATERAL_BUY: BizSpec(OP_COLLATERAL_BUY, Side.BUY, RiskClass.OPEN_LONG, frozenset({AccountType.CREDIT})),
    OrderBiz.COLLATERAL_SELL: BizSpec(OP_COLLATERAL_SELL, Side.SELL, RiskClass.REDUCE, frozenset({AccountType.CREDIT})),
    OrderBiz.MARGIN_BUY: BizSpec(OP_MARGIN_BUY, Side.BUY, RiskClass.OPEN_LONG, frozenset({AccountType.CREDIT})),
    OrderBiz.SHORT_SELL: BizSpec(OP_SHORT_SELL, Side.SELL, RiskClass.OPEN_SHORT, frozenset({AccountType.CREDIT})),
    OrderBiz.BUY_TO_RETURN: BizSpec(OP_BUY_TO_RETURN, Side.BUY, RiskClass.REDUCE, frozenset({AccountType.CREDIT})),
    OrderBiz.RETURN_STOCK: BizSpec(OP_RETURN_STOCK, Side.NONE, RiskClass.NON_TRADE, frozenset({AccountType.CREDIT})),
    OrderBiz.SELL_TO_REPAY: BizSpec(OP_SELL_TO_REPAY, Side.SELL, RiskClass.REDUCE, frozenset({AccountType.CREDIT})),
    OrderBiz.DIRECT_REPAY: BizSpec(OP_DIRECT_REPAY, Side.NONE, RiskClass.NON_TRADE, frozenset({AccountType.CREDIT})),
}

PR_TYPE_CODES: dict[PriceType, int] = {
    PriceType.LIMIT: PR_LIMIT,
    PriceType.LATEST: PR_LATEST,
    PriceType.SH_BEST5_IOC: PR_SH_BEST5_IOC,
    PriceType.SH_BEST5_TO_LIMIT: PR_SH_BEST5_TO_LIMIT,
    PriceType.COUNTER_BEST: PR_COUNTER_BEST,
    PriceType.OWN_BEST: PR_OWN_BEST,
    PriceType.SZ_IOC: PR_SZ_IOC,
    PriceType.SZ_BEST5_IOC: PR_SZ_BEST5_IOC,
    PriceType.SZ_FOK: PR_SZ_FOK,
}

_SH_ONLY_PRICE_TYPES = frozenset({PriceType.SH_BEST5_IOC, PriceType.SH_BEST5_TO_LIMIT})
_SZ_ONLY_PRICE_TYPES = frozenset({PriceType.SZ_IOC, PriceType.SZ_BEST5_IOC, PriceType.SZ_FOK})
_PROTECT_PRICE_SUPPORTED = frozenset(
    {
        PriceType.SH_BEST5_IOC,
        PriceType.SH_BEST5_TO_LIMIT,
        PriceType.COUNTER_BEST,
        PriceType.OWN_BEST,
    }
)


@dataclass(frozen=True, slots=True)
class OrderValidationPolicy:
    credit_alias_plain_buy_sell: bool = True
    allow_latest_price: bool = False
    direct_repay_encoding: str = "amount_float_1102"
    sh_best_enabled: bool = False
    market_requires_protect_price: frozenset[InstrumentClass] = frozenset({InstrumentClass.STAR})
    max_order_qty: int = 1_000_000


@dataclass(frozen=True, slots=True)
class PlaceOrderCmd:
    strategy_id: str
    client_order_id: str
    account_id: str
    biz: OrderBiz
    symbol: str | None = None
    qty: int | None = None
    amount_e4: int | None = None
    price_type: PriceType = PriceType.LIMIT
    price_e4: int | None = None
    protect_price_e4: int | None = None
    tags: Mapping[str, str] | None = None
    takeover_id: str | None = None
    takeover_round: int | None = None


@dataclass(frozen=True, slots=True)
class NormalizedOrder:
    strategy_id: str
    client_order_id: str
    account_id: str
    account_type: AccountType
    exchange: str
    symbol: str
    agent_symbol: str
    instrument_class: InstrumentClass | None
    biz: OrderBiz
    risk_class: RiskClass
    side: Side
    price_type: PriceType
    price_e4: int
    protect_price_e4: int | None
    qty: int
    amount_e4: int | None
    op_type: int
    order_type: int
    pr_type: int
    tags: dict[str, str] | None


SHARED_CREDIT_WHITELIST_BIZ: frozenset[OrderBiz] = frozenset(
    {
        OrderBiz.COLLATERAL_BUY,
        OrderBiz.COLLATERAL_SELL,
        OrderBiz.MARGIN_BUY,
        OrderBiz.SELL_TO_REPAY,
        OrderBiz.DIRECT_REPAY,
    }
)
CREDIT_SHORT_SELL_BIZ: frozenset[OrderBiz] = frozenset(
    {
        OrderBiz.SHORT_SELL,
        OrderBiz.BUY_TO_RETURN,
        OrderBiz.RETURN_STOCK,
    }
)
CREDIT_LOCKED_BIZ: frozenset[OrderBiz] = frozenset(
    {
        OrderBiz.MARGIN_BUY,
        OrderBiz.SELL_TO_REPAY,
        OrderBiz.DIRECT_REPAY,
    }
)


def resolve_biz(
    account_type: AccountType,
    biz: OrderBiz,
    *,
    credit_alias_plain_buy_sell: bool = True,
    shared_credit: bool = False,
) -> tuple[OrderBiz, BizSpec]:
    """Normalize plain BUY/SELL alias on CREDIT accounts and check account_type compatibility."""
    resolved = biz
    if account_type is AccountType.CREDIT:
        if shared_credit:
            if biz in (OrderBiz.BUY, OrderBiz.SELL):
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"plain {biz.value} alias is forbidden on shared CREDIT account; use explicit credit biz",
                )
            if biz in CREDIT_SHORT_SELL_BIZ:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"short-selling biz {biz.value} is forbidden on shared CREDIT account (SLO_PRESENT)",
                    data={"reason": "SLO_PRESENT"},
                )
            if biz not in SHARED_CREDIT_WHITELIST_BIZ:
                raise GatewayError(
                    E_INVALID_PARAM,
                    f"biz {biz.value} is not whitelisted on shared CREDIT account",
                )
        elif biz is OrderBiz.BUY:
            if not credit_alias_plain_buy_sell:
                raise GatewayError(E_INVALID_PARAM, "plain BUY disabled on CREDIT account")
            resolved = OrderBiz.COLLATERAL_BUY
        elif biz is OrderBiz.SELL:
            if not credit_alias_plain_buy_sell:
                raise GatewayError(E_INVALID_PARAM, "plain SELL disabled on CREDIT account")
            resolved = OrderBiz.COLLATERAL_SELL

    spec = BIZ_SPECS.get(resolved)
    if spec is None or account_type not in spec.allowed_account_types:
        raise GatewayError(
            E_INVALID_PARAM,
            f"biz {biz.value} not allowed for {account_type.value} account",
        )
    return resolved, spec


def resolve_direct_repay_params(encoding: str, amount_e4: int) -> tuple[int, float | int]:
    """Map DIRECT_REPAY amount_e4 to (order_type, passorder volume) without silent truncation (§6.4.2)."""
    if amount_e4 <= 0 or (amount_e4 % 100) != 0:
        raise GatewayError(
            E_INVALID_PARAM,
            f"DIRECT_REPAY amount_e4 must be positive and cent-aligned (%100==0), got {amount_e4}",
        )
    if encoding == "amount_float_1102":
        return ORDER_TYPE_AMOUNT, e4_to_float(amount_e4)
    if encoding == "amount_float_1101":
        return ORDER_TYPE_VOLUME, e4_to_float(amount_e4)
    if encoding == "amount_int_1101":
        if (amount_e4 % E4) != 0:
            raise GatewayError(
                E_INVALID_PARAM,
                f"amount_int_1101 requires whole yuan (amount_e4 % 10000 == 0), got {amount_e4}",
            )
        return ORDER_TYPE_VOLUME, amount_e4 // E4
    raise GatewayError(E_INVALID_PARAM, f"unknown direct_repay_encoding: {encoding}")


def validate_price_type_matrix(
    price_type: PriceType,
    exchange: str,
    inst_class: InstrumentClass,
    *,
    allow_latest_price: bool = False,
    sh_best_enabled: bool = False,
    market_requires_protect_price: frozenset[InstrumentClass] = frozenset({InstrumentClass.STAR}),
    price_e4: int | None = None,
    protect_price_e4: int | None = None,
    tick_e4: int | None = None,
) -> tuple[int, int | None]:
    """Validate PriceType x InstrumentClass x Exchange matrix (§6.4.3).

    Returns normalized (price_e4, protect_price_e4).
    """
    eff_tick = tick_e4 if (tick_e4 is not None and tick_e4 > 0) else default_tick_e4(inst_class)

    if inst_class is InstrumentClass.CB and price_type is not PriceType.LIMIT:
        raise GatewayError(E_INVALID_PARAM, "convertible bonds only support LIMIT price_type")

    if price_type is PriceType.LIMIT:
        if price_e4 is None or price_e4 <= 0:
            raise GatewayError(E_INVALID_PARAM, "LIMIT order requires price_e4 > 0")
        if not is_tick_aligned(price_e4, eff_tick):
            raise GatewayError(
                E_INVALID_PARAM,
                f"price_e4={price_e4} is not aligned with tick_e4={eff_tick}",
            )
        if protect_price_e4 is not None:
            raise GatewayError(E_INVALID_PARAM, "LIMIT order must not specify protect_price_e4")
        return price_e4, None

    # Non-LIMIT (market) orders
    if price_type is PriceType.LATEST:
        if not allow_latest_price:
            raise GatewayError(E_INVALID_PARAM, "LATEST price_type is disabled by config")
    elif price_type in _SH_ONLY_PRICE_TYPES:
        if exchange != "SH":
            raise GatewayError(E_INVALID_PARAM, f"{price_type.value} is only valid on SH exchange")
    elif price_type in _SZ_ONLY_PRICE_TYPES:
        if exchange != "SZ":
            raise GatewayError(E_INVALID_PARAM, f"{price_type.value} is only valid on SZ exchange")
    elif price_type in (PriceType.COUNTER_BEST, PriceType.OWN_BEST):
        if exchange == "SH" and not sh_best_enabled:
            raise GatewayError(E_INVALID_PARAM, f"{price_type.value} is disabled on SH exchange")

    if protect_price_e4 is not None:
        if price_type not in _PROTECT_PRICE_SUPPORTED:
            raise GatewayError(E_INVALID_PARAM, f"protect_price_e4 not supported for {price_type.value}")
        if protect_price_e4 <= 0 or not is_tick_aligned(protect_price_e4, eff_tick):
            raise GatewayError(
                E_INVALID_PARAM,
                f"invalid protect_price_e4={protect_price_e4} for tick_e4={eff_tick}",
            )
    elif inst_class in market_requires_protect_price:
        if price_type in _PROTECT_PRICE_SUPPORTED:
            raise GatewayError(
                E_INVALID_PARAM,
                f"{inst_class.value} market order {price_type.value} requires protect_price_e4",
            )
        raise GatewayError(
            E_INVALID_PARAM,
            f"{inst_class.value} market order {price_type.value} requires protect_price_e4",
        )

    return 0, protect_price_e4


def normalize_and_validate_order(
    acct: AccountRef,
    cmd: PlaceOrderCmd,
    policy: OrderValidationPolicy,
    *,
    tick_e4: int | None = None,
    shared_credit: bool = False,
) -> NormalizedOrder:
    """Validate and normalize a PlaceOrderCmd before fingerprinting & persistence."""
    if not STRATEGY_ID_RE.match(cmd.strategy_id):
        raise GatewayError(E_INVALID_PARAM, f"invalid strategy_id: {cmd.strategy_id!r}")
    if not cmd.client_order_id or len(cmd.client_order_id.encode("utf-8")) > MAX_CID_BYTES:
        raise GatewayError(E_INVALID_PARAM, "client_order_id must be 1..128 UTF-8 bytes")

    norm_tags: dict[str, str] | None = None
    if cmd.tags is not None:
        norm_tags = {}
        total_len = 0
        for k, v in cmd.tags.items():
            if not isinstance(k, str) or not isinstance(v, str):
                raise GatewayError(E_INVALID_PARAM, "tags keys and values must be strings")
            total_len += len(k.encode("utf-8")) + len(v.encode("utf-8")) + 6
            norm_tags[k] = v
        if total_len > MAX_TAGS_BYTES:
            raise GatewayError(E_INVALID_PARAM, "tags exceeds 1 KiB limit")

    resolved_biz, spec = resolve_biz(
        acct.account_type,
        cmd.biz,
        credit_alias_plain_buy_sell=policy.credit_alias_plain_buy_sell,
        shared_credit=shared_credit,
    )
    if shared_credit and cmd.price_type is not PriceType.LIMIT:
        raise GatewayError(
            E_INVALID_PARAM,
            f"shared CREDIT accounts only support LIMIT orders, got {cmd.price_type.value}",
        )

    if resolved_biz is OrderBiz.DIRECT_REPAY:
        if cmd.qty is not None:
            raise GatewayError(E_INVALID_PARAM, "DIRECT_REPAY must not specify qty")
        if cmd.amount_e4 is None:
            raise GatewayError(E_INVALID_PARAM, "DIRECT_REPAY requires amount_e4")
        if cmd.price_type is not PriceType.LIMIT:
            raise GatewayError(E_INVALID_PARAM, "DIRECT_REPAY requires price_type=LIMIT")
        if cmd.price_e4 not in (None, 0):
            raise GatewayError(E_INVALID_PARAM, "DIRECT_REPAY price_e4 must be 0 or None")
        if cmd.protect_price_e4 is not None:
            raise GatewayError(E_INVALID_PARAM, "DIRECT_REPAY must not specify protect_price_e4")

        order_type, _ = resolve_direct_repay_params(policy.direct_repay_encoding, cmd.amount_e4)
        # Keep raw normalized symbol (empty string if omitted) for fingerprint; agent_symbol applies account default.
        cmd_sym = (cmd.symbol or "").strip().upper()
        if cmd_sym and not DIRECT_REPAY_SYMBOL_RE.match(cmd_sym):
            raise GatewayError(E_INVALID_PARAM, f"invalid DIRECT_REPAY symbol: {cmd.symbol!r}")
        agent_sym = cmd_sym if cmd_sym else acct.direct_repay_symbol.strip().upper()
        if agent_sym and not DIRECT_REPAY_SYMBOL_RE.match(agent_sym):
            raise GatewayError(E_INVALID_PARAM, f"invalid direct_repay_symbol: {agent_sym!r}")
        exch = "NA"
        if cmd_sym.endswith(".SH"):
            exch = "SH"
        elif cmd_sym.endswith(".SZ"):
            exch = "SZ"
        return NormalizedOrder(
            strategy_id=cmd.strategy_id,
            client_order_id=cmd.client_order_id,
            account_id=acct.account_id,
            account_type=acct.account_type,
            exchange=exch,
            symbol=cmd_sym,
            agent_symbol=agent_sym,
            instrument_class=None,
            biz=resolved_biz,
            risk_class=spec.risk_class,
            side=spec.side,
            price_type=PriceType.LIMIT,
            price_e4=0,
            protect_price_e4=None,
            qty=0,
            amount_e4=cmd.amount_e4,
            op_type=spec.op_type,
            order_type=order_type,
            pr_type=PR_LIMIT,
            tags=norm_tags,
        )

    # All other biz types require canonical symbol & positive integer qty
    if cmd.amount_e4 is not None:
        raise GatewayError(E_INVALID_PARAM, f"amount_e4 is only valid for DIRECT_REPAY, not {resolved_biz.value}")
    if not cmd.symbol:
        raise GatewayError(E_INVALID_PARAM, f"{resolved_biz.value} requires symbol")
    canonical_sym, _code, exch = normalize_symbol(cmd.symbol)
    inst_class = classify_symbol(canonical_sym)

    if cmd.qty is None or isinstance(cmd.qty, bool) or cmd.qty <= 0:
        raise GatewayError(E_INVALID_PARAM, f"qty must be positive int, got {cmd.qty!r}")
    if cmd.qty > policy.max_order_qty:
        raise GatewayError(E_INVALID_PARAM, f"qty={cmd.qty} exceeds max_order_qty={policy.max_order_qty}")

    if resolved_biz is OrderBiz.RETURN_STOCK:
        if cmd.price_type is not PriceType.LIMIT:
            raise GatewayError(E_INVALID_PARAM, "RETURN_STOCK requires price_type=LIMIT")
        if cmd.price_e4 not in (None, 0):
            raise GatewayError(E_INVALID_PARAM, "RETURN_STOCK price_e4 must be 0 or None")
        if cmd.protect_price_e4 is not None:
            raise GatewayError(E_INVALID_PARAM, "RETURN_STOCK must not specify protect_price_e4")
        return NormalizedOrder(
            strategy_id=cmd.strategy_id,
            client_order_id=cmd.client_order_id,
            account_id=acct.account_id,
            account_type=acct.account_type,
            exchange=exch,
            symbol=canonical_sym,
            agent_symbol=canonical_sym,
            instrument_class=inst_class,
            biz=resolved_biz,
            risk_class=spec.risk_class,
            side=spec.side,
            price_type=PriceType.LIMIT,
            price_e4=0,
            protect_price_e4=None,
            qty=cmd.qty,
            amount_e4=None,
            op_type=spec.op_type,
            order_type=ORDER_TYPE_VOLUME,
            pr_type=PR_LIMIT,
            tags=norm_tags,
        )

    # Trade orders: BUY-side lot validation
    if spec.side is Side.BUY:
        validate_buy_qty(inst_class, cmd.qty)

    norm_price_e4, norm_protect_e4 = validate_price_type_matrix(
        cmd.price_type,
        exch,
        inst_class,
        allow_latest_price=policy.allow_latest_price,
        sh_best_enabled=policy.sh_best_enabled,
        market_requires_protect_price=policy.market_requires_protect_price,
        price_e4=cmd.price_e4,
        protect_price_e4=cmd.protect_price_e4,
        tick_e4=tick_e4,
    )

    return NormalizedOrder(
        strategy_id=cmd.strategy_id,
        client_order_id=cmd.client_order_id,
        account_id=acct.account_id,
        account_type=acct.account_type,
        exchange=exch,
        symbol=canonical_sym,
        agent_symbol=canonical_sym,
        instrument_class=inst_class,
        biz=resolved_biz,
        risk_class=spec.risk_class,
        side=spec.side,
        price_type=cmd.price_type,
        price_e4=norm_price_e4,
        protect_price_e4=norm_protect_e4,
        qty=cmd.qty,
        amount_e4=None,
        op_type=spec.op_type,
        order_type=ORDER_TYPE_VOLUME,
        pr_type=PR_TYPE_CODES[cmd.price_type],
        tags=norm_tags,
    )
