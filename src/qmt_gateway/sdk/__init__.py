"""Official northbound client SDK (design D21, doc/design.md §20.11).

Depends only on ``qmt_gateway.{protocol,domain,transport,constants,clock,errors}``, the standard library and
``msgspec`` — never on the Gateway runtime (service/core/storage/northbound/web).

Minimal use::

    client = GatewayClient("tcp://127.0.0.1:7201", "alpha1", secret, accounts=["htsc_stock_01"],
                           handlers=ClientHandlers(on_event=handle_event))
    await client.start()
    await client.wait_ready(timeout=30)
    res = await client.place_order(account_id="htsc_stock_01", biz="BUY", symbol="600000.SH", qty=100,
                                   price_type="LIMIT", price_e4=102300)
    await client.close()
"""

from qmt_gateway.domain.enums import (
    AccountReadiness,
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    QuoteLevel,
)
from qmt_gateway.domain.models import (
    AckPayload,
    CreditAsset,
    CreditDebt,
    OrderSnapshot,
    Position,
    QuoteSnapshot,
    StockAsset,
    TradeReport,
)
from qmt_gateway.domain.nb_wire import (
    AccountMappingDTO,
    AccountStatusDTO,
    CancelAllResultDTO,
    CancelOrderResultDTO,
    ConfirmTakeoverResultDTO,
    DiscoveredAccountDTO,
    DiscoveryAgentDTO,
    GetAccountMappingsResultDTO,
    GetAllocationResultDTO,
    GetDiscoveredAccountsResultDTO,
    GetSessionPolicyResultDTO,
    PlaceOrderResultDTO,
    SubscribeQuotesResultDTO,
    TakeoverUnresolvedItemDTO,
)
from qmt_gateway.sdk.client import ClientHooks, ClientStats, GatewayClient
from qmt_gateway.sdk.errors import (
    ClientFailedError,
    ConfigError,
    GatewayError,
    SdkUsageError,
    SeqStoreError,
    SeqStoreFailedError,
)
from qmt_gateway.sdk.types import (
    ClientHandlers,
    ClientState,
    EndInfo,
    NbEvent,
    SessionInfo,
    TlsClientSettings,
    ZmqClientSettings,
)

__all__ = [
    "AccountMappingDTO",
    "AccountReadiness",
    "AccountStatusDTO",
    "AccountType",
    "AckPayload",
    "CancelAllResultDTO",
    "CancelOrderResultDTO",
    "CancelState",
    "ClientFailedError",
    "ClientHandlers",
    "ClientHooks",
    "ClientState",
    "ClientStats",
    "ConfigError",
    "ConfirmTakeoverResultDTO",
    "CreditAsset",
    "CreditDebt",
    "DiscoveredAccountDTO",
    "DiscoveryAgentDTO",
    "EndInfo",
    "GatewayClient",
    "GatewayError",
    "GetAccountMappingsResultDTO",
    "GetAllocationResultDTO",
    "GetDiscoveredAccountsResultDTO",
    "GetSessionPolicyResultDTO",
    "NbEvent",
    "OrderBiz",
    "OrderSnapshot",
    "OrderState",
    "PlaceOrderResultDTO",
    "Position",
    "PriceType",
    "QuoteLevel",
    "QuoteSnapshot",
    "SdkUsageError",
    "SeqStoreError",
    "SeqStoreFailedError",
    "SessionInfo",
    "StockAsset",
    "SubscribeQuotesResultDTO",
    "TakeoverUnresolvedItemDTO",
    "TlsClientSettings",
    "TradeReport",
    "ZmqClientSettings",
]
