"""PEP 561 strict typing probe for an installed ``qmt-gateway-sdk`` wheel (run via ``mypy --strict``)."""

from __future__ import annotations

from typing import assert_type

from qmt_gateway.domain.nb_wire import SysPingResultDTO
from qmt_gateway.sdk import (
    ClientHandlers,
    ClientState,
    GatewayClient,
    NbEvent,
    OrderBiz,
    OrderSnapshot,
    OrderState,
    PlaceOrderResultDTO,
    PriceType,
    TlsClientSettings,
)


def _on_event(ev: NbEvent) -> None:
    assert_type(ev.seq, int)
    assert_type(ev.acc, str)


def _on_state(state: ClientState, detail: str | None) -> None:
    assert_type(state, ClientState)
    _ = detail


async def _probe() -> None:
    client = GatewayClient(
        "wss://127.0.0.1:8443/qgw",
        "alpha1",
        "s" * 43,
        accounts=["htsc_stock_01"],
        tls=TlsClientSettings(ca_file="/tmp/ca.pem", min_version="TLSv1_3"),
        channel_binding="required",
        seq_store_path=None,
        handlers=ClientHandlers(on_event=_on_event, on_connection_state=_on_state),
        codecs=("msgpack", "json"),
        ws_headers=[("X-Edge-Token", "example")],
    )
    assert_type(client.state, ClientState)

    reply = await client.sys_ping(timeout=5.0)
    assert_type(reply, SysPingResultDTO)
    assert_type(reply.server_us, int)

    placed = await client.place_order(
        account_id="htsc_stock_01",
        biz=OrderBiz.BUY,
        symbol="600000.SH",
        qty=100,
        price_type=PriceType.LIMIT,
        price_e4=102300,
    )
    assert_type(placed, PlaceOrderResultDTO)
    assert_type(placed.order, OrderSnapshot)
    assert_type(placed.order.order_uid, int)
    assert_type(placed.order.state, OrderState)

    listed = await client.query_orders(account_id="htsc_stock_01", states=[OrderState.SUBMITTED])
    assert_type(listed.orders, list[OrderSnapshot])
