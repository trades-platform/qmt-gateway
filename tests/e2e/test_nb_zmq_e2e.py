"""Northbound ZMQ + split quote channel end-to-end test (tasks §8.1): T-NB-ZMQ-70."""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import random
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_SESSION_CLOSED,
    MSG_RPC_RESP,
    STATUS_CANCELED,
    STATUS_PART_CANCEL,
    STATUS_PART_SUCC,
    STATUS_REPORTED,
    STATUS_SUCCEEDED,
)
from qmt_gateway.northbound.runtime import NorthboundHandle, start_northbound
from qmt_gateway.northbound.session import NbSession, NbState
from qmt_gateway.sdk import (
    ClientHandlers,
    ClientState,
    GatewayClient,
    NbEvent,
    QuoteSnapshot,
    TlsClientSettings,
    ZmqClientSettings,
)
from qmt_gateway.service import GatewayService
from qmt_gateway.transport.tls import CB_TYPE_CERT_SHA256
from tests.helpers.nb_harness import STOCK, config_yaml, secret_for
from tests.helpers.pki import PkiMaterial, cert_fingerprint
from tests.helpers.scripted_agent import ScriptedAgent, connect_ready_agent, wait_until

pytestmark = [pytest.mark.e2e]

SID_ZMQ = "alpha1"
SID_SPLIT = "split1"
GATEWAY_ID = "qgw-test"
NB_TIMING: dict[str, Any] = {"hb_interval_ms": 5000, "hb_timeout_ms": 60000, "duplicate_probe_timeout_ms": 6000}


def _write_curve_files(directory: Path, name: str, pub: bytes, sec: bytes) -> tuple[Path, Path]:
    directory.mkdir(parents=True, exist_ok=True)
    pub_p = directory / f"{name}.pub"
    sec_p = directory / f"{name}.key"
    pub_p.write_text(pub.decode("ascii") + "\n", encoding="utf-8")
    sec_p.write_text(sec.decode("ascii") + "\n", encoding="utf-8")
    if sys.platform != "win32":
        os.chmod(sec_p, 0o600)
    return pub_p, sec_p


async def _tick_until(clock: FakeClock, pred: Callable[[], bool], step: float = 0.25, timeout: float = 10.0) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not pred():
        assert loop.time() < deadline, "condition not met"
        clock.advance(step)
        await asyncio.sleep(0.01)


class _Broker:
    """Minimal scripted counter matching tests/e2e/test_nb_e2e.py for place/cancel/fill/query."""

    def __init__(self) -> None:
        self.book: dict[str, dict[str, Any]] = {}
        self.trades: list[dict[str, Any]] = []
        self.places: list[dict[str, Any]] = []
        self.cancels: list[dict[str, Any]] = []
        self.aseq = 0
        self.agent: ScriptedAgent | None = None
        self.svc: GatewayService | None = None
        self._ids = itertools.count(1)

    def handlers(self) -> dict[str, Any]:
        return {
            "place_order": self._place,
            "cancel_order": self._cancel,
            "query_orders": self._query_orders,
            "query_trades": self._query_trades,
        }

    def _day(self) -> str:
        assert self.svc is not None
        return self.svc.clock.trading_day()

    def _push(self, t: str, p: Mapping[str, Any]) -> None:
        assert self.agent is not None
        self.aseq += 1
        self.agent.send(t=t, aseq=self.aseq, p=dict(p))

    def _place(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        self.places.append(p)
        sysid = f"ZE2E{next(self._ids):06d}"
        row = {
            "broker_account_id": p["broker_account_id"],
            "account_type": p["account_type"],
            "order_sys_id": sysid,
            "exchange": "SH",
            "instrument": "600000",
            "symbol": p["symbol"],
            "status": STATUS_REPORTED,
            "price": p["price"],
            "volume": p["volume"],
            "traded_volume": 0,
            "remark": p["broker_tag"],
            "insert_date": self._day(),
        }
        self.book[sysid] = row
        agent.send(t=MSG_RPC_RESP, id=rid, p={"dispatched": True, "broker_tag": p["broker_tag"], "aseq_at": self.aseq})
        self._push("order_update", row)

    def _cancel(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        self.cancels.append(p)
        agent.send(t=MSG_RPC_RESP, id=rid, p={"accepted": True, "aseq_at": self.aseq})
        row = self.book[p["broker_order_id"]]
        row["status"] = STATUS_PART_CANCEL if row["traded_volume"] else STATUS_CANCELED
        self._push("order_update", row)

    def fill(self, sysid: str, qty: int) -> None:
        row = self.book[sysid]
        row["traded_volume"] += qty
        row["status"] = STATUS_SUCCEEDED if row["traded_volume"] == row["volume"] else STATUS_PART_SUCC
        trade = {
            "broker_account_id": row["broker_account_id"],
            "account_type": row["account_type"],
            "trade_id": f"ZT{next(self._ids):06d}",
            "order_sys_id": sysid,
            "exchange": "SH",
            "instrument": "600000",
            "symbol": row["symbol"],
            "price": row["price"],
            "volume": qty,
            "amount": row["price"] * qty,
            "trade_date": self._day(),
            "remark": row["remark"],
        }
        self.trades.append(trade)
        self._push("trade", trade)
        self._push("order_update", row)

    def _query_orders(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        rows = [dict(r) for r in self.book.values() if r["broker_account_id"] == p["broker_account_id"]]
        agent.send(
            t=MSG_RPC_RESP,
            id=rid,
            p={"orders": rows, "count": len(rows), "total_seen": len(rows), "aseq_at": self.aseq},
        )

    def _query_trades(self, agent: ScriptedAgent, rid: int, p: dict[str, Any]) -> None:
        rows = [dict(t) for t in self.trades if t["broker_account_id"] == p["broker_account_id"]]
        agent.send(
            t=MSG_RPC_RESP,
            id=rid,
            p={"trades": rows, "count": len(rows), "total_seen": len(rows), "aseq_at": self.aseq},
        )


def _uid(e: NbEvent) -> int:
    p = e.payload
    order = getattr(p, "order", None)
    return int(getattr(order if order is not None else p, "order_uid"))


class _Recorder:
    def __init__(self) -> None:
        self.events: list[NbEvent] = []
        self.quotes: list[QuoteSnapshot] = []

    def handlers(self) -> ClientHandlers:
        return ClientHandlers(on_event=self.events.append, on_quote=self.quotes.append)

    def seqs(self, acc: str = STOCK) -> list[int]:
        return [e.seq for e in self.events if e.acc == acc]

    def last(self) -> int:
        seqs = self.seqs()
        return seqs[-1] if seqs else 0

    def state_of(self, uid: int) -> str | None:
        snaps = [e.payload for e in self.events if e.type == "order_update" and _uid(e) == uid]
        return str(getattr(snaps[-1], "state")) if snaps else None

    def acks(self, uid: int, kind: str) -> list[Any]:
        return [
            e.payload
            for e in self.events
            if e.type == "ack" and _uid(e) == uid and getattr(e.payload, "kind", None) == kind
        ]


def _stored(store: Path, acc: str = STOCK) -> int | None:
    try:
        rec = json.loads(store.read_bytes())["accounts"].get(acc)
    except (OSError, ValueError):
        return None
    return None if rec is None else int(rec["seq"])


async def test_nb_zmq_70_curve_order_cancel_replay_reconnect_and_tls_split_quotes(
    tmp_path: Path, pki: PkiMaterial
) -> None:
    """T-NB-ZMQ-70: SDK over CURVE zmq+tcp places, cancels, replays missed events across reconnect & restart;
    a second split session over tls:// + CURVE quote channel receives quotes without quote frames on tls://."""
    zmq = pytest.importorskip("zmq")
    z85 = pytest.importorskip("zmq.utils.z85")

    srv_pub, srv_sec = zmq.curve_keypair()
    qch_pub, qch_sec = zmq.curve_keypair()
    cli1_pub, cli1_sec = zmq.curve_keypair()
    cli2_pub, cli2_sec = zmq.curve_keypair()

    srv_pub_f, srv_sec_f = _write_curve_files(tmp_path / "keys", "srv", srv_pub, srv_sec)
    qch_pub_f, qch_sec_f = _write_curve_files(tmp_path / "keys", "qch", qch_pub, qch_sec)
    cli1_pub_f, cli1_sec_f = _write_curve_files(tmp_path / "keys", "cli1", cli1_pub, cli1_sec)
    cli2_pub_f, cli2_sec_f = _write_curve_files(tmp_path / "keys", "cli2", cli2_pub, cli2_sec)

    db_path = tmp_path / "gateway.db"
    yaml_text = config_yaml(
        db_path,
        strategies={
            SID_ZMQ: {
                "allowed_accounts": [STOCK],
                "zmq_curve_public_keys": [cli1_pub.decode("ascii")],
            },
            SID_SPLIT: {
                "allowed_accounts": [STOCK],
                "zmq_curve_public_keys": [cli2_pub.decode("ascii")],
            },
        },
        listeners=[
            {
                "url": "zmq+tcp://127.0.0.1:0",
                "zmq": {"curve": {"public_key_file": str(srv_pub_f), "secret_key_file": str(srv_sec_f)}},
            },
            {
                "url": "tls://127.0.0.1:0",
                "exposure": "lan",
                "tls": {
                    "cert_file": str(pki.server_a_cert),
                    "key_file": str(pki.server_a_key),
                    "client_auth": "required",
                    "client_ca_file": str(pki.ca_cert),
                },
            },
        ],
        northbound={
            "gateway_id": GATEWAY_ID,
            **NB_TIMING,
            "quote_channel": {
                "url": "zmqpub+tcp://127.0.0.1:0",
                "curve": {"public_key_file": str(qch_pub_f), "secret_key_file": str(qch_sec_f)},
            },
        },
    )
    cfg = load_config_text(yaml_text)
    gw_clock = FakeClock()
    broker = _Broker()
    svc = await GatewayService.start(cfg, clock=gw_clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False)
    broker.svc = svc
    agent = await connect_ready_agent(svc, handlers=broker.handlers())
    broker.agent = agent
    nb: NorthboundHandle | None = await start_northbound(svc, cfg, run_ticker=False)
    assert nb is not None

    zmq_url = nb.bound_addresses[0]
    tls_url = nb.bound_addresses[1]
    assert zmq_url.startswith("zmq+tcp://") and tls_url.startswith("tls://")

    store1 = tmp_path / "alpha1.seq.json"
    c1_clock = FakeClock()
    c2_clock = FakeClock()
    rec1 = _Recorder()
    rec2 = _Recorder()
    rec_replay = _Recorder()

    cli1 = GatewayClient(
        zmq_url,
        SID_ZMQ,
        secret_for(SID_ZMQ),
        accounts=[STOCK],
        zmq=ZmqClientSettings(
            server_public_key=srv_pub.decode("ascii"),
            public_key_file=str(cli1_pub_f),
            secret_key_file=str(cli1_sec_f),
        ),
        channel_binding="required",
        expected_gateway_id=GATEWAY_ID,
        seq_store_path=str(store1),
        initial_replay="earliest",
        handlers=rec1.handlers(),
        clock=c1_clock,
        rng=random.Random(20261210),
    )
    cli2 = GatewayClient(
        tls_url,
        SID_SPLIT,
        secret_for(SID_SPLIT),
        accounts=[STOCK],
        tls=TlsClientSettings(
            ca_file=str(pki.ca_cert),
            cert_file=str(pki.client_ok_cert),
            key_file=str(pki.client_ok_key),
        ),
        zmq=ZmqClientSettings(
            server_public_key=qch_pub.decode("ascii"),
            public_key_file=str(cli2_pub_f),
            secret_key_file=str(cli2_sec_f),
        ),
        channel_mode="split",
        channel_binding="required",
        expected_gateway_id=GATEWAY_ID,
        handlers=rec2.handlers(),
        clock=c2_clock,
        rng=random.Random(20261211),
    )
    cli1_fresh: GatewayClient | None = None
    try:
        # ---- 1. CURVE zmq+tcp connect + place + fill + cancel
        await cli1.start()
        await _tick_until(c1_clock, lambda: cli1.state is ClientState.LIVE)
        s1: NbSession | None = nb.hub.active.get(SID_ZMQ)
        assert s1 is not None and s1.state is NbState.ACTIVE
        assert s1.security.transport == "zmq+tcp" and s1.security.encrypted is True
        assert s1.security.cb_type == "qgw-curve-server-key"
        assert s1.security.cb_candidates == (z85.decode(srv_pub),)
        assert s1.security.curve_client_key == cli1_pub.decode("ascii")

        r1 = await cli1.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=100, price_e4=100_000)
        uid1 = r1.order.order_uid
        await wait_until(lambda: rec1.state_of(uid1) == "ACCEPTED")
        assert [a.accepted for a in rec1.acks(uid1, "PLACE")] == [True]
        sys1 = svc._app.oms.get_or_load(uid1).broker_order_id  # type: ignore[union-attr]
        assert sys1 is not None
        broker.fill(sys1, 100)
        await wait_until(lambda: rec1.state_of(uid1) == "FILLED")

        r_cancel = await cli1.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=200, price_e4=100_000)
        uid_cancel = r_cancel.order.order_uid
        await wait_until(lambda: rec1.state_of(uid_cancel) == "ACCEPTED")
        cres = await cli1.cancel_order(account_id=STOCK, order_uid=uid_cancel)
        await wait_until(lambda: rec1.state_of(uid_cancel) == "CANCELLED")
        assert [a.cancel_uid for a in rec1.acks(uid_cancel, "CANCEL")] == [cres.cancel_uid]

        # ---- 2. Order while connected -> disconnect -> fill while offline -> reconnect replay
        r2 = await cli1.place_order(account_id=STOCK, biz="BUY", symbol="600000.SH", qty=200, price_e4=100_000)
        uid2 = r2.order.order_uid
        await wait_until(lambda: rec1.state_of(uid2) == "ACCEPTED")
        sys2 = svc._app.oms.get_or_load(uid2).broker_order_id  # type: ignore[union-attr]
        assert sys2 is not None

        s1_before = nb.hub.active[SID_ZMQ]
        nb.hub.evict(s1_before, "server_stop", nb.hub._bye(s1_before, E_SESSION_CLOSED, "server_stop"))
        await wait_until(lambda: cli1.state is ClientState.BACKOFF and SID_ZMQ not in nb.hub.active)
        seen_before_cut = rec1.last()
        assert rec1.seqs() == list(range(1, seen_before_cut + 1))

        broker.fill(sys2, 200)
        await wait_until(lambda: svc._app.oms.get_or_load(uid2).state.value == "FILLED")  # type: ignore[union-attr]

        await _tick_until(c1_clock, lambda: cli1.state is ClientState.LIVE and cli1.stats.sessions >= 2)
        await wait_until(lambda: rec1.state_of(uid2) == "FILLED")
        all_own = [
            int(r[0])
            for r in svc._app.db.conn.execute(
                "SELECT seq FROM account_events WHERE account_id = ? AND owner_strategy_id = ? ORDER BY seq",
                (STOCK, SID_ZMQ),
            ).fetchall()
        ]
        assert rec1.seqs() == all_own
        await _tick_until(c1_clock, lambda: _stored(store1) == all_own[-1])
        await cli1.close()

        # ---- 3. Fresh SDK instance over CURVE zmq+tcp replays entire stream from earliest
        fresh_clock = FakeClock()
        cli1_fresh = GatewayClient(
            zmq_url,
            SID_ZMQ,
            secret_for(SID_ZMQ),
            accounts=[STOCK],
            zmq=ZmqClientSettings(
                server_public_key=srv_pub.decode("ascii"),
                public_key_file=str(cli1_pub_f),
                secret_key_file=str(cli1_sec_f),
            ),
            channel_binding="required",
            expected_gateway_id=GATEWAY_ID,
            initial_replay="earliest",
            handlers=rec_replay.handlers(),
            clock=fresh_clock,
            rng=random.Random(20261212),
        )
        await cli1_fresh.start()
        await _tick_until(fresh_clock, lambda: cli1_fresh.state is ClientState.LIVE and rec_replay.seqs() == all_own)

        # ---- 4. Second session: tls:// main channel + CURVE split quote channel
        await cli2.start()
        await _tick_until(c2_clock, lambda: cli2.state is ClientState.LIVE)
        s2 = nb.hub.active.get(SID_SPLIT)
        assert s2 is not None and s2.channel_mode == "split"
        assert s2.security.transport == "tls" and s2.security.cb_type == CB_TYPE_CERT_SHA256
        assert s2.security.client_cert_sha256 == cert_fingerprint(pki.client_ok_cert)
        assert nb.hub.quote_channel is not None

        await wait_until(
            lambda: nb.hub.quote_channel is not None
            and nb.hub.quote_channel.publisher.active_subscribers >= 1  # type: ignore[attr-defined]
        )
        await cli2.subscribe_quotes(["600000.SH"])
        await asyncio.sleep(0.05)

        tls_sent_before = int(s2.peer.stats().frames_out)
        row = [
            "600000.SH", 1765000010000, 11.23, 10.10, 11.30, 10.05, 10.00,
            5000, 56000.0, [11.22], [10], [11.23], [10], 0,
        ]
        svc._app.quotes.ingest_rows("htsc-01", [row], gw_clock.now_us())
        await wait_until(lambda: any(q.last_e4 == 112300 for q in rec2.quotes), timeout=3.0)
        assert any(q.symbol == "600000.SH" and q.exch_ts_ms == 1765000010000 for q in rec2.quotes)
        # Main tls:// session did not carry the split quote frame; quote channel published it.
        assert int(s2.peer.stats().frames_out) == tls_sent_before
        assert int(nb.hub.quote_channel.publisher.metrics_snapshot().get("nb_qch_published_total", 0)) >= 1
    finally:
        if cli1_fresh is not None:
            await cli1_fresh.close()
        await cli2.close()
        await cli1.close()
        await nb.stop(0.5)
        agent.close()
        await svc.stop(grace_s=0.2)
