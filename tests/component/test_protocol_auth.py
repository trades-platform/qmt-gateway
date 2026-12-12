"""Component tests for protocol, auth gate, duplicate-probe lock, and quarantine (T-PRO-01..07, T-AUT-01..10)."""

from __future__ import annotations

import asyncio
from pathlib import Path
import time
from types import SimpleNamespace
from typing import Any, cast

import pytest

from qmt_gateway.clock import FakeClock
from qmt_gateway.config import load_config_text
from qmt_gateway.constants import (
    E_AGENT_QUARANTINED,
    E_AUTH_FAILED,
    E_BUSY,
    E_DUPLICATE_AGENT_INSTANCE,
    E_FORBIDDEN,
    E_TIMEOUT,
    E_UNAUTHENTICATED,
    E_UNSUPPORTED_VERSION,
    MSG_AUTH_FAIL,
    MSG_HB,
    MSG_REGISTER,
    MSG_REGISTER_ACK,
    MSG_RPC_REQ,
    MSG_RPC_RESP,
)
from qmt_gateway.errors import GatewayError
from qmt_gateway.protocol.codec import CODEC_JSON, CODEC_MSGPACK, decode_envelope, decode_payload_dict, encode_envelope
from qmt_gateway.protocol.handshake import ChurnVerdict, LinkChurnTracker, is_link_loss
from qmt_gateway.service import GatewayService
from qmt_gateway.transport.registry import create_client
from qmt_gateway.transport.spi import ClientTransport, Prio, TransportOptions

TOK_A = "agent_a_secret_token_must_be_at_least_32_chars"
TOK_B = "agent_b_secret_token_must_be_at_least_32_chars"


async def _wait_until(pred: Any, timeout: float = 5.0, interval: float = 0.01) -> None:
    deadline = time.perf_counter() + timeout
    while time.perf_counter() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s")


def _make_gw_config(db_path: Path, scheme: str = "tcp", **overrides: Any) -> Any:
    hb_to = overrides.get("hb_timeout_ms", 5000)
    auth_to = overrides.get("auth_timeout_ms", 3000)
    dup_to = overrides.get("duplicate_probe_timeout_ms", 300)
    codec_pref = overrides.get("codec_preference", "[json, msgpack]")
    ban_max = overrides.get("ban_max_failures", 5)
    ep = f"{scheme}://127.0.0.1:0"
    return load_config_text(
        f"""
node_id: "1"
database:
  path: "{db_path.as_posix()}"
agent_listen:
  endpoints: ["{ep}"]
  codec_preference: {codec_pref}
  hb_interval_ms: 1000
  hb_timeout_ms: {hb_to}
  auth_timeout_ms: {auth_to}
  duplicate_probe_timeout_ms: {dup_to}
  auth_fail_ban: {{max_failures: {ban_max}, window_s: 60, ban_s: 300}}
  flap: {{max_replacements: 3, window_s: 30, quarantine_s: 60}}
agents:
  htsc-01: {{provider: htsc, auth_token: "{TOK_A}"}}
  gj-01:   {{provider: gjzq, auth_token: "{TOK_B}"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  gj_stock_01:   {{agent_id: gj-01,   broker_account_id: "8880001", account_type: STOCK}}
quotes:
  source_agents: [htsc-01, gj-01]
"""
    )


class _ScriptedClient:
    def __init__(self, url: str, *, auto_pong: bool = True, auto_recon: bool = True) -> None:
        self.url = url
        self.auto_pong = auto_pong
        self.auto_recon = auto_recon
        self.codec = CODEC_JSON
        self.rx: asyncio.Queue[tuple[Any, str]] = asyncio.Queue()
        self.disconnected = asyncio.Event()
        self.cli: ClientTransport = create_client(url, TransportOptions(), self)

    async def connect(self) -> None:
        await self.cli.connect(2.0)

    def on_frame(self, frame: bytes) -> None:
        env, c = decode_envelope(frame)
        if env.t == MSG_REGISTER_ACK:
            p = decode_payload_dict(env.p, c)
            self.codec = p.get("codec", CODEC_JSON)
        elif env.t == MSG_RPC_REQ:
            if env.m == "sys.ping" and self.auto_pong:
                self.send(t=MSG_RPC_RESP, id=env.id, p={"pong": True})
            elif self.auto_recon and env.m in ("query_orders", "query_trades", "query_positions", "query_account"):
                if env.m == "query_orders":
                    self.send(t=MSG_RPC_RESP, id=env.id, p={"orders": [], "count": 0, "total_seen": 0, "aseq_at": 0})
                elif env.m == "query_trades":
                    self.send(t=MSG_RPC_RESP, id=env.id, p={"trades": [], "count": 0, "total_seen": 0, "aseq_at": 0})
                elif env.m == "query_positions":
                    self.send(t=MSG_RPC_RESP, id=env.id, p={"positions": [], "aseq_at": 0})
                elif env.m == "query_account":
                    self.send(
                        t=MSG_RPC_RESP,
                        id=env.id,
                        p={"account": {"broker_account_id": "8880001", "account_type": "STOCK"}, "aseq_at": 0},
                    )
        self.rx.put_nowait((env, c))

    def on_disconnect(self, reason: str) -> None:
        self.disconnected.set()

    def send(self, *, t: str, p: Any = None, id: int | None = None, v: int = 1, codec: str | None = None) -> None:
        raw = encode_envelope(t=t, ts_us=1764633600000000, codec=codec or self.codec, v=v, id=id, p=p)
        self.cli.send(raw, prio=Prio.HI)

    async def recv_type(self, expected_t: str, timeout: float = 5.0) -> tuple[Any, str]:
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            rem = max(0.01, deadline - asyncio.get_running_loop().time())
            env, c = await asyncio.wait_for(self.rx.get(), timeout=rem)
            if env.t == expected_t:
                return env, c

    def close(self) -> None:
        self.cli.close("test_done")


def _reg_payload(
    agent_id: str = "htsc-01",
    provider: str = "htsc",
    token: str = TOK_A,
    instance_id: str = "inst-1",
    accounts: list[dict[str, str]] | None = None,
    codecs: list[str] | None = None,
    dispatch_mode: str = "resident",
) -> dict[str, Any]:
    return {
        "agent_id": agent_id,
        "provider": provider,
        "instance_id": instance_id,
        "auth_token": token,
        "accounts": accounts if accounts is not None else [{"broker_account_id": "8880001", "account_type": "STOCK"}],
        "codecs": codecs if codecs is not None else ["json", "msgpack"],
        "agent_version": "1.0.0",
        "py_version": "3.6.8",
        "dispatch_mode": dispatch_mode,
        "caps": [],
        "missing_api": [],
        "aseq_head": 0,
        "retx_low_aseq": 0,
        "retx_overflow": False,
        "active_quote_subs": [],
        "whole_quote_active": False,
        "boot_us": 1764630000000000,
        "host": "test-host",
    }


def _hb_payload(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "aseq_head": 0,
        "retx_len": 0,
        "retx_overflow": False,
        "disp_q": 0,
        "disp_busy_ms": 0,
        "gil_lag_p99_ms": 0.0,
        "last_cb_us": 0,
        "mode": "resident",
        "degraded": False,
    }
    base.update(overrides)
    return base


@pytest.mark.parametrize("scheme", ["tcp"])
async def test_aut_01_02_03_05_06_07_and_pro_07_auth_gate(tmp_path: Path, scheme: str) -> None:
    clock = FakeClock()
    cfg = _make_gw_config(tmp_path / f"gw_{scheme}.db", scheme=scheme, auth_timeout_ms=500, ban_max_failures=5)
    svc = await GatewayService.start(cfg, clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False)
    url = svc.bound_addresses[0]
    clients: list[_ScriptedClient] = []
    try:
        # T-PRO-07: Wrong protocol version -> E_UNSUPPORTED_VERSION
        c0 = _ScriptedClient(url)
        clients.append(c0)
        await c0.connect()
        c0.send(t=MSG_REGISTER, id=1, v=99, p=_reg_payload())
        env0, _ = await c0.recv_type(MSG_AUTH_FAIL)
        assert env0.e.code == E_UNSUPPORTED_VERSION
        c0.close()

        # T-AUT-03: Preauth non-register frame -> E_UNAUTHENTICATED, business_frames_total == 0
        c1 = _ScriptedClient(url)
        clients.append(c1)
        await c1.connect()
        c1.send(t=MSG_HB, p=_hb_payload())
        env1, _ = await c1.recv_type(MSG_AUTH_FAIL)
        assert env1.e.code == E_UNAUTHENTICATED
        assert svc._app.agents.business_frames_total == 0
        c1.close()

        # T-AUT-01 & T-AUT-06: Wrong token & token bound to another agent_id -> E_AUTH_FAILED
        c2 = _ScriptedClient(url)
        clients.append(c2)
        await c2.connect()
        c2.send(t=MSG_REGISTER, id=1, p=_reg_payload(agent_id="htsc-01", token=TOK_B))
        env2, _ = await c2.recv_type(MSG_AUTH_FAIL)
        assert env2.e.code == E_AUTH_FAILED
        assert svc._app.agents.business_frames_total == 0
        c2.close()

        # T-AUT-07: Account set mismatch -> E_FORBIDDEN + diff
        c3 = _ScriptedClient(url)
        clients.append(c3)
        await c3.connect()
        c3.send(
            t=MSG_REGISTER,
            id=1,
            p=_reg_payload(accounts=[{"broker_account_id": "9999999", "account_type": "STOCK"}]),
        )
        env3, _ = await c3.recv_type(MSG_AUTH_FAIL)
        assert env3.e.code == E_FORBIDDEN
        assert env3.e.data["missing"] == [{"broker_account_id": "8880001", "account_type": "STOCK"}]
        assert env3.e.data["unexpected"] == [{"broker_account_id": "9999999", "account_type": "STOCK"}]
        c3.close()

        # T-AUT-02: Auth timeout closes the TCP connection and counts toward the ban.
        c4 = _ScriptedClient(url)
        clients.append(c4)
        await c4.connect()
        await _wait_until(lambda: len(svc._app.agents._preauth) == 1)
        clock.advance(1.0)
        svc._app.agents.tick()
        await asyncio.wait_for(c4.disconnected.wait(), 5.0)
        c4.close()

        # T-AUT-05: Three more failures reach the five-failure limit and ban the client IP.
        for _ in range(3):
            cf = _ScriptedClient(url)
            clients.append(cf)
            await cf.connect()
            cf.send(t=MSG_REGISTER, id=1, p=_reg_payload(token="wrong_token_padding_to_32_characters_long"))
            await cf.recv_type(MSG_AUTH_FAIL)
            cf.close()
        assert svc._app.limiter.is_banned("127.0.0.1") is True
    finally:
        for cl in clients:
            cl.close()
        await svc.stop()


@pytest.mark.parametrize("scheme", ["tcp"])
async def test_pro_02_04_05_06_codec_negotiation_rpc_and_heartbeat(tmp_path: Path, scheme: str) -> None:
    clock = FakeClock()
    cfg = _make_gw_config(
        tmp_path / f"gw_{scheme}.db", scheme=scheme, codec_preference="[msgpack, json]", hb_timeout_ms=2000
    )
    svc = await GatewayService.start(cfg, clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False)
    url = svc.bound_addresses[0]
    c = _ScriptedClient(url, auto_pong=False)
    try:
        # T-PRO-02: Negotiates msgpack when both prefer msgpack
        await c.connect()
        c.send(t=MSG_REGISTER, id=1, p=_reg_payload(codecs=["msgpack", "json"]))
        ack, ack_c = await c.recv_type(MSG_REGISTER_ACK)
        assert ack_c == CODEC_JSON  # Handshake always JSON
        assert decode_payload_dict(ack.p, ack_c)["codec"] == CODEC_MSGPACK
        await _wait_until(lambda: svc._app.agents.current_link("htsc-01") is not None)

        link = svc._app.agents.current_link("htsc-01")
        assert link is not None and link.codec == CODEC_MSGPACK

        # T-PRO-04: RPC timeout
        fut = asyncio.create_task(link.rpc.call("sys.ping", {}, timeout_s=0.5))
        await _wait_until(lambda: any(p.method == "sys.ping" for p in link.rpc._pending.values()))
        clock.advance(1.0)
        link.rpc.scan_timeouts()
        with pytest.raises(GatewayError) as exc:
            await fut
        assert exc.value.code == E_TIMEOUT

        # T-PRO-05: In-flight cap -> E_BUSY
        link.rpc.max_inflight = 2
        f1 = asyncio.create_task(link.rpc.call("sys.ping", {}, timeout_s=10.0))
        f2 = asyncio.create_task(link.rpc.call("sys.ping", {}, timeout_s=10.0))
        await _wait_until(lambda: len(link.rpc._pending) >= 2)
        with pytest.raises(GatewayError) as exc_busy:
            await link.rpc.call("sys.ping", {}, timeout_s=10.0)
        assert exc_busy.value.code == E_BUSY

        # T-PRO-06: Any inbound frame refreshes liveness; timeout disconnects and fails pending RPCs
        clock.advance(1.5)
        c.send(t=MSG_HB, p=_hb_payload(aseq_head=0), codec=CODEC_MSGPACK)
        await _wait_until(lambda: link.latest_hb is not None)
        svc._app.agents.tick()
        assert svc._app.agents.current_link("htsc-01") is link

        clock.advance(3.0)
        svc._app.agents.tick()
        await asyncio.wait_for(c.disconnected.wait(), 5.0)
        for pending_f in (f1, f2):
            with pytest.raises(GatewayError):
                await pending_f
    finally:
        c.close()
        await svc.stop()


@pytest.mark.parametrize("scheme", ["tcp"])
async def test_aut_08_09_10_duplicate_probe_lock_replace_and_quarantine(tmp_path: Path, scheme: str) -> None:
    clock = FakeClock()
    cfg = _make_gw_config(tmp_path / f"gw_{scheme}.db", scheme=scheme, duplicate_probe_timeout_ms=2500)
    svc = await GatewayService.start(cfg, clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False)
    url = svc.bound_addresses[0]
    clients: list[_ScriptedClient] = []
    try:
        # 1) Live instance A connects
        c_old = _ScriptedClient(url, auto_pong=True)
        clients.append(c_old)
        await c_old.connect()
        c_old.send(t=MSG_REGISTER, id=1, p=_reg_payload(instance_id="inst-A"))
        await c_old.recv_type(MSG_REGISTER_ACK)
        await _wait_until(lambda: svc._app.agents.current_link("htsc-01") is not None)
        link_a = svc._app.agents.current_link("htsc-01")
        assert link_a is not None

        # 2) T-AUT-08 + concurrent register lock: TWO competing instances probe concurrently
        #    Both get E_DUPLICATE_AGENT_INSTANCE and the old link stays active.
        c_dup1 = _ScriptedClient(url)
        c_dup2 = _ScriptedClient(url)
        clients.extend([c_dup1, c_dup2])
        await asyncio.gather(c_dup1.connect(), c_dup2.connect())
        c_dup1.send(t=MSG_REGISTER, id=1, p=_reg_payload(instance_id="inst-B1"))
        c_dup2.send(t=MSG_REGISTER, id=1, p=_reg_payload(instance_id="inst-B2"))
        e1, _ = await c_dup1.recv_type(MSG_AUTH_FAIL)
        e2, _ = await c_dup2.recv_type(MSG_AUTH_FAIL)
        assert e1.e.code == E_DUPLICATE_AGENT_INSTANCE
        assert e2.e.code == E_DUPLICATE_AGENT_INSTANCE
        assert svc._app.agents.current_link("htsc-01") is link_a
        assert any(al.code == "AGENT_DUPLICATE" for al in svc.health().recent_alerts)
        c_dup1.close()
        c_dup2.close()

        # 3) T-AUT-09: Same instance_id reconnects -> supersedes immediately without probe
        c_same = _ScriptedClient(url, auto_pong=False)
        clients.append(c_same)
        await c_same.connect()
        c_same.send(t=MSG_REGISTER, id=1, p=_reg_payload(instance_id="inst-A"))
        await c_same.recv_type(MSG_REGISTER_ACK)
        await asyncio.wait_for(c_old.disconnected.wait(), 5.0)
        c_old.close()

        # 4) T-AUT-09: Old half-open (auto_pong=False) -> replaced after probe timeout (2500ms)
        same_link = svc._app.agents.current_link("htsc-01")
        assert same_link is not None
        c_new1 = _ScriptedClient(url, auto_pong=False)
        clients.append(c_new1)
        await c_new1.connect()
        c_new1.send(t=MSG_REGISTER, id=1, p=_reg_payload(instance_id="inst-C"))
        await _wait_until(lambda: any(p.method == "sys.ping" for p in same_link.rpc._pending.values()))
        clock.advance(3.0)
        svc._app.agents.tick()
        await c_new1.recv_type(MSG_REGISTER_ACK)
        await asyncio.wait_for(c_same.disconnected.wait(), 5.0)
        c_same.close()

        # 5) T-AUT-10: 3rd replacement within 30s triggers 60s quarantine -> 4th register gets E_AGENT_QUARANTINED
        c_new2 = _ScriptedClient(url, auto_pong=True)
        clients.append(c_new2)
        await c_new2.connect()
        c_new2.send(t=MSG_REGISTER, id=1, p=_reg_payload(instance_id="inst-C"))  # 3rd replacement
        await c_new2.recv_type(MSG_REGISTER_ACK)
        c_new1.close()

        c_q = _ScriptedClient(url)
        clients.append(c_q)
        await c_q.connect()
        c_q.send(t=MSG_REGISTER, id=1, p=_reg_payload(instance_id="inst-D"))
        eq, _ = await c_q.recv_type(MSG_AUTH_FAIL)
        assert eq.e.code == E_AGENT_QUARANTINED
        assert eq.e.data["retry_after_ms"] > 0
        # Existing live session c_new2 remains active!
        assert svc._app.agents.current_link("htsc-01") is not None
        flaps = [a for a in svc._app.agents.alerts.recent(1000) if a.code == "AGENT_FLAPPING"]
        assert len(flaps) == 1
        assert flaps[0].data is not None
        assert flaps[0].data["transport"] == scheme
        assert flaps[0].data["hint"] == "utils!isAllowedIP"
        assert "npipe://" in flaps[0].msg
        c_q.close()
        c_new2.close()
    finally:
        for cl in clients:
            cl.close()
        await svc.stop()


async def test_link_churn_alert_coalesces_offline_and_skips_npipe(tmp_path: Path) -> None:
    """T-P2B-23: 4 short-lived TCP register->loss cycles -> one AGENT_LINK_CHURN; cooldown coalesces AGENT_OFFLINE."""
    clock = FakeClock()
    cfg = _make_gw_config(tmp_path / "gw_churn.db", scheme="tcp")
    svc = await GatewayService.start(cfg, clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False)
    url = svc.bound_addresses[0]
    agents = svc._app.agents

    def _count(code: str) -> int:
        return sum(1 for a in agents.alerts.recent(1000) if a.code == code)

    async def _short_lived_cycle() -> None:
        cl = _ScriptedClient(url)
        try:
            await cl.connect()
            cl.send(t=MSG_REGISTER, id=1, p=_reg_payload(instance_id="inst-A"))
            await cl.recv_type(MSG_REGISTER_ACK)
            await _wait_until(lambda: agents.current_link("htsc-01") is not None)
        finally:
            cl.close()
        # Must wait for on_disconnect, otherwise the next register takes the duplicate-probe/supersede path.
        await _wait_until(lambda: agents.current_link("htsc-01") is None)

    try:
        for _ in range(4):
            await _short_lived_cycle()
        churn = [a for a in agents.alerts.recent(1000) if a.code == "AGENT_LINK_CHURN"]
        assert len(churn) == 1
        assert churn[0].level == "ERROR"
        assert churn[0].data is not None
        assert churn[0].data["transport"] == "tcp"
        assert churn[0].data["drops"] == 4
        assert churn[0].data["hint"] == "utils!isAllowedIP"
        assert is_link_loss("tcp", churn[0].data["last_reason"])  # eof or conn_error:* (RST on unread data)
        assert "npipe://" in churn[0].msg
        assert _count("AGENT_OFFLINE") == 3

        await _short_lived_cycle()  # inside cooldown: no new churn alert, OFFLINE coalesced
        assert _count("AGENT_LINK_CHURN") == 1
        assert _count("AGENT_OFFLINE") == 3

        clock.advance(301.0)  # cooldown and window expired -> back to per-loss AGENT_OFFLINE
        await _short_lived_cycle()
        assert _count("AGENT_LINK_CHURN") == 1
        assert _count("AGENT_OFFLINE") == 4
        offline = [a for a in agents.alerts.recent(1000) if a.code == "AGENT_OFFLINE"]
        assert offline[-1].data is not None
        assert offline[-1].data["suppressed_offline"] == 1  # the coalesced loss is settled, not silently dropped

        for _ in range(3):  # a fresh churn episode must not inherit the previous episode's coalesced count
            await _short_lived_cycle()
        churn = [a for a in agents.alerts.recent(1000) if a.code == "AGENT_LINK_CHURN"]
        assert len(churn) == 2
        assert churn[-1].data is not None
        assert churn[-1].data["drops"] == 4
        assert churn[-1].data["suppressed_offline"] == 0
        offline = [a for a in agents.alerts.recent(1000) if a.code == "AGENT_OFFLINE"]
        assert len(offline) == 6
        assert all("suppressed_offline" not in (a.data or {}) for a in offline[-2:])

        # npipe replacements still quarantine (AGENT_FLAPPING) but never carry the TCP enforcement hint.
        for i in range(agents.flap.max_replacements):
            stub = SimpleNamespace(
                agent_id="htsc-01",
                session=SimpleNamespace(
                    peer_id=f"np-{i}", transport_name="npipe", remote_ip=None, close=lambda reason: None
                ),
                rpc=SimpleNamespace(fail_all=lambda code, msg: None),
            )
            agents._replace_old_link(cast(Any, stub), "replaced")
        flaps = [a for a in agents.alerts.recent(1000) if a.code == "AGENT_FLAPPING"]
        assert len(flaps) == 1
        assert flaps[0].data is not None
        assert flaps[0].data["transport"] == "npipe"
        assert "hint" not in flaps[0].data
        assert "alt_transport" not in flaps[0].data
        assert "isAllowedIP" not in flaps[0].msg
    finally:
        await svc.stop()

    assert is_link_loss("npipe", "eof") is False
    assert is_link_loss(None, "eof") is False
    assert is_link_loss("tcp", "gateway_stop") is False
    assert is_link_loss("tcp", "peer_bye") is False
    assert is_link_loss("tcp", "conn_error:ConnectionResetError") is True
    assert is_link_loss("tcp", "hb_timeout") is True
    assert is_link_loss("tcp", "unreachable") is False
    assert is_link_loss("zmq+tcp", "hb_timeout") is False


def test_link_churn_tracker_cooldown_settlement() -> None:
    """T-P2B-23: cooldown_s <= window_s must not re-trigger on alerted drops; coalesced counts settle exactly once."""
    clock = FakeClock()
    tr = LinkChurnTracker(threshold=4, window_s=600.0, short_lived_s=60.0, cooldown_s=60.0, clock=clock)

    first = [tr.record_loss("a", lifetime_s=1.0) for _ in range(4)]
    assert [v.emit for v in first] == [False, False, False, True]
    assert [v.suppress_offline for v in first] == [False, False, False, True]
    assert first[-1].suppressed_offline == 0

    clock.advance(10.0)
    v = tr.record_loss("a", lifetime_s=1.0)  # inside cooldown -> coalesced
    assert (v.emit, v.suppress_offline, v.suppressed_offline) == (False, True, 1)

    v = tr.record_loss("a", lifetime_s=120.0)  # long-lived loss: not counted, settles the coalesced count
    assert (v.emit, v.suppress_offline, v.suppressed_offline, v.drops_in_window) == (False, False, 1, 1)

    v = tr.record_loss("a", lifetime_s=1.0)  # still inside cooldown -> coalesced again, count restarted
    assert (v.emit, v.suppress_offline, v.suppressed_offline) == (False, True, 1)

    clock.advance(55.0)  # cooldown (60s) over, window (600s) still holds every drop since t0
    v = tr.record_loss("a", lifetime_s=1.0)  # isolated loss after cooldown: alerted drops must not re-trigger
    assert (v.emit, v.suppress_offline, v.suppressed_offline, v.drops_in_window) == (False, False, 1, 3)

    v = tr.record_loss("a", lifetime_s=1.0)  # sustained churn re-triggers on post-alert drops only
    assert (v.emit, v.suppress_offline, v.suppressed_offline, v.drops_in_window) == (True, True, 0, 4)

    clock.advance(61.0)
    v = tr.record_loss("a", lifetime_s=61.0)  # long-lived loss after cooldown: nothing coalesced, not counted
    assert (v.emit, v.suppress_offline, v.suppressed_offline, v.drops_in_window) == (False, False, 0, 0)

    off = LinkChurnTracker(enabled=False, threshold=1, clock=clock)
    assert off.record_loss("a", lifetime_s=0.0) == ChurnVerdict(0, False, False, 0)


@pytest.mark.parametrize("dispatch_mode", ["resident", "bridge", "direct"])
async def test_gateway_accepts_resident_and_legacy_dispatch_modes(tmp_path: Path, dispatch_mode: str) -> None:
    """Protocol v1 compatibility: Gateway accepts register and heartbeat carrying resident or legacy labels."""
    clock = FakeClock()
    cfg = _make_gw_config(tmp_path / f"gw_mode_{dispatch_mode}.db", scheme="tcp")
    svc = await GatewayService.start(cfg, clock=clock, auth_fail_delay_range=(0.0, 0.01), run_ticker=False)
    url = svc.bound_addresses[0]
    cl = _ScriptedClient(url)
    try:
        await cl.connect()
        cl.send(t=MSG_REGISTER, id=1, p=_reg_payload(dispatch_mode=dispatch_mode))
        ack, _ = await cl.recv_type(MSG_REGISTER_ACK)
        assert ack.t == MSG_REGISTER_ACK
        await _wait_until(lambda: svc._app.agents.current_link("htsc-01") is not None)
        cl.send(t=MSG_HB, p=_hb_payload(mode=dispatch_mode))
        await _wait_until(
            lambda: (
                (lnk := svc._app.agents.current_link("htsc-01")) is not None
                and lnk.latest_hb is not None
                and lnk.latest_hb.mode == dispatch_mode
            )
        )
        link = svc._app.agents.current_link("htsc-01")
        assert link is not None and link.latest_hb is not None
        assert link.latest_hb.mode == dispatch_mode
        assert svc.agents_status()[0].last_hb is not None
        assert svc.agents_status()[0].last_hb.mode == dispatch_mode
    finally:
        cl.close()
        await svc.stop()
