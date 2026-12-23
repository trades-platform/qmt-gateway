"""Northbound wire DTO and golden-vector contracts (T-NB-CON-01, T-NB-CON-02, T-NB-CON-03, T-NB-CON-04,
T-NB-CON-05, T-NB-CON-06, T-NB-CON-07, T-NB-CON-08, T-NB-CON-09; design D2/D4/D9/D17/D18)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import msgspec
import pytest

from qmt_gateway.constants import E_BAD_FRAME, NB_WS_SUBPROTOCOL
from qmt_gateway.domain import models as domain_models
from qmt_gateway.domain import nb_wire as w
from qmt_gateway.northbound.rpc import NB_METHODS, NB_PRIORITY_METHODS
from qmt_gateway.protocol import nb_auth
from qmt_gateway.protocol.codec import (
    CODEC_JSON,
    CODEC_MSGPACK,
    decode_envelope,
    decode_json_strict_nodup,
    decode_payload_dict,
)
from qmt_gateway.protocol.errors import BadFrameError
from qmt_gateway.transport import ws as ws_mod
from tests.contract.test_naming import NB_WIRE_DTOS

NB_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "wire_golden" / "northbound"
FORBIDDEN_RESULT_FIELDS = {"agent_id", "raw", "constituents_raw", "source_agent_id"}

# Design D17, transcribed independently of the code: method -> (params keys, result keys).
D17_PARAMS: dict[str, set[str]] = {
    "place_order": {
        "account_id",
        "client_order_id",
        "biz",
        "symbol",
        "qty",
        "amount_e4",
        "price_type",
        "price_e4",
        "protect_price_e4",
        "tags",
        "takeover_id",
        "round",
    },
    "cancel_order": {"account_id", "order_uid", "client_order_id", "client_cancel_id"},
    "cancel_all": {"account_id", "symbol"},
    "get_order": {"order_uid"},
    "query_orders": {
        "account_id",
        "strategy_id",
        "symbol",
        "trading_day",
        "states",
        "limit",
        "offset",
        "after_uid",
        "client_order_ids",
        "include_unproven",
    },
    "query_trades": {"account_id", "order_uid", "strategy_id", "symbol", "trading_day", "limit", "offset"},
    "get_asset": {"account_id", "max_age_ms", "with_req_start"},
    "get_positions": {"account_id", "max_age_ms", "with_req_start"},
    "get_debts": {"account_id", "max_age_ms"},
    "get_account_status": set(),
    "read_events": {"account_id", "after_seq", "limit", "owner"},
    "subscribe_quotes": {"symbols", "level"},
    "unsubscribe_quotes": {"symbols", "level"},
    "get_snapshot": {"symbols", "level", "fallback"},
    "get_instrument_detail": {"symbol", "max_age_s"},
    "get_market_data": {
        "symbols",
        "period",
        "start_time",
        "end_time",
        "count",
        "fields",
        "dividend_type",
        "fill_data",
    },
    "download_history_data": {"symbols", "period", "start_date", "end_date"},
    "download_status": {"job_id"},
    "get_etf_info": {"symbol"},
    "get_etf_valuation": {"symbols"},
    "get_bond_info": {"symbol"},
    "get_sector_list": {"category"},
    "get_sector_stocks": {"sector"},
    "get_divid_factors": {"symbol", "start_date", "end_date"},
    "get_trading_dates": {"market", "start_date", "end_date"},
    "get_quote_channel": set(),
    "sys.ping": set(),
    "get_account_mappings": {"include_revoked", "agent_id"},
    "get_discovered_accounts": {"status", "agent_id"},
    "get_session_policy": {"with_config"},
    "get_allocation": {"account_id", "owner"},
    "confirm_takeover": {
        "session_id",
        "takeover_id",
        "run_id",
        "basis",
        "adopt_uids",
        "unresolved",
        "unresolved_total",
        "batch_seq",
    },
}
D17_RESULT: dict[str, set[str]] = {
    "place_order": {"order", "ack_seq", "duplicate"},
    "cancel_order": {"cancel_uid", "order", "cancel_state", "ack_seq"},
    "cancel_all": {"cancelled", "cancelled_count", "skipped", "truncated"},
    "get_order": {"order"},
    "query_orders": {"orders", "as_of"},
    "query_trades": {"trades"},
    "get_asset": {"account_type", "stock", "credit", "req_start_us", "link_epoch", "stale"},
    "get_positions": {"positions", "req_start_us", "link_epoch", "stale"},
    "get_debts": {"debts"},
    "get_account_status": {"accounts"},
    "read_events": {"events"},
    "subscribe_quotes": {"subscribed", "newly_subscribed", "failed"},
    "unsubscribe_quotes": {"unsubscribed"},
    "get_snapshot": {"entries"},
    "get_instrument_detail": {"detail"},
    "get_market_data": {"data"},
    "download_history_data": {"job"},
    "download_status": {"job"},
    "get_etf_info": {"etf"},
    "get_etf_valuation": {"valuations"},
    "get_bond_info": {"bond"},
    "get_sector_list": {"sectors"},
    "get_sector_stocks": {"symbols"},
    "get_divid_factors": {"factors"},
    "get_trading_dates": {"dates"},
    "get_quote_channel": {"url", "server_curve_public_key", "topic_prefix", "hb_topic", "codec", "hb_interval_ms"},
    "sys.ping": {"server_us"},
    "get_account_mappings": {"mappings", "server_us"},
    "get_discovered_accounts": {"agents", "items", "server_us"},
    "get_session_policy": {
        "cancel_on_disconnect",
        "disconnect_grace_ms",
        "duplicate_session",
        "takeover_required",
        "managed",
        "session_guard",
        "account_modes",
        "daily_actions_limited",
        "effective_calendar",
        "config_rev",
        "config",
    },
    "get_allocation": {
        "account_id",
        "owner",
        "owner_version",
        "owner_seq",
        "ts_us",
        "account_day",
        "ready",
        "not_ready_reason",
        "cash_e4",
        "reserved_cash_e4",
        "free_cash_e4",
        "frozen",
        "unproven",
        "positions",
        "credit",
    },
    "confirm_takeover": {
        "accepted",
        "reason",
        "takeover_id",
        "round",
        "missing_uids",
        "missing_count",
        "intents",
        "collected_unresolved",
        "unresolved_total",
        "replayed",
    },
}
# D17 "类别" and "Agent" columns; D16 light/heavy southbound classes.
D17_CATEGORY: dict[str, str] = {
    **dict.fromkeys(("place_order", "cancel_order", "cancel_all", "confirm_takeover"), "trade"),
    **dict.fromkeys(
        (
            "get_order",
            "query_orders",
            "query_trades",
            "get_asset",
            "get_positions",
            "get_debts",
            "get_account_status",
            "read_events",
            "get_allocation",
        ),
        "read",
    ),
    **dict.fromkeys(("download_history_data", "download_status"), "download"),
    **dict.fromkeys(("get_account_mappings", "get_discovered_accounts"), "catalog"),
    **dict.fromkeys(("sys.ping", "get_session_policy"), "any"),
}
D17_AGENT: dict[str, str] = {
    **dict.fromkeys(
        (
            "get_asset",
            "get_positions",
            "get_debts",
            "subscribe_quotes",
            "get_instrument_detail",
            "get_market_data",
            "download_history_data",
            "download_status",
            "get_etf_info",
            "get_etf_valuation",
            "get_bond_info",
            "get_sector_list",
            "get_sector_stocks",
            "get_divid_factors",
            "get_trading_dates",
        ),
        "always",
    ),
    "get_snapshot": "fallback",
}
D16_LIGHT = {
    "get_asset",
    "get_positions",
    "get_debts",
    "subscribe_quotes",
    "get_snapshot",
    "get_instrument_detail",
    "get_bond_info",
    "get_etf_info",
    "get_etf_valuation",
    "get_divid_factors",
    "get_trading_dates",
}
D16_HEAVY = {"get_market_data", "download_history_data", "download_status", "get_sector_list", "get_sector_stocks"}


def _load_json(name: str) -> Any:
    return json.loads((NB_DIR / name).read_text(encoding="utf-8"))


def _type_by_name(name: str) -> type[msgspec.Struct]:
    t = getattr(w, name, None) or getattr(domain_models, name)
    assert isinstance(t, type) and issubclass(t, msgspec.Struct), name
    return t


def _decode_strict(raw: msgspec.Raw | msgspec.UnsetType | None, codec: str, t: type[msgspec.Struct]) -> Any:
    assert isinstance(raw, msgspec.Raw)
    if codec == CODEC_JSON:
        return msgspec.json.decode(raw, type=t, strict=True)
    return msgspec.msgpack.decode(raw, type=t, strict=True)


_EVENT_PAYLOAD_TYPES: dict[str, type[msgspec.Struct]] = {
    "ack": domain_models.AckPayload,
    "order_update": domain_models.OrderSnapshot,
    "trade": domain_models.TradeReport,
}


def _events_with_payloads(res: w.ReadEventsResultDTO, codec: str) -> list[tuple[Any, Any]]:
    """`EventRecordDTO.payload` is Raw: decode it by the sibling `type` (as the SDK does) to compare structurally."""
    out = []
    for ev in res.events:
        out.append(
            (
                msgspec.structs.replace(ev, payload=msgspec.Raw(b"")),
                _decode_strict(ev.payload, codec, _EVENT_PAYLOAD_TYPES[ev.type]),
            )
        )
    return out


def _reachable_structs(roots: list[Any]) -> set[type[msgspec.Struct]]:
    out: set[type[msgspec.Struct]] = set()
    stack: list[Any] = list(msgspec.inspect.multi_type_info(roots))
    while stack:
        info = stack.pop()
        if isinstance(info, msgspec.inspect.StructType):
            if info.cls in out:
                continue
            out.add(info.cls)
            stack.extend(f.type for f in info.fields)
        elif isinstance(info, msgspec.inspect.UnionType):
            stack.extend(info.types)
        elif isinstance(info, (msgspec.inspect.ListType, msgspec.inspect.SetType, msgspec.inspect.FrozenSetType)):
            stack.append(info.item_type)
        elif isinstance(info, msgspec.inspect.DictType):
            stack.extend((info.key_type, info.value_type))
        elif isinstance(info, msgspec.inspect.Metadata):
            stack.append(info.type)
    return out


def _int_fields(t: type[msgspec.Struct]) -> list[str]:
    out = []
    info = msgspec.inspect.type_info(t)
    assert isinstance(info, msgspec.inspect.StructType)
    for f in info.fields:
        ft = f.type
        if isinstance(ft, msgspec.inspect.UnionType):
            ft = next((x for x in ft.types if not isinstance(x, msgspec.inspect.NoneType)), ft)
        if isinstance(ft, msgspec.inspect.IntType):
            out.append(f.encode_name)
    return out


def _session_frame_names() -> list[str]:
    return sorted(p.stem for p in (NB_DIR / "frames").glob("*.json"))


@pytest.mark.contract
def test_nb_con_01_int64_and_rpc_id_bounds_fail_as_decode_errors() -> None:
    """T-NB-CON-01: out-of-int64 / out-of-range ints, bools and floats in params, and rpc ids outside [1, 2^53-1]
    fail as msgspec validation errors (never another exception), for JSON and MessagePack."""
    manifest = _load_json("manifest.json")
    checked = 0
    for entry in manifest["frames"]:
        if entry["t"] != "rpc_req" or entry["dir"] != "c2s":
            continue
        spec = NB_METHODS[entry["m"]]
        env, codec = decode_envelope((NB_DIR / "frames" / f"{entry['name']}.json").read_bytes())
        base = decode_payload_dict(env.p, codec)
        for fld in _int_fields(spec.params):
            ok_value = base.get(fld, 1)
            msgspec.convert(dict(base, **{fld: ok_value}), spec.params, strict=True)
            for bad in (2**63, -(2**63) - 1, 10**20, -(10**20), True, 1.0, "1"):
                for enc in (msgspec.json.encode, msgspec.msgpack.encode):
                    if enc is msgspec.msgpack.encode and isinstance(bad, int) and not -(2**63) <= bad < 2**64:
                        continue  # not representable in MessagePack at all
                    frame = enc(dict(base, **{fld: bad}))
                    dec = msgspec.json.decode if enc is msgspec.json.encode else msgspec.msgpack.decode
                    with pytest.raises(msgspec.ValidationError):
                        dec(frame, type=spec.params, strict=True)
                    checked += 1
    assert checked > 100
    # Int64 aliases stay within the signed 64-bit range.
    for alias, lo, hi in ((w.Int64, -(2**63), 2**63 - 1), (w.NonNegInt64, 0, 2**63 - 1), (w.PosInt64, 1, 2**63 - 1)):
        Probe = msgspec.defstruct("Probe", [("v", alias)])
        assert msgspec.json.decode(msgspec.json.encode({"v": lo}), type=Probe).v == lo
        assert msgspec.json.decode(msgspec.json.encode({"v": hi}), type=Probe).v == hi
        for bad in (lo - 1, hi + 1):
            with pytest.raises(msgspec.ValidationError):
                msgspec.json.decode(msgspec.json.encode({"v": bad}), type=Probe)
    # rpc_req.id: [1, 2^53-1]
    ok = {"m": "sys.ping"}
    for rid in (1, 2**53 - 1):
        assert msgspec.convert(dict(ok, id=rid), w.RpcReqHead, strict=True).id == rid
    for rid in (0, -1, 2**53, 2**63, 2**64 - 1, 2**64, True, 1.5):
        payload = msgspec.json.encode(dict(ok, id=rid))
        with pytest.raises(msgspec.ValidationError):
            msgspec.json.decode(payload, type=w.RpcReqHead, strict=True)
        if isinstance(rid, int) and not isinstance(rid, bool) and -(2**63) <= rid < 2**64:
            with pytest.raises(msgspec.ValidationError):
                msgspec.msgpack.decode(msgspec.msgpack.encode(dict(ok, id=rid)), type=w.RpcReqHead, strict=True)
    with pytest.raises(msgspec.ValidationError):
        msgspec.json.decode(b'{"m":"x"}', type=w.RpcReqHead)
    # Spec scenario: price_e4 = 10^20 in a JSON place_order.
    with pytest.raises(msgspec.ValidationError):
        msgspec.json.decode(
            b'{"account_id":"htsc_stock_01","client_order_id":"c1","biz":"BUY","price_e4":100000000000000000000}',
            type=w.PlaceOrderParams,
        )


@pytest.mark.contract
def test_nb_con_02_result_dtos_exclude_internal_fields() -> None:
    """T-NB-CON-02: no northbound result/push DTO (including nested types) has agent_id/raw/constituents_raw/
    source_agent_id; get_etf_info params only carry `symbol`; T-CON-03 reflects every nb_wire Struct."""
    roots: list[Any] = [r for _, r in w.RPC_TYPES.values()]
    roots += [t for t in w.MESSAGE_TYPES.values() if t is not None]
    roots += list(w.ENVELOPE_TYPES.values())
    roots += list(w.ERROR_DATA_TYPES.values())
    reachable = _reachable_structs(roots)
    assert {
        w.NbInstrumentDetail,
        w.NbEtfInfo,
        w.NbDownloadJob,
        w.NbMarketData,
        domain_models.OrderSnapshot,
    } <= reachable
    # T-125R/B1: narrow carve-out allowing `agent_id` ONLY on the three read-only catalog DTOs.
    catalog_agent_id_allowed: set[type[msgspec.Struct]] = {
        w.AccountMappingDTO,
        w.DiscoveredAccountDTO,
        w.DiscoveryAgentDTO,
    }
    always_forbidden = FORBIDDEN_RESULT_FIELDS - {"agent_id"}
    for cls in reachable:
        names = {f.encode_name for f in msgspec.structs.fields(cls)}
        banned = always_forbidden if cls in catalog_agent_id_allowed else FORBIDDEN_RESULT_FIELDS
        assert not names & banned, f"{cls.__name__} exposes {names & banned}"

    # Anti-spread #1: the 3 exempt DTOs must NEVER be reachable outside the two catalog RPCs.
    non_catalog_roots: list[Any] = [
        r for m, (_, r) in w.RPC_TYPES.items() if m not in ("get_account_mappings", "get_discovered_accounts")
    ]
    non_catalog_roots += [t for t in w.MESSAGE_TYPES.values() if t is not None]
    non_catalog_roots += list(w.ENVELOPE_TYPES.values())
    non_catalog_roots += list(w.ERROR_DATA_TYPES.values())
    assert not (_reachable_structs(non_catalog_roots) & catalog_agent_id_allowed)

    # Anti-spread #2: the structs carrying `agent_id` in reachable results are EXACTLY those three.
    with_agent_id = {cls for cls in reachable if "agent_id" in {f.encode_name for f in msgspec.structs.fields(cls)}}
    assert with_agent_id == catalog_agent_id_allowed
    for internal in (
        domain_models.InstrumentDetail,
        domain_models.EtfInfo,
        domain_models.DownloadJob,
    ):
        assert internal not in reachable
    # Northbound views keep every other field of the internal type.
    for nb_t, internal, dropped in (
        (w.NbInstrumentDetail, domain_models.InstrumentDetail, {"raw"}),
        (w.NbEtfInfo, domain_models.EtfInfo, {"constituents_raw"}),
        (w.NbDownloadJob, domain_models.DownloadJob, {"agent_id"}),
    ):
        assert [f.name for f in msgspec.structs.fields(nb_t)] == [
            f.name for f in msgspec.structs.fields(internal) if f.name not in dropped
        ]
    assert [f.name for f in msgspec.structs.fields(w.GetEtfInfoParams)] == ["symbol"]
    decoded = msgspec.json.decode(b'{"symbol":"510300.SH","include_stocks":true}', type=w.GetEtfInfoParams)
    assert decoded == w.GetEtfInfoParams(symbol="510300.SH")
    all_nb_structs = {
        v
        for v in vars(w).values()
        if isinstance(v, type) and issubclass(v, msgspec.Struct) and v.__module__ == w.__name__
    }
    assert all_nb_structs and set(NB_WIRE_DTOS) == all_nb_structs


@pytest.mark.contract
def test_nb_con_03_session_frame_pairs_structurally_equal() -> None:
    """T-NB-CON-03: every session-phase JSON/MessagePack pair decodes (strict inbound rules) to the same structure,
    and `p`/`e.data` strictly decode with the DTO named in the manifest."""
    manifest = _load_json("manifest.json")
    entries = {e["name"]: e for e in manifest["frames"]}
    names = _session_frame_names()
    assert names == sorted(entries)
    assert sorted(p.stem for p in (NB_DIR / "frames").glob("*.msgpack")) == names
    seen_t: set[str] = set()
    for name in names:
        entry = entries[name]
        j_raw = (NB_DIR / "frames" / f"{name}.json").read_bytes()
        m_raw = (NB_DIR / "frames" / f"{name}.msgpack").read_bytes()
        assert j_raw[0] == 0x7B and (0x80 <= m_raw[0] <= 0x8F or m_raw[0] in (0xDE, 0xDF)), name
        env_j, cj = decode_envelope(j_raw, strict_inbound=True)
        env_m, cm = decode_envelope(m_raw, strict_inbound=True)
        assert (cj, cm) == (CODEC_JSON, CODEC_MSGPACK)
        for attr in ("v", "t", "ts_us", "id", "sid", "m", "aseq", "acc", "seq", "pseq", "own", "e"):
            assert getattr(env_j, attr) == getattr(env_m, attr), (name, attr)
        assert decode_payload_dict(env_j.p, cj) == decode_payload_dict(env_m.p, cm), name
        assert json.loads(j_raw) == msgspec.msgpack.decode(m_raw), name
        assert env_j.t == entry["t"] and env_j.m == (entry.get("m") if env_j.t == "rpc_req" else None)
        seen_t.add(env_j.t)
        if entry["p"] is None:
            assert isinstance(env_j.p, msgspec.UnsetType), name
        else:
            t = _type_by_name(entry["p"])
            pj, pm = _decode_strict(env_j.p, cj, t), _decode_strict(env_m.p, cm, t)
            if isinstance(pj, w.ReadEventsResultDTO):
                pj, pm = _events_with_payloads(pj, cj), _events_with_payloads(pm, cm)
            assert pj == pm, name
        if env_j.e is not None:
            assert entry["e_code"] == env_j.e.code
            data_t = w.ERROR_DATA_TYPES.get(env_j.e.code)
            assert (entry["e_data"] is None) == (env_j.e.data is None)
            if env_j.e.data is not None:
                assert data_t is not None and data_t.__name__ == entry["e_data"]
                msgspec.convert(env_j.e.data, data_t, strict=True)
                msgspec.convert(env_m.e.data, data_t, strict=True)
        if env_j.t == "bye":
            bye = _decode_strict(env_j.p, cj, w.Bye)
            assert (bye.code, bye.reason) in w.BYE_COMBINATIONS
            assert (bye.data is not None) == (bye.reason == "event_too_large")
        if env_j.t in ("ack", "order_update", "trade"):
            assert env_j.acc and env_j.seq is not None and env_j.pseq is not None
    assert {
        "ack",
        "order_update",
        "trade",
        "quote",
        "account_status",
        "replay_done",
        "resync",
        "hb",
        "bye",
        "rpc_req",
        "rpc_resp",
    } <= seen_t
    assert {"own" in json.loads((NB_DIR / "frames" / f"{n}.json").read_bytes()) for n in ("ack", "trade_no_owner")} == {
        True,
        False,
    }


@pytest.mark.contract
def test_nb_con_04_handshake_json_positive_msgpack_negative() -> None:
    """T-NB-CON-04: handshake JSON samples pass the strict decoder and their DTOs; MessagePack, duplicate-key and
    too-deep variants are E_BAD_FRAME."""
    manifest = _load_json("manifest.json")
    hs = manifest["handshake"]
    files = sorted(p.name for p in (NB_DIR / "handshake").iterdir())
    assert files == sorted(e["file"] for e in hs)
    positives = [e for e in hs if e["expect"] == "accept"]
    negatives = [e for e in hs if e["expect"] == E_BAD_FRAME]
    assert len(positives) + len(negatives) == len(hs)
    assert {e["t"] for e in positives} == {"challenge", "hello", "hello_ack", "auth_fail"}
    assert {e["t"] for e in negatives if e["file"].endswith(".msgpack")} == {
        "challenge",
        "hello",
        "hello_ack",
        "auth_fail",
    }
    decoded: dict[str, Any] = {}
    for e in positives:
        raw = (NB_DIR / "handshake" / e["file"]).read_bytes()
        plain = decode_json_strict_nodup(raw)
        env, codec = decode_envelope(raw, strict_inbound=True)
        assert codec == CODEC_JSON and env.t == e["t"] == plain["t"]
        if e["p"] is not None:
            decoded[e["name"]] = _decode_strict(env.p, codec, _type_by_name(e["p"]))
        else:
            assert env.e is not None and env.e.code == e["e_code"]
            if env.e.data is not None:
                msgspec.convert(env.e.data, w.ERROR_DATA_TYPES[env.e.code], strict=True)
    for e in negatives:
        raw = (NB_DIR / "handshake" / e["file"]).read_bytes()
        with pytest.raises(BadFrameError) as ei:
            decode_json_strict_nodup(raw)
        assert ei.value.code == E_BAD_FRAME
        if raw[:1] == b"{":
            with pytest.raises(BadFrameError):
                decode_envelope(raw, strict_inbound=True)
            decode_envelope(raw)  # the default (Agent-link) decoder is lenient; the handshake must not use it
    # Positive frames carry the real proofs of the nb_auth base vector.
    base = next(c for c in _load_json("nb_auth_vectors.json")["cases"] if c["name"] == "base")
    assert decoded["hello"].proof == base["outputs"]["proof"]
    assert decoded["hello_ack"].server_proof == base["outputs"]["server_proof"]
    assert decoded["challenge"].server_nonce == base["inputs"]["challenge"]["server_nonce"]


def _compute(inputs: dict[str, Any], cb_data: bytes) -> dict[str, str]:
    key = nb_auth.derive_key(inputs["secret"])
    ch, he, ak = inputs["challenge"], inputs["hello"], inputs["hello_ack"]
    params = nb_auth.params_string(
        accounts=he.get("accounts"),
        last_seq_map=he.get("last_seq_map"),
        seq_epoch=he.get("seq_epoch"),
        codecs=he["codecs"],
        channel_mode=he.get("channel_mode"),
        max_frame_bytes=he.get("max_frame_bytes"),
    )
    t_c = nb_auth.client_transcript(
        proto=ch["proto"],
        gateway_id=ch["gateway_id"],
        server_nonce=nb_auth.b64url_decode_32(ch["server_nonce"]),
        server_codecs=ch["codecs"],
        auth=ch["auth"],
        cb_type=ch["cb_type"],
        cb_data=cb_data,
        client_nonce=nb_auth.b64url_decode_32(he["client_nonce"]),
        strategy_id=he["strategy_id"],
        client_instance_id=he["client_instance_id"],
        params=params,
    )
    t_s = nb_auth.server_transcript(
        t_c=t_c,
        session_id=ak["session_id"],
        codec=ak["codec"],
        gateway_id=ak["gateway_id"],
        seq_epoch=ak["seq_epoch"],
        accounts=ak["accounts"],
        can_trade=ak["can_trade"],
        observe_all=ak["observe_all"],
        hb_interval_ms=ak["hb_interval_ms"],
        hb_timeout_ms=ak["hb_timeout_ms"],
        max_frame_bytes=ak["max_frame_bytes"],
    )
    return {
        "key_hex": key.hex(),
        "params": params.decode("utf-8"),
        "t_c_hex": t_c.hex(),
        "proof": nb_auth.b64url_encode(nb_auth.client_proof(key, t_c)),
        "t_s_hex": t_s.hex(),
        "server_proof": nb_auth.b64url_encode(nb_auth.server_proof(key, t_s)),
    }


@pytest.mark.contract
def test_nb_con_06_transcript_and_proof_vectors_byte_exact() -> None:
    """T-NB-CON-06: every transcript/proof vector recomputes byte-for-byte; expectations between cases hold."""
    vec = _load_json("nb_auth_vectors.json")
    cases = {c["name"]: c for c in vec["cases"]}
    for c in vec["cases"]:
        got = _compute(c["inputs"], bytes.fromhex(c["inputs"]["cb_data_hex"]))
        assert got == c["outputs"], c["name"]
        # Inputs are valid wire DTOs (hello/challenge as sent; proof is the computed one).
        msgspec.convert(dict(c["inputs"]["hello"], proof=got["proof"]), w.Hello, strict=True)
        msgspec.convert(c["inputs"]["challenge"], w.Challenge, strict=True)
    base, base_min = cases["base"]["outputs"], cases["min_all_omitted"]["outputs"]
    assert base_min["params"].startswith("a=*\nl=\ne=\n")
    kinds = set()
    for c in vec["cases"]:
        expect: str = c["expect"]
        out = c["outputs"]
        ref = base_min if "base_min" in expect else base
        if expect.startswith("equals_"):
            assert out == ref, c["name"]
        elif expect.startswith("differs_from_"):
            for fld in expect.split(":", 1)[1].split(","):
                assert out[fld] != ref[fld], (c["name"], fld)
        kinds.add(expect.split(":", 1)[0])
    assert {"equals_base", "equals_base_min", "differs_from_base", "differs_from_base_min"} <= kinds
    names = set(cases)
    for required in ("tc_seq_epoch_empty", "cursor_minus1_minus2", "tc_cb_data_candidate_b", "min_accounts_null"):
        assert required in names
    for fld in ("proto", "gateway_id", "server_nonce", "server_codecs", "auth", "cb_type_none", "cb_data_candidate_b"):
        assert f"tc_{fld}" in names
    for fld in ("client_nonce", "strategy_id", "client_instance_id", "accounts", "last_seq_map", "seq_epoch"):
        assert f"tc_{fld}" in names
    for fld in ("client_codecs_order", "channel_mode", "max_frame_bytes"):
        assert f"tc_{fld}" in names
    for fld in ("session_id", "codec", "gateway_id", "seq_epoch", "accounts", "can_trade", "observe_all"):
        assert f"ts_{fld}" in names
    for fld in ("hb_interval_ms", "hb_timeout_ms", "max_frame_bytes"):
        assert f"ts_{fld}" in names
    # Channel-binding candidates: the server checks every candidate; server_proof binds the matched T_c*.
    cb = vec["cb_candidates"]
    key = nb_auth.derive_key(cb["inputs"]["secret"])
    server_t_c = [
        bytes.fromhex(_compute(cb["inputs"], bytes.fromhex(h))["t_c_hex"]) for h in cb["server_candidates_hex"]
    ]
    assert len(server_t_c) == 2 and server_t_c[0] != server_t_c[1]
    assert {c["expected_match_index"] for c in cb["cases"]} == {0, 1, -1}
    for c in cb["cases"]:
        out = _compute(cb["inputs"], bytes.fromhex(c["client_cb_data_hex"]))
        assert out["proof"] == c["proof"]
        idx = nb_auth.verify_client_proof(key, server_t_c, nb_auth.b64url_decode_32(c["proof"]))
        assert idx == c["expected_match_index"], c["name"]
        if idx >= 0:
            assert c["server_proof"] == out["server_proof"]
        else:
            assert c["server_proof"] is None
    for pos in vec["b64url_32"]["positive"]:
        assert nb_auth.b64url_decode_32(pos["value"]).hex() == pos["hex"]
        assert nb_auth.b64url_encode(bytes.fromhex(pos["hex"])) == pos["value"]
    for neg in vec["b64url_32"]["negative"]:
        with pytest.raises(BadFrameError):
            nb_auth.b64url_decode_32(neg["value"])
    assert any("tail bits" in n["reason"] and len(n["value"]) == 43 for n in vec["b64url_32"]["negative"])


@pytest.mark.contract
def test_nb_con_05_every_rpc_method_has_vectors_matching_table_and_d17() -> None:
    """T-NB-CON-05: every method of the D17 catalog has a request and success-response vector; params/result field
    sets agree between the vectors, `northbound/rpc.py`, `nb_wire.RPC_TYPES`, the schema index and design D17."""
    assert list(NB_METHODS) == list(D17_PARAMS) == list(w.RPC_TYPES)
    assert len(NB_METHODS) == 32
    schema = _load_json("nb_wire.schema.json")
    assert list(schema["x-qgw-methods"]) == sorted(NB_METHODS)
    for m, spec in NB_METHODS.items():
        assert (spec.params, spec.result) == w.RPC_TYPES[m], m
        assert schema["x-qgw-methods"][m] == {
            "params": f"#/$defs/{spec.params.__name__}",
            "result": f"#/$defs/{spec.result.__name__}",
        }
        assert {f.encode_name for f in msgspec.structs.fields(spec.params)} == D17_PARAMS[m], m
        assert {f.encode_name for f in msgspec.structs.fields(spec.result)} == D17_RESULT[m], m
        assert spec.category == D17_CATEGORY.get(m, "quote"), m
        assert spec.agent == D17_AGENT.get(m, "never"), m
        assert spec.southbound == ("light" if m in D16_LIGHT else "heavy" if m in D16_HEAVY else None), m
    assert NB_PRIORITY_METHODS == {"sys.ping", "cancel_order", "cancel_all"}
    assert {m for m, s in NB_METHODS.items() if s.side_effect} >= {"place_order", "cancel_order", "cancel_all"}
    assert not any(NB_METHODS[m].side_effect for m in NB_METHODS if D17_CATEGORY.get(m) in ("read", "catalog"))

    frames = NB_DIR / "frames"
    for rid, m in enumerate(NB_METHODS, start=1):
        spec = NB_METHODS[m]
        fname = m.replace(".", "_")
        for codec_ext in ("json", "msgpack"):
            req_env, rc = decode_envelope((frames / f"rpc_req_{fname}.{codec_ext}").read_bytes(), strict_inbound=True)
            resp_env, sc = decode_envelope((frames / f"rpc_resp_{fname}.{codec_ext}").read_bytes(), strict_inbound=True)
            assert req_env.t == "rpc_req" and req_env.m == m and req_env.id == rid
            assert resp_env.t == "rpc_resp" and resp_env.id == rid and resp_env.e is None
            msgspec.convert({"id": req_env.id, "m": req_env.m}, w.RpcReqHead, strict=True)
            req_p = decode_payload_dict(req_env.p, rc)
            resp_p = decode_payload_dict(resp_env.p, sc)
            assert set(req_p) <= D17_PARAMS[m], (m, set(req_p) - D17_PARAMS[m])
            assert set(resp_p) <= D17_RESULT[m], (m, set(resp_p) - D17_RESULT[m])
            required = {f.encode_name for f in msgspec.structs.fields(spec.result) if f.required}
            assert required <= set(resp_p), (m, required - set(resp_p))
            _decode_strict(req_env.p, rc, spec.params)
            _decode_strict(resp_env.p, sc, spec.result)


@pytest.mark.contract
def test_nb_con_07_websocket_vectors_byte_exact() -> None:
    """T-NB-CON-07: RFC 6455 example frames, close frames, Sec-WebSocket-Accept and the 101 response byte-exact."""
    vec = _load_json("ws_vectors.json")
    for a in vec["accept"]:
        assert ws_mod.ws_accept(a["key"]) == a["accept"]
    assert vec["accept"][0] == {
        "key": "dGhlIHNhbXBsZSBub25jZQ==",
        "accept": "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
        "source": "RFC 6455 section 1.3",
    }
    for u in vec["upgrade_response"]:
        assert u["subprotocol"] == NB_WS_SUBPROTOCOL
        assert ws_mod.upgrade_response(u["key"]) == u["response"].encode("ascii")
    rfc = {f["name"]: f["frame_hex"] for f in vec["frames"]}
    assert rfc["rfc6455_text_unmasked_hello"] == "810548656c6c6f"
    assert rfc["rfc6455_text_masked_hello"] == "818537fa213d7f9f4d5158"
    assert rfc["rfc6455_fragment_1_unmasked"] == "010348656c"
    assert rfc["rfc6455_fragment_2_unmasked"] == "80026c6f"
    assert rfc["rfc6455_ping_unmasked_hello"] == "890548656c6c6f"
    assert rfc["rfc6455_pong_masked_hello"] == "8a8537fa213d7f9f4d5158"
    assert rfc["rfc6455_binary_256_unmasked"].startswith("827e0100")
    for f in vec["frames"]:
        mask = None if f["mask_hex"] is None else bytes.fromhex(f["mask_hex"])
        payload = bytes.fromhex(f["payload_hex"])
        frame = bytes.fromhex(f["frame_hex"])
        assert ws_mod.encode_ws_frame(f["opcode"], payload, mask=mask, fin=f["fin"]) == frame, f["name"]
        if f["fin"] and f["opcode"] != ws_mod.OP_CONT:
            parser = ws_mod.WsFrameParser(expect_masked=mask is not None, max_message_bytes=1 << 20)
            events = []
            for i in range(len(frame)):  # byte-at-a-time feeding exercises the incremental parser
                events += parser.feed(frame[i : i + 1])
            assert len(events) == 1, f["name"]
            assert events[0].payload == payload
            if f["opcode"] == ws_mod.OP_CLOSE:
                assert events[0].kind == "close" and events[0].code == int.from_bytes(payload[:2], "big")
    parser = ws_mod.WsFrameParser(expect_masked=False, max_message_bytes=1 << 20)
    events = parser.feed(bytes.fromhex(rfc["rfc6455_fragment_1_unmasked"] + rfc["rfc6455_fragment_2_unmasked"]))
    assert [(e.kind, e.payload) for e in events] == [("data", b"Hello")]
    for big in vec["large_frames"]:
        payload = bytes(big["payload_len"])
        frame = ws_mod.encode_ws_frame(big["opcode"], payload, fin=big["fin"])
        assert frame[: len(big["frame_head_hex"]) // 2].hex() == big["frame_head_hex"] == "827f0000000000010000"
        assert len(frame) == 10 + big["payload_len"]


@pytest.mark.contract
def test_nb_con_08_schema_file_matches_generated_schema() -> None:
    """T-NB-CON-08: `nb_wire.schema.json` equals the schema generated from the DTOs byte-for-byte."""
    committed = (NB_DIR / "nb_wire.schema.json").read_bytes()
    generated = w.nb_wire_schema_json()
    assert generated == w.nb_wire_schema_json()
    assert committed == generated, "nb_wire DTOs changed: regenerate tools/gen_golden_vectors.py and review"
    schema = json.loads(committed)
    defs = schema["$defs"]
    assert defs["RpcReqHead"]["properties"]["id"] == {"type": "integer", "minimum": 1, "maximum": 2**53 - 1}
    assert defs["GetMarketDataParams"]["properties"]["period"]["enum"] == sorted(w.PERIODS)
    assert defs["GetMarketDataParams"]["properties"]["dividend_type"]["default"] == "none"
    assert defs["PlaceOrderParams"]["properties"]["price_e4"]["anyOf"][0]["maximum"] == 2**63 - 1
    assert set(defs["CancelAllResultDTO"]["required"]) == {"cancelled", "cancelled_count", "skipped", "truncated"}
    assert "OrderSnapshot" in defs and "AckPayload" in defs and "QuoteSnapshot" in defs
    assert set(schema["x-qgw-error-data"]) == set(w.ERROR_DATA_TYPES)
    assert schema["x-qgw-envelope"] == {"rpc_req": "#/$defs/RpcReqHead"}
    assert "rpc_req" not in schema["x-qgw-messages"]
    # Any DTO change shows up in the generated document (the guard is meaningful).
    tweaked = msgspec.json.schema_components([w.CancelSummaryDTO])[1]["CancelSummaryDTO"]
    assert tweaked == defs["CancelSummaryDTO"]

    class CancelSummaryDTO(msgspec.Struct, kw_only=True, omit_defaults=True):
        order_uid: int
        cancel_uid: str
        cancel_state: str

    changed = msgspec.json.schema_components([CancelSummaryDTO])[1]["CancelSummaryDTO"]
    assert changed != defs["CancelSummaryDTO"]


@pytest.mark.contract
def test_nb_con_09_cancel_all_result_has_one_static_type() -> None:
    """T-NB-CON-09: truncated and untruncated `cancel_all` results decode with the same static type; `cancelled`
    is always an array (also when empty), counts are ints and `truncated` a bool."""
    frames = NB_DIR / "frames"
    results = []
    for name in ("rpc_resp_cancel_all", "rpc_resp_cancel_all_truncated"):
        for ext in ("json", "msgpack"):
            env, codec = decode_envelope((frames / f"{name}.{ext}").read_bytes(), strict_inbound=True)
            results.append(_decode_strict(env.p, codec, w.CancelAllResultDTO))
    full, truncated = results[0], results[2]
    assert full.truncated is False and full.cancelled_count == len(full.cancelled) == 2
    assert truncated.truncated is True and len(truncated.cancelled) < truncated.cancelled_count
    assert [c.order_uid for c in full.cancelled] == sorted(c.order_uid for c in full.cancelled)
    empty = w.CancelAllResultDTO(cancelled=[], cancelled_count=7, skipped=0, truncated=True)
    for enc, dec in ((msgspec.json.encode, msgspec.json.decode), (msgspec.msgpack.encode, msgspec.msgpack.decode)):
        raw = enc(empty)
        plain = dec(raw)
        assert plain["cancelled"] == [] and plain["truncated"] is True and plain["skipped"] == 0
        assert dec(raw, type=w.CancelAllResultDTO, strict=True) == empty
        zero = enc(w.CancelAllResultDTO(cancelled=[], cancelled_count=0, skipped=0, truncated=False))
        assert dec(zero) == {"cancelled": [], "cancelled_count": 0, "skipped": 0, "truncated": False}
    for bad in (
        b'{"cancelled":null,"cancelled_count":0,"skipped":0,"truncated":false}',
        b'{"cancelled":{},"cancelled_count":0,"skipped":0,"truncated":false}',
        b'{"cancelled":[],"cancelled_count":"0","skipped":0,"truncated":false}',
        b'{"cancelled":[],"cancelled_count":0,"skipped":0,"truncated":0}',
        b'{"cancelled_count":0,"skipped":0,"truncated":false}',
    ):
        with pytest.raises(msgspec.ValidationError):
            msgspec.json.decode(bad, type=w.CancelAllResultDTO, strict=True)
