"""Golden test vector verification suite (T-CON-01..02, T-CON-04..07, §12.8)."""

from __future__ import annotations

import csv
from datetime import date
from pathlib import Path
import shutil
import sqlite3

import msgspec
import pytest

from qmt_agent import codec as agent_codec
from qmt_gateway.app import GatewayApp
from qmt_gateway.config import load_config
from qmt_gateway.domain.broker_tag import make_tag, parse_tag
from qmt_gateway.domain.fingerprint import fingerprint_v1_from_str
from qmt_gateway.domain.models import (
    AckPayload,
    CreditAsset,
    InstrumentDetail,
    OrderSnapshot,
    QuoteSnapshot,
    StockAsset,
    TradeReport,
)
from qmt_gateway.domain.money import float_to_e4, to_e4
from qmt_gateway.errors import ConfigError
from qmt_gateway.protocol.codec import (
    CODEC_JSON,
    CODEC_MSGPACK,
    decode_envelope,
    decode_payload,
    decode_payload_dict,
    encode_envelope,
)
from qmt_gateway.protocol.dto import (
    BrokerOrderErrorDTO,
    DispatchStatusDTO,
    HbAgentDTO,
    HbGatewayDTO,
    RegisterDTO,
)
from qmt_gateway.protocol.errors import BadFrameError

GOLDEN_DIR = Path(__file__).resolve().parent.parent / "fixtures" / "wire_golden"


@pytest.mark.contract
def test_con_01_golden_frames_roundtrip() -> None:
    frames_dir = GOLDEN_DIR / "frames"
    json_files = sorted(frames_dir.glob("*.json"))
    assert len(json_files) >= 35

    for jf in json_files:
        mf = jf.with_suffix(".msgpack")
        assert mf.exists(), f"missing paired msgpack fixture for {jf.name}"

        j_raw = jf.read_bytes()
        m_raw = mf.read_bytes()
        assert j_raw[0] == 0x7B, f"{jf.name} JSON must start with '{{'"
        assert (0x80 <= m_raw[0] <= 0x8F) or m_raw[0] in (0xDE, 0xDF), f"{mf.name} msgpack must be top-level map"

        env_j, cj = decode_envelope(j_raw)
        env_m, cm = decode_envelope(m_raw)
        assert cj == CODEC_JSON
        assert cm == CODEC_MSGPACK
        assert env_j.v == env_m.v == 1
        assert env_j.t == env_m.t
        assert env_j.ts_us == env_m.ts_us
        assert env_j.id == env_m.id
        assert env_j.sid == env_m.sid
        assert env_j.m == env_m.m
        assert env_j.aseq == env_m.aseq
        assert decode_payload_dict(env_j.p, cj) == decode_payload_dict(env_m.p, cm)

        # Agent JSON decoder must decode identical structure
        agent_env, agent_c = agent_codec.decode_envelope(j_raw)
        assert agent_c == CODEC_JSON
        assert agent_env["t"] == env_j.t
        assert agent_env.get("p") == decode_payload_dict(env_j.p, cj)


@pytest.mark.contract
def test_con_02_event_payload_json_extract_and_dto(tmp_path: Path) -> None:
    events_dir = GOLDEN_DIR / "events"
    snap = msgspec.json.decode((events_dir / "order_snapshot.json").read_bytes(), type=OrderSnapshot)
    trade = msgspec.json.decode((events_dir / "trade_report.json").read_bytes(), type=TradeReport)
    ack = msgspec.json.decode((events_dir / "ack_place.json").read_bytes(), type=AckPayload)
    assert snap.broker_tag == "Q11Y700001G"
    assert trade.price_e4 == 102300
    assert ack.accepted is True and ack.kind == "PLACE"

    db_copy = tmp_path / "sample.db"
    shutil.copy2(GOLDEN_DIR / "sample.db", db_copy)
    conn = sqlite3.connect(f"{db_copy.resolve().as_uri()}?mode=ro", uri=True)
    try:
        rows = conn.execute(
            "SELECT seq, type, json_extract(payload_json, '$.order.broker_tag'), "
            "json_extract(payload_json, '$.broker_tag'), json_extract(payload_json, '$.broker_trade_id'), payload_json "
            "FROM account_events ORDER BY seq ASC"
        ).fetchall()
        assert len(rows) == 3
        assert rows[0][1] == "ack" and rows[0][2] == "Q11Y700001G"
        assert rows[1][1] == "trade" and rows[1][4] == "T500001"
        assert rows[2][1] == "order_update" and rows[2][3] == "Q11Y700001G"
        msgspec.json.decode(rows[0][5], type=AckPayload)
        msgspec.json.decode(rows[1][5], type=TradeReport)
        msgspec.json.decode(rows[2][5], type=OrderSnapshot)
    finally:
        conn.close()


@pytest.mark.contract
def test_con_04_fingerprint_golden_csv() -> None:
    with (GOLDEN_DIR / "fingerprint.csv").open("r", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) >= 2
    for row in rows:
        assert fingerprint_v1_from_str(row["canonical"]) == row["fingerprint"]


@pytest.mark.contract
def test_con_05_e4_golden_csv() -> None:
    with (GOLDEN_DIR / "e4.csv").open("r", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) >= 5
    for row in rows:
        exp = int(row["expected_e4"])
        if row["kind"] == "float":
            assert float_to_e4(float(row["input"])) == exp
        else:
            assert to_e4(row["input"]) == exp


@pytest.mark.contract
def test_broker_tag_golden_csv() -> None:
    with (GOLDEN_DIR / "broker_tag.csv").open("r", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    for row in rows:
        if row["validity"] == "valid":
            d = date.fromisoformat(row["trading_date"])
            tag = make_tag(row["prefix"], row["node_id"], d, int(row["counter"]))
            assert tag == row["tag"]
            parsed = parse_tag(tag, row["prefix"], node_id=row["node_id"])
            assert parsed is not None and parsed.counter == int(row["counter"])
        else:
            assert parse_tag(row["tag"], row["prefix"], node_id=row["node_id"]) is None


@pytest.mark.contract
def test_con_06_sample_db_recovery(tmp_path: Path) -> None:
    db_copy = tmp_path / "sample.db"
    shutil.copy2(GOLDEN_DIR / "sample.db", db_copy)

    cfg_text = f"""
node_id: "1"
timezone: Asia/Shanghai
database:
  path: "{db_copy.as_posix()}"
agent_listen:
  endpoints: ["tcp://127.0.0.1:0"]
agents:
  htsc-01: {{provider: htsc, auth_token: "htsc01_golden_token_at_least_32_characters_long"}}
accounts:
  htsc_stock_01: {{agent_id: htsc-01, broker_account_id: "8880001", account_type: STOCK}}
  htsc_credit_01: {{agent_id: htsc-01, broker_account_id: "8880002", account_type: CREDIT}}
quotes:
  source_agents: [htsc-01]
"""
    cfg_path = tmp_path / "gw.yaml"
    cfg_path.write_text(cfg_text, encoding="utf-8")
    cfg = load_config(cfg_path)
    app = GatewayApp(cfg)
    try:
        assert app.bus.head.get("htsc_stock_01") == 3
        assert app.oms.by_tag.get("Q11Y700001G") == 1
        o = app.oms.get_or_load(1)
        assert o is not None and o.filled_qty == 500
        assert app.reconciler._query_seq == 1
    finally:
        app.db.close()


@pytest.mark.contract
def test_con_07_wire_hard_rules() -> None:
    # Leading whitespace JSON forbidden
    with pytest.raises(BadFrameError):
        decode_envelope(b' {"v":1,"t":"hb","ts_us":1}')

    # Msgpack top-level array forbidden
    arr_mp = msgspec.msgpack.encode([1, "hb", 1])
    with pytest.raises(BadFrameError):
        decode_envelope(arr_mp)

    # NaN / Inf forbidden in JSON and msgpack
    with pytest.raises(BadFrameError):
        decode_envelope(b'{"v":1,"t":"hb","ts_us":1,"p":{"x":NaN}}')
    with pytest.raises(BadFrameError):
        encode_envelope(t="hb", ts_us=1, codec=CODEC_JSON, p={"x": float("nan")})
    with pytest.raises(BadFrameError):
        encode_envelope(t="hb", ts_us=1, codec=CODEC_MSGPACK, p={"x": float("inf")})
    bad_mp = msgspec.msgpack.encode({"v": 1, "t": "hb", "ts_us": 1, "p": {"x": float("nan")}})
    with pytest.raises(BadFrameError):
        decode_envelope(bad_mp)

    # Unknown fields ignored
    raw = b'{"v":1,"t":"hb","ts_us":123,"future_field":"ignored","p":{"ack_aseq":5,"extra":99}}'
    env, c = decode_envelope(raw)
    assert c == CODEC_JSON and env.t == "hb" and env.ts_us == 123

    # Golden configs
    special_env = {"GOLDEN_SPECIAL_TOKEN": 'a#b:c"d*e!f_0123456789_0123456789_xyz'}
    cfg = load_config(GOLDEN_DIR / "config" / "valid_special_token.yaml", env=special_env)
    assert cfg.agents["htsc-01"].auth_token == special_env["GOLDEN_SPECIAL_TOKEN"]

    with pytest.raises(ConfigError):
        load_config(GOLDEN_DIR / "config" / "invalid_shared_token.yaml")
    with pytest.raises(ConfigError):
        load_config(GOLDEN_DIR / "config" / "invalid_phase2_admin.yaml")


@pytest.mark.contract
def test_con_08_required_non_nullable_zero_values_not_omitted() -> None:
    """Carbon P1-2: non-nullable required DTO fields must NEVER be omitted even at zero/False/default values."""
    # 1. HbGatewayDTO(ack_aseq=0) must serialize "ack_aseq": 0
    hb0_raw = encode_envelope(t="hb", ts_us=1, codec=CODEC_JSON, p=HbGatewayDTO(ack_aseq=0))
    hb0_obj = msgspec.json.decode(hb0_raw)
    assert hb0_obj["p"] == {"ack_aseq": 0}
    env_z, cz = decode_envelope((GOLDEN_DIR / "frames" / "hb_gateway_zero.json").read_bytes())
    assert decode_payload(env_z.p, cz, HbGatewayDTO).ack_aseq == 0

    # 2. QuoteSnapshot must always include level, stale, bid/ask arrays
    q_raw = (GOLDEN_DIR / "events" / "quote_snapshot.json").read_bytes()
    q_dict = msgspec.json.decode(q_raw)
    for k in ("symbol", "level", "exch_ts_ms", "recv_us", "bid_px_e4", "bid_vol", "ask_px_e4", "ask_vol", "stale"):
        assert k in q_dict, f"QuoteSnapshot missing required key {k}"
    assert q_dict["level"] == "LEVEL_1" and q_dict["stale"] is False
    msgspec.json.decode(q_raw, type=QuoteSnapshot)

    # 3. StockAsset & CreditAsset must always include account_type
    sa_dict = msgspec.json.decode((GOLDEN_DIR / "events" / "stock_asset.json").read_bytes())
    ca_dict = msgspec.json.decode((GOLDEN_DIR / "events" / "credit_asset.json").read_bytes())
    assert sa_dict["account_type"] == "STOCK"
    assert ca_dict["account_type"] == "CREDIT"
    msgspec.json.decode(msgspec.json.encode(sa_dict), type=StockAsset)
    msgspec.json.decode(msgspec.json.encode(ca_dict), type=CreditAsset)

    # 4. DispatchStatusDTO at zero values must keep evicted, boot_us, entries, sid, t_recv_us
    ds_raw = (GOLDEN_DIR / "events" / "dispatch_status_zero.json").read_bytes()
    ds_dict = msgspec.json.decode(ds_raw)
    assert ds_dict["evicted"] == 0 and ds_dict["boot_us"] == 0 and "entries" in ds_dict
    entry = ds_dict["entries"]["Q11Y700001G"]
    assert entry["sid"] == 0 and entry["t_recv_us"] == 0
    msgspec.json.decode(ds_raw, type=DispatchStatusDTO)

    # 5. InstrumentDetail must include raw={}
    id_dict = msgspec.json.decode(msgspec.json.encode(InstrumentDetail(symbol="600000.SH", exchange="SH", raw={})))
    assert id_dict["raw"] == {}

    # 6. Missing required fields must fail decoding with BadFrameError (strict Rust serde parity)
    with pytest.raises(BadFrameError):
        decode_payload(msgspec.Raw(b"{}"), CODEC_JSON, HbGatewayDTO)
    with pytest.raises(BadFrameError):
        decode_payload(msgspec.Raw(b'{"aseq_head":0}'), CODEC_JSON, HbAgentDTO)
    with pytest.raises(BadFrameError):
        decode_payload(msgspec.Raw(b'{"instance_id":"i"}'), CODEC_JSON, DispatchStatusDTO)
    with pytest.raises(BadFrameError):
        decode_payload(msgspec.Raw(b'{"err_msg":"boom"}'), CODEC_JSON, BrokerOrderErrorDTO)
    with pytest.raises(BadFrameError):
        decode_payload(
            msgspec.Raw(b'{"agent_id":"a","provider":"p","instance_id":"i","auth_token":"t","accounts":[],"codecs":[]}'),
            CODEC_JSON,
            RegisterDTO,
        )


@pytest.mark.contract
def test_con_09_dispatch_mode_wire_v1_compat() -> None:
    """Protocol v1 RegisterDTO/HbAgentDTO accept both resident and frozen legacy labels."""
    reg_env, reg_c = decode_envelope((GOLDEN_DIR / "frames" / "register.json").read_bytes())
    reg_dto = decode_payload(reg_env.p, reg_c, RegisterDTO)
    assert reg_dto.dispatch_mode == "bridge"
    reg_dict = decode_payload_dict(reg_env.p, reg_c)
    reg_res_raw = encode_envelope(
        t="register", id=1, ts_us=1, codec=CODEC_JSON, p=dict(reg_dict, dispatch_mode="resident")
    )
    reg_res_env, reg_res_c = decode_envelope(reg_res_raw)
    assert decode_payload(reg_res_env.p, reg_res_c, RegisterDTO).dispatch_mode == "resident"

    hb_env, hb_c = decode_envelope((GOLDEN_DIR / "frames" / "hb_agent.json").read_bytes())
    hb_dto = decode_payload(hb_env.p, hb_c, HbAgentDTO)
    assert hb_dto.mode == "direct"
    hb_dict = decode_payload_dict(hb_env.p, hb_c)
    hb_res_raw = encode_envelope(t="hb", ts_us=1, codec=CODEC_JSON, p=dict(hb_dict, mode="resident"))
    hb_res_env, hb_res_c = decode_envelope(hb_res_raw)
    assert decode_payload(hb_res_env.p, hb_res_c, HbAgentDTO).mode == "resident"
