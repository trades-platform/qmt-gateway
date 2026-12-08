"""Northbound envelope/codec rules (T-NB-PRO-01, T-NB-PRO-02, T-NB-PRO-03, T-NB-PRO-04, T-NB-PRO-36, T-NB-PRO-37,
T-NB-PRO-38; design D2/D18)."""

from __future__ import annotations

import json
import time

import msgspec

from qmt_gateway.constants import E_BAD_FRAME
from qmt_gateway.domain.enums import (
    AccountType,
    CancelState,
    OrderBiz,
    OrderState,
    PriceType,
    RiskClass,
    Side,
    StateSource,
)
from qmt_gateway.domain.models import AckPayload, OrderSnapshot
from qmt_gateway.protocol.codec import (
    CODEC_JSON,
    CODEC_MSGPACK,
    STRICT_MAX_DEPTH,
    decode_envelope,
    decode_json_strict_nodup,
    decode_payload_dict,
    encode_envelope,
    negotiate_codec,
    negotiate_codec_strict,
)
from qmt_gateway.protocol.envelope import ErrorBody
from qmt_gateway.protocol.errors import BadFrameError

_mp = msgspec.msgpack.encode


def _snapshot() -> OrderSnapshot:
    return OrderSnapshot(
        order_uid=7,
        version=3,
        strategy_id="alpha1",
        client_order_id="cid-7",
        account_id="htsc_stock_01",
        account_type=AccountType.STOCK,
        symbol="600000.SH",
        exchange="SH",
        biz=OrderBiz.BUY,
        risk_class=RiskClass.OPEN_LONG,
        side=Side.BUY,
        price_type=PriceType.LIMIT,
        price_e4=102300,
        qty=1000,
        state=OrderState.ACCEPTED,
        state_source=StateSource.BROKER,
        cancel_state=CancelState.NONE,
        filled_qty=0,
        filled_amount_e4=0,
        broker_tag="Q11Y700007G",
        created_us=1,
        updated_us=2,
    )


def _mp_map(*pairs: tuple[bytes, bytes]) -> bytes:
    """Hand-built MessagePack fixmap (allows duplicate keys, which no encoder produces)."""
    assert len(pairs) < 16
    return bytes([0x80 | len(pairs)]) + b"".join(k + v for k, v in pairs)


def _mp_env(p: bytes, *extra: tuple[bytes, bytes]) -> bytes:
    return _mp_map((_mp("v"), _mp(1)), (_mp("t"), _mp("rpc_req")), (_mp("ts_us"), _mp(1)), *extra, (_mp("p"), p))


def _nested_json(depth: int) -> bytes:
    """Envelope whose total container nesting (top-level map = 1) is ``depth``."""
    inner = depth - 1
    return b'{"v":1,"t":"rpc_req","ts_us":1,"p":' + b"[" * inner + b"]" * inner + b"}"


def _nested_msgpack(depth: int) -> bytes:
    inner = depth - 1
    return _mp_env(b"\x91" * (inner - 1) + b"\x90")


def test_nb_pro_01_own_roundtrip_and_omission() -> None:
    """T-NB-PRO-01: `own` round-trips when given; when omitted the encoding has no `own` key (JSON and msgpack)."""
    for codec in (CODEC_JSON, CODEC_MSGPACK):
        with_own = encode_envelope(
            t="ack", ts_us=5, acc="htsc_stock_01", seq=9, pseq=4, own="alpha1", p={}, codec=codec
        )
        env, c = decode_envelope(with_own)
        assert c == codec and env.own == "alpha1" and (env.seq, env.pseq) == (9, 4)
        env_s, _ = decode_envelope(with_own, strict_inbound=True)
        assert env_s.own == "alpha1"

        without = encode_envelope(t="ack", ts_us=5, acc="htsc_stock_01", seq=9, pseq=4, p={}, codec=codec)
        env2, _ = decode_envelope(without)
        assert env2.own is None
        plain = json.loads(without) if codec == CODEC_JSON else msgspec.msgpack.decode(without)
        assert "own" not in plain
        assert b"own" not in without
    # Agent-link style frame (no own) keeps its exact pre-change key order and bytes.
    assert encode_envelope(t="hb", ts_us=1, p={"ack_aseq": 3}) == b'{"v":1,"t":"hb","ts_us":1,"p":{"ack_aseq":3}}'


def test_nb_pro_02_trusted_raw_payload_encodes_like_reencoding() -> None:
    """T-NB-PRO-02: a trusted JSON `msgspec.Raw` payload (top-level or nested) encodes like the decoded value."""
    snap = _snapshot()
    ack = AckPayload(kind="PLACE", accepted=True, order=snap)
    raw_ack = msgspec.Raw(msgspec.json.encode(ack))
    nested_raw = {"events": [{"seq": 1, "payload": raw_ack}], "n": 1}
    nested_obj = {"events": [{"seq": 1, "payload": ack}], "n": 1}
    for codec in (CODEC_JSON, CODEC_MSGPACK):
        kw = {"t": "ack", "ts_us": 3, "acc": "htsc_stock_01", "seq": 1, "pseq": 0, "own": "alpha1", "codec": codec}
        assert encode_envelope(p=raw_ack, **kw) == encode_envelope(p=ack, **kw)
        assert encode_envelope(p=nested_raw, **kw) == encode_envelope(p=nested_obj, **kw)
        err_raw = ErrorBody(code="E_IDEMPOTENCY_CONFLICT", msg="x", data={"existing": msgspec.Raw(b'{"a":1}')})
        err_obj = ErrorBody(code="E_IDEMPOTENCY_CONFLICT", msg="x", data={"existing": {"a": 1}})
        assert encode_envelope(t="rpc_resp", ts_us=1, id=2, e=err_raw, codec=codec) == encode_envelope(
            t="rpc_resp", ts_us=1, id=2, e=err_obj, codec=codec
        )
        env, c = decode_envelope(encode_envelope(p=raw_ack, **kw))
        assert msgspec.convert(decode_payload_dict(env.p, c), AckPayload) == ack
    # Validation still applies to everything that is not a trusted Raw.
    for bad in ({"payload": raw_ack, "x": float("nan")}, {"payload": raw_ack, "b": b"\x00"}, {1: raw_ack}):
        try:
            encode_envelope(t="ack", ts_us=1, p=bad)
        except BadFrameError:
            continue
        raise AssertionError(f"accepted invalid payload {bad!r}")


def test_nb_pro_03_strict_negotiation_returns_none_without_intersection() -> None:
    """T-NB-PRO-03: `negotiate_codec_strict` returns None for an empty intersection; legacy negotiation unchanged."""
    assert negotiate_codec_strict(["msgpack"], ["json"]) is None
    assert negotiate_codec_strict(["msgpack", "json"], []) is None
    assert negotiate_codec_strict(["cbor"], ["cbor"]) is None
    assert negotiate_codec_strict(["msgpack", "json"], ["json", "msgpack"]) == "msgpack"
    assert negotiate_codec_strict(["json", "msgpack"], ["msgpack", "json"]) == "json"
    assert negotiate_codec_strict(["msgpack", "json"], ["json"]) == "json"
    # Agent link: legacy fallback to json is preserved.
    assert negotiate_codec(["msgpack"], ["json"]) == "json"
    assert negotiate_codec(["msgpack", "json"], []) == "json"
    assert negotiate_codec(["msgpack", "json"], ["json", "msgpack"]) == "msgpack"


def test_nb_pro_04_duplicate_keys_detected_at_any_depth() -> None:
    """T-NB-PRO-04: duplicate keys are rejected at every nesting depth up to the limit (JSON and msgpack, strict)."""
    for depth in range(1, STRICT_MAX_DEPTH + 1):
        # JSON: a map with a duplicate key placed so that it is at `depth` (top-level envelope map = 1).
        if depth == 1:
            frame = b'{"v":1,"t":"rpc_req","ts_us":1,"ts_us":1}'
        else:
            inner = b'{"k":1,"k":2}'
            for _ in range(depth - 2):
                inner = b'{"a":' + inner + b"}"
            frame = b'{"v":1,"t":"rpc_req","ts_us":1,"p":' + inner + b"}"
        ok_frame = frame.replace(b'"k":2', b'"j":2').replace(b'"ts_us":1,"ts_us":1', b'"ts_us":1')
        for fn in (lambda f: decode_envelope(f, strict_inbound=True), decode_json_strict_nodup):
            fn(ok_frame)
            try:
                fn(frame)
            except BadFrameError as exc:
                assert exc.code == E_BAD_FRAME
            else:
                raise AssertionError(f"JSON duplicate key at depth {depth} not detected")
        # MessagePack
        if depth == 1:
            mp_frame = _mp_env(_mp({}), (_mp("ts_us"), _mp(2)))
            mp_ok = _mp_env(_mp({}))
        else:
            inner_b = _mp_map((_mp("k"), _mp(1)), (_mp("k"), _mp(2)))
            inner_ok = _mp_map((_mp("k"), _mp(1)), (_mp("j"), _mp(2)))
            for _ in range(depth - 2):
                inner_b = _mp_map((_mp("a"), inner_b))
                inner_ok = _mp_map((_mp("a"), inner_ok))
            mp_frame, mp_ok = _mp_env(inner_b), _mp_env(inner_ok)
        decode_envelope(mp_ok, strict_inbound=True)
        try:
            decode_envelope(mp_frame, strict_inbound=True)
        except BadFrameError as exc:
            assert exc.code == E_BAD_FRAME
        else:
            raise AssertionError(f"msgpack duplicate key at depth {depth} not detected")
    # Keys in sibling maps and list elements are independent (not duplicates).
    decode_envelope(b'{"v":1,"t":"x","ts_us":1,"p":[{"a":1},{"a":2}],"q":{"a":1}}', strict_inbound=True)
    decode_envelope(_mp_env(_mp([{"a": 1}, {"a": 2}]), (_mp("q"), _mp({"a": 1}))), strict_inbound=True)


def test_nb_pro_36_deep_nesting_never_raises_recursion_error() -> None:
    """T-NB-PRO-36: ~1.5 KB 1500-level msgpack and JSON frames give BadFrameError or decode, never RecursionError,
    in strict and default mode; strict mode rejects 33 levels and accepts 32."""
    mp_1500 = _nested_msgpack(1500)
    assert 1400 <= len(mp_1500) <= 1600
    deep_frames = (mp_1500, _nested_json(1500), _nested_msgpack(10000), _nested_json(10000))
    for frame in deep_frames:
        for strict in (False, True):
            try:
                env, _ = decode_envelope(frame, strict_inbound=strict)
            except BadFrameError as exc:
                assert exc.code == E_BAD_FRAME
            else:
                assert not strict, "strict mode must reject nesting > 32"
                assert env.t == "rpc_req"
    for make in (_nested_json, _nested_msgpack):
        env, _ = decode_envelope(make(STRICT_MAX_DEPTH), strict_inbound=True)
        assert env.t == "rpc_req"
        try:
            decode_envelope(make(STRICT_MAX_DEPTH + 1), strict_inbound=True)
        except BadFrameError as exc:
            assert "deeper" in exc.msg
        else:
            raise AssertionError(f"{make.__name__}: 33 levels accepted in strict mode")
        decode_envelope(make(STRICT_MAX_DEPTH + 1))  # default mode is not depth-limited
    # Nesting via maps counts the same as via arrays.
    deep_map = b'{"v":1,"t":"x","ts_us":1,"p":' + b'{"a":' * 32 + b"1" + b"}" * 32 + b"}"
    try:
        decode_envelope(deep_map, strict_inbound=True)
    except BadFrameError:
        pass
    else:
        raise AssertionError("33-level map nesting accepted")


def test_nb_pro_37_strict_duplicate_keys_rejected_default_mode_unchanged() -> None:
    """T-NB-PRO-37: strict mode rejects duplicate keys at top level, inside `p` and in nested maps (JSON and msgpack);
    default mode keeps last-value-wins."""
    json_cases = {
        "top": b'{"v":1,"t":"rpc_req","ts_us":1,"m":"a","m":"b","p":{}}',
        "p": b'{"v":1,"t":"rpc_req","ts_us":1,"m":"b","p":{"account_id":"x","account_id":"y"}}',
        "nested": b'{"v":1,"t":"rpc_req","ts_us":1,"m":"b","p":{"tags":{"k":"x","k":"y"}}}',
    }
    mp_cases = {
        "top": _mp_env(_mp({}), (_mp("m"), _mp("a")), (_mp("m"), _mp("b"))),
        "p": _mp_env(_mp_map((_mp("account_id"), _mp("x")), (_mp("account_id"), _mp("y"))), (_mp("m"), _mp("b"))),
        "nested": _mp_env(
            _mp_map((_mp("tags"), _mp_map((_mp("k"), _mp("x")), (_mp("k"), _mp("y"))))), (_mp("m"), _mp("b"))
        ),
    }
    for cases in (json_cases, mp_cases):
        for where, frame in cases.items():
            try:
                decode_envelope(frame, strict_inbound=True)
            except BadFrameError as exc:
                assert exc.code == E_BAD_FRAME and "duplicate" in exc.msg
            else:
                raise AssertionError(f"strict mode accepted duplicate key ({where})")
            env, codec = decode_envelope(frame)
            assert env.m == "b"
            p = decode_payload_dict(env.p, codec)
            if where == "p":
                assert p == {"account_id": "y"}
            elif where == "nested":
                assert p == {"tags": {"k": "y"}}


def test_nb_pro_38_handshake_strict_decoder_rejects_10000_levels() -> None:
    """T-NB-PRO-38: the handshake strict JSON decoder answers 10,000-level nesting with E_BAD_FRAME, no uncaught
    exception (arrays, objects, and nesting hidden inside strings is not counted)."""
    deep_arrays = b'{"v":1,"t":"hello","ts_us":1,"p":' + b"[" * 10000 + b"]" * 10000 + b"}"
    deep_objects = b'{"v":1,"t":"hello","ts_us":1,"p":' + b'{"a":' * 10000 + b"1" + b"}" * 10000 + b"}"
    unterminated = b'{"v":1,"t":"hello","p":' + b"[" * 10000
    for frame in (deep_arrays, deep_objects, unterminated):
        try:
            decode_json_strict_nodup(frame)
        except BadFrameError as exc:
            assert exc.code == E_BAD_FRAME
        else:
            raise AssertionError("10,000-level frame accepted")
    brackets_in_string = b'{"v":1,"t":"hello","ts_us":1,"p":{"sdk":"' + b"[{" * 5000 + b'\\"]"}}'
    assert decode_json_strict_nodup(brackets_in_string)["p"]["sdk"].startswith("[{[{")
    # Non-object, msgpack, NaN and invalid UTF-8 handshake frames are structural errors as well.
    for bad in (b"[1]", b"\x81\xa1v\x01", b'{"v":NaN}', b'{"v":1e999}', b'{"s":"\xff"}', b' {"v":1}', b""):
        try:
            decode_json_strict_nodup(bad)
        except BadFrameError as exc:
            assert exc.code == E_BAD_FRAME
        else:
            raise AssertionError(f"accepted {bad!r}")
    # An unterminated string full of escaped quotes must not make the pre-scan quadratic (formerly ~6 s for a
    # 64 KiB pre-auth frame, blocking the event loop); the linear scan rejects it in milliseconds.
    crafted = b'{"' + b'\\"' * 32768
    t0 = time.perf_counter()
    for _ in range(5):
        try:
            decode_json_strict_nodup(crafted)
        except BadFrameError as exc:
            assert exc.code == E_BAD_FRAME
        else:
            raise AssertionError("unterminated string accepted")
    assert time.perf_counter() - t0 < 1.0
