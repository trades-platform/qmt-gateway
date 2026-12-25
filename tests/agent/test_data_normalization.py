# -*- coding: utf-8 -*-
"""Python 3.6 unittest suite for Phase 2B data normalization and wire sanitization helpers (T-P2B-10/21/22)."""

from datetime import datetime
from decimal import Decimal
import unittest

from qmt_agent.backend import _valid_bond_value
from qmt_agent.codec import decode_envelope, encode_envelope, sanitize_for_wire
from qmt_agent.constants import PROTOCOL_VERSION
from qmt_agent.methods import _bond_field_value
from qmt_agent.normalize import (
    _clean_bool,
    _clean_float,
    _clean_int,
    _num,
    _parse_divid_key,
    _raw_dict,
    _scalar,
    _yyyymmdd,
    normalize_divid_factors,
    normalize_quote_row,
    normalize_trading_dates,
    sanitize_tree,
)


class TestPhase2BDataRpcs(unittest.TestCase):
    def test_p2b_review_dataframe_ndarray_truthiness_dates_and_scalar(self):
        """Carbon P1-2 + Opus P2-12 + Carbon P2-3: ndarray bool(), 14-digit dates, invalid dates, _scalar."""
        class _StrictNdArray(object):
            def __init__(self, items):
                self._items = list(items)

            def __bool__(self):
                raise ValueError("The truth value of an array with more than one element is ambiguous")

            __nonzero__ = __bool__

            def tolist(self):
                return list(self._items)

        class _NpFloat32(object):
            def __init__(self, val):
                self._val = float(val)

            def item(self):
                return self._val

            def __int__(self):
                return int(self._val)

        class _NpBool(object):
            def __init__(self, val):
                self._val = bool(val)

            def item(self):
                return self._val

            def __int__(self):
                return 1 if self._val else 0

        # 1) Dict with ndarray 7-float values + 14-digit int key
        _cols2, rows2 = normalize_divid_factors(
            {20261202000000: _StrictNdArray([0.1, 0.0, 0.0, 0.0, 0.0, 0.0, 1.03])}
        )
        self.assertEqual(len(rows2), 1)
        self.assertEqual(rows2[0][1], "20261202")
        self.assertAlmostEqual(rows2[0][8], 1.03)

        # 2) normalize_trading_dates & normalize_quote_row accept strict ndarray without bool() crash
        arr_dates = _StrictNdArray(
            ["20261202000000", 20261203000000, datetime(2026, 12, 4, 0, 0, 0), "2026-12-05 00:00:00", "99999999"]
        )
        self.assertEqual(normalize_trading_dates(arr_dates), ["20261202", "20261203", "20261204", "20261205"])
        qrow = normalize_quote_row(
            "600000.SH",
            {
                "time": 1764639000500,
                "lastPrice": 10.5,
                "bidPrice": _StrictNdArray([10.49, 10.48]),
                "bidVol": _StrictNdArray([100, 200]),
                "askPrice": _StrictNdArray([10.50]),
                "askVol": _StrictNdArray([150]),
            },
        )
        self.assertEqual(qrow[9][:2], [10.49, 10.48])
        self.assertEqual(qrow[10][:2], [100, 200])

        # 3) 14-digit dates never become Year 2612; invalid/overflow timestamps return None
        self.assertEqual(_yyyymmdd("20261202000000"), "20261202")
        self.assertEqual(_yyyymmdd(20261202000000), "20261202")
        self.assertEqual(_yyyymmdd("2026-12-02T09:30:00"), "20261202")
        self.assertIsNone(_yyyymmdd("00000000"))
        self.assertIsNone(_yyyymmdd("99999999"))
        self.assertIsNone(_yyyymmdd("20260230"))
        self.assertIsNone(_yyyymmdd(999999999999999999))
        self.assertEqual(_parse_divid_key(20261202000000)[1], "20261202")
        self.assertEqual(_parse_divid_key("99999999"), (None, None))

        # 4) _scalar unwraps .item() and preserves float32/Decimal/bool_ (no int truncation)
        self.assertAlmostEqual(_scalar(_NpFloat32(3.981)), 3.981, places=3)
        self.assertIs(_scalar(_NpBool(True)), True)
        self.assertIs(_scalar(_NpBool(False)), False)
        self.assertAlmostEqual(_scalar(Decimal("3.981")), 3.981, places=3)

    def test_s2_dbl_max_sentinel_and_int_passthrough(self):
        """T-P2B-21: host DBL_MAX "unset" sentinel (+negated/scaled) -> None; ints never coerced through float."""
        dbl_max = float("1.7976931348623157e308")

        class _ItemDblMax(object):
            def item(self):
                return dbl_max

        for f in (dbl_max, -dbl_max, dbl_max / 100.0, 1e300, -1e300, float("nan"), float("inf"), float("-inf")):
            self.assertIsNone(_scalar(f), f)
            self.assertIsNone(_num(f), f)
            self.assertIsNone(_clean_float(f), f)
            self.assertIsNone(_clean_int(f), f)
        self.assertEqual(_scalar(1e299), 1e299)
        self.assertEqual(_num(1e299), 1e299)
        self.assertEqual(_clean_float(-1e299), -1e299)
        self.assertEqual(_scalar(10 ** 20), 10 ** 20)
        self.assertEqual(_scalar(1764639000500), 1764639000500)
        self.assertIsNone(_num(10 ** 400))
        self.assertIsNone(_clean_float(10 ** 400))
        self.assertIsNone(_scalar(_ItemDblMax()))
        self.assertIsNone(_num(_ItemDblMax()))
        self.assertEqual(
            sanitize_tree({"SettlementPrice": dbl_max, "PriceTick": 0.01, "FloatVolumn": 1.5e9}),
            {"SettlementPrice": None, "PriceTick": 0.01, "FloatVolumn": 1.5e9},
        )
        # Wire-level defense in depth: raw dicts / tables bypassing sanitize_tree still never carry DBL_MAX.
        self.assertEqual(
            sanitize_for_wire({"raw": {"m_dPrice": dbl_max, "n": 10 ** 20}, "rows": [[-dbl_max, 1.5, 1e300]]}),
            {"raw": {"m_dPrice": None, "n": 10 ** 20}, "rows": [[None, 1.5, None]]},
        )
        frame = encode_envelope({"v": PROTOCOL_VERSION, "t": "x", "ts_us": 1, "p": {"x": _ItemDblMax()}})
        env, _ = decode_envelope(frame)
        self.assertIsNone(env["p"]["x"])

    def test_s2_bond_unready_sentinels(self):
        """T-P2B-22: host bond "unset" sentinels are never treated as valid values."""
        for bad in (-1.0, 0, 0.0, float("1.7976931348623157e308"), float("nan"), "", "  ", None, True, 10 ** 400):
            self.assertFalse(_valid_bond_value(bad), repr(bad))
        self.assertTrue(_valid_bond_value(100.0))
        self.assertTrue(_valid_bond_value("SH"))

    def test_s2_review_scalar_hardening(self):
        """Neon P1-4 / Carbon P2-3: numpy-like / Decimal / bytes scalars and _raw_dict DBL_MAX are sanitized."""
        dbl_max = float("1.7976931348623157e308")

        class _NpScalar(object):
            def __init__(self, v):
                self._v = v

            def item(self):
                return self._v

            def __float__(self):
                return float(self._v)

            def __int__(self):
                return int(self._v)

        class _HugeNum(object):
            def __float__(self):
                raise OverflowError("int too large to convert to float")

            def __int__(self):
                return 10 ** 400

        class _Order(object):
            def __init__(self):
                self.m_dPrice = dbl_max
                self.m_nVolume = 5
                self.m_dCost = Decimal("1.5")

        for bad in (
            _NpScalar(-1.0), _NpScalar(0.0), _NpScalar(float("nan")), _NpScalar(-1), _NpScalar(False),
            _NpScalar(dbl_max), Decimal("-1.0"), Decimal("0"), Decimal("NaN"), b"", b"  ", bytearray(b" "),
        ):
            self.assertFalse(_valid_bond_value(bad), repr(bad))
        for good in (_NpScalar(100.0), _NpScalar(3), Decimal("100.0"), b"AA+", _NpScalar("SH")):
            self.assertTrue(_valid_bond_value(good), repr(good))

        self.assertIsNone(_clean_int(Decimal("1.7976931348623157e308")))
        self.assertIsNone(_clean_int(Decimal("NaN")))
        self.assertIsNone(_clean_int(_NpScalar(dbl_max)))
        self.assertIsNone(_clean_int(_NpScalar(True)))
        self.assertIsNone(_clean_float(_NpScalar(True)))
        self.assertEqual(_clean_int(_NpScalar(7)), 7)
        self.assertEqual(_clean_int(Decimal("12.7")), 12)
        self.assertEqual(_clean_float(_NpScalar(2.5)), 2.5)
        self.assertIs(_clean_bool(_NpScalar(True)), True)
        self.assertIs(_bond_field_value("bool", _NpScalar(False)), False)
        self.assertIsNone(_scalar(_HugeNum()))
        self.assertIsNone(_yyyymmdd(dbl_max))
        self.assertEqual(_parse_divid_key(-dbl_max), (None, None))

        self.assertEqual(
            _raw_dict({"p": dbl_max, "d": Decimal("1.5"), "n": {"x": float("nan"), "b": b"ok"}}),
            {"p": None, "d": 1.5, "n": {"x": None, "b": "ok"}},
        )
        self.assertEqual(_raw_dict(_Order()), {"m_dPrice": None, "m_nVolume": 5, "m_dCost": 1.5})


if __name__ == "__main__":
    unittest.main()
