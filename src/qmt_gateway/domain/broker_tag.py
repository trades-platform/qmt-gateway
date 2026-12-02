"""11-character ISO 7064 MOD 37,36 broker_tag generation and verification (§6.6)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta

B36: str = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
_B36_IDX: dict[str, int] = {ch: i for i, ch in enumerate(B36)}
EPOCH: date = date(2020, 1, 1)
TAG_LEN: int = 11
MAX_DAY_OFFSET: int = 36**3 - 1
MAX_COUNTER: int = 36**5 - 1


@dataclass(frozen=True, slots=True)
class ParsedTag:
    prefix: str
    node_id: str
    day_offset: int
    trading_date: date
    counter: int
    raw: str


def _b36_encode(value: int, width: int) -> str:
    if value < 0 or value >= 36**width:
        raise ValueError(f"value {value} out of range for base36 width {width}")
    chars: list[str] = []
    n = value
    for _ in range(width):
        n, rem = divmod(n, 36)
        chars.append(B36[rem])
    return "".join(reversed(chars))


def _b36_decode(text: str) -> int:
    val = 0
    for ch in text:
        idx = _B36_IDX.get(ch)
        if idx is None:
            raise ValueError(f"invalid base36 char: {ch!r}")
        val = val * 36 + idx
    return val


def check_char(body: str) -> str:
    """ISO 7064 MOD 37,36 hybrid check character (M=36)."""
    p = 36
    for ch in body:
        s = (p + _B36_IDX[ch]) % 36 or 36
        p = (s * 2) % 37
    return B36[(37 - p) % 36]


def make_tag(prefix: str, node_id: str, trading_date: date, counter: int) -> str:
    """Generate 11-char broker_tag = prefix(1) + node(1) + day(3) + counter(5) + check(1)."""
    if len(prefix) != 1 or prefix not in _B36_IDX:
        raise ValueError(f"invalid prefix: {prefix!r}")
    if len(node_id) != 1 or node_id not in _B36_IDX:
        raise ValueError(f"invalid node_id: {node_id!r}")
    day_offset = (trading_date - EPOCH).days
    if day_offset < 0 or day_offset > MAX_DAY_OFFSET:
        raise ValueError(f"trading_date out of range: {trading_date}")
    if counter < 1 or counter > MAX_COUNTER:
        raise ValueError(f"counter out of range: {counter}")
    body = prefix + node_id + _b36_encode(day_offset, 3) + _b36_encode(counter, 5)
    return body + check_char(body)


def parse_tag(
    remark: str | None,
    prefix: str,
    *,
    node_id: str | None = None,
) -> ParsedTag | None:
    """Parse and strictly validate a broker_tag; returns None on any mismatch."""
    if not remark:
        return None
    norm = remark.strip().upper()
    if len(norm) != TAG_LEN:
        return None
    if norm[0] != prefix:
        return None
    if node_id is not None and norm[1] != node_id:
        return None
    if any(ch not in _B36_IDX for ch in norm):
        return None
    body = norm[:10]
    if check_char(body) != norm[10]:
        return None
    day_offset = _b36_decode(norm[2:5])
    counter = _b36_decode(norm[5:10])
    if counter < 1:
        return None
    return ParsedTag(
        prefix=norm[0],
        node_id=norm[1],
        day_offset=day_offset,
        trading_date=EPOCH + timedelta(days=day_offset),
        counter=counter,
        raw=norm,
    )
