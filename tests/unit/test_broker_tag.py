"""Unit tests for 11-char ISO 7064 MOD 37,36 broker_tag (T-TAG-01, T-TAG-05)."""

from __future__ import annotations

from datetime import date

from qmt_gateway.domain.broker_tag import B36, TAG_LEN, make_tag, parse_tag


def test_tag_01_format_and_exhaustive_error_detection() -> None:
    tag = make_tag("Q", "1", date(2026, 12, 2), 1)
    assert tag == "Q11Y700001G"
    assert len(tag) == TAG_LEN

    parsed = parse_tag(tag, "Q", node_id="1")
    assert parsed is not None
    assert parsed.counter == 1
    assert parsed.trading_date == date(2026, 12, 2)

    # Exhaustive single-character substitutions across all 11 positions -> 0 misses
    for pos in range(TAG_LEN):
        for ch in B36:
            if ch == tag[pos]:
                continue
            corrupted = tag[:pos] + ch + tag[pos + 1 :]
            assert parse_tag(corrupted, "Q") is None, f"missed single-char substitution at {pos}: {corrupted}"

    # Exhaustive adjacent transpositions across all 10 adjacent pairs -> 0 misses
    samples = [
        make_tag("Q", "1", date(2026, 12, 2), 1),
        make_tag("Q", "A", date(2026, 12, 2), 123456),
        make_tag("Q", "Z", date(2030, 5, 19), 9876543),
    ]
    for sample in samples:
        for pos in range(TAG_LEN - 1):
            if sample[pos] == sample[pos + 1]:
                continue
            swapped = sample[:pos] + sample[pos + 1] + sample[pos] + sample[pos + 2 :]
            assert parse_tag(swapped, "Q") is None, f"missed adjacent transposition at {pos}: {swapped}"


def test_tag_05_parse_normalization_and_rejections() -> None:
    tag = make_tag("Q", "1", date(2026, 12, 2), 42)
    # Whitespace & lowercase normalized
    p = parse_tag(f"  {tag.lower()} \n", "Q", node_id="1")
    assert p is not None and p.raw == tag and p.counter == 42

    # Wrong prefix, wrong node, wrong length, invalid alphabet, counter=0
    assert parse_tag(tag, "X") is None
    assert parse_tag(tag, "Q", node_id="2") is None
    assert parse_tag(tag[:-1], "Q") is None
    assert parse_tag(tag + "0", "Q") is None
    assert parse_tag("Q11Y700001!", "Q") is None
    assert parse_tag(None, "Q") is None
    assert parse_tag("", "Q") is None
