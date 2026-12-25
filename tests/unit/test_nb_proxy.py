"""Same-host trusted proxy pure functions (design D8, §3.14): T-NB-PXY-01..08."""

from __future__ import annotations

import pytest

from qmt_gateway.transport.proxy import (
    MAX_XFF_ITEMS,
    XffError,
    effective_client_ip,
    parse_cidrs,
    parse_xff_item,
)
from qmt_gateway.transport.ws import parse_upgrade_head

TRUSTED = parse_cidrs(["127.0.0.1/32", "::1/128"])


def _xff_reason(headers: list[str]) -> str:
    with pytest.raises(XffError) as ei:
        effective_client_ip(headers, TRUSTED)
    assert isinstance(ei.value, ValueError)
    return ei.value.reason


def _ips(n: int) -> str:
    return ", ".join(f"198.51.100.{i + 1}" for i in range(n))


def test_nb_pxy_01_rightmost_untrusted_item_wins() -> None:
    cases = [
        (["1.2.3.4, 203.0.113.7, 127.0.0.1"], "203.0.113.7"),
        (["203.0.113.7"], "203.0.113.7"),
        (["10.0.0.1, 203.0.113.7"], "203.0.113.7"),  # never the leftmost (client-supplied) item
        (["203.0.113.7, ::1, 127.0.0.1"], "203.0.113.7"),
        (["203.0.113.7, ::ffff:127.0.0.1"], "203.0.113.7"),  # mapped loopback is still trusted
        (["127.0.0.1, 2001:db8::7, ::1"], "2001:db8::7"),
        (["127.0.0.2, 127.0.0.1"], "127.0.0.2"),  # loopback but outside the /32 -> untrusted
    ]
    for headers, expected in cases:
        assert effective_client_ip(headers, TRUSTED) == expected, headers
    wide = parse_cidrs(["127.0.0.0/8"])
    assert effective_client_ip(["198.51.100.1, 127.0.0.5, 127.9.9.9"], wide) == "198.51.100.1"


@pytest.mark.parametrize(
    ("expected_reason", "header_cases"),
    [
        pytest.param("xff_missing", ([], [""], ["   "], ["\t"], ["", " "]), id="missing"),
        pytest.param(
            "xff_invalid",
            (
                ["1.2.3.4,,5.6.7.8"],
                ["1.2.3.4, "],
                [", 1.2.3.4"],
                [" , "],
                ["1.2.3.4", ""],  # an empty second header adds an empty item after concatenation
                ["", "1.2.3.4"],
            ),
            id="empty_item",
        ),
        pytest.param(
            "xff_all_trusted",
            (["127.0.0.1, ::1"], ["127.0.0.1"], ["::ffff:127.0.0.1"], ["::1", "127.0.0.1"]),
            id="all_trusted",
        ),
    ],
)
def test_xff_header_rejections(expected_reason: str, header_cases: tuple[list[str], ...]) -> None:
    for headers in header_cases:
        assert _xff_reason(headers) == expected_reason, headers


def test_nb_pxy_04_more_than_16_items_is_an_error() -> None:
    assert MAX_XFF_ITEMS == 16
    assert effective_client_ip([_ips(16)], TRUSTED) == "198.51.100.16"
    assert _xff_reason([_ips(17)]) == "xff_too_many"
    assert _xff_reason([_ips(9), _ips(8)]) == "xff_too_many"  # counted across headers
    assert _xff_reason([_ips(16) + ", 127.0.0.1"]) == "xff_too_many"  # trusted items count too


def test_nb_pxy_06_invalid_literals_are_rejected() -> None:
    bad = [
        "not-an-ip",
        "localhost",
        "gateway.example.com",
        "203.0.113.7:443",
        "[2001:db8::1]",
        "[2001:db8::1]:443",
        "fe80::1%eth0",
        "::1%1",
        "01.2.3.4",
        "1.2.3.04",
        "::ffff:01.2.3.4",
        "0x7f.0.0.1",
        "1.2.3",
        "1.2.3.4.5",
        "256.1.1.1",
        "1.2.3.4/32",
        "1.2. 3.4",
        " 1.2.3.4",
        "1.2.3.4\t",
        "\uff11.2.3.4",
        "",
    ]
    for item in bad:
        with pytest.raises(XffError) as ei:
            parse_xff_item(item)
        assert ei.value.reason == "xff_invalid", item
    for header in ("203.0.113.7:443", "not-an-ip, 203.0.113.7", "[2001:db8::1]", "1.2. 3.4, 127.0.0.1"):
        assert _xff_reason([header]) == "xff_invalid", header


def test_nb_pxy_07_mapped_and_uppercase_literals_are_normalized() -> None:
    cases = {
        "::ffff:203.0.113.7": "203.0.113.7",
        "::FFFF:203.0.113.7": "203.0.113.7",
        "::ffff:cb00:7107": "203.0.113.7",
        "2001:DB8::1": "2001:db8::1",
        "2001:0DB8:0000:0000:0000:0000:0000:0001": "2001:db8::1",
        "203.0.113.7": "203.0.113.7",
    }
    for raw, norm in cases.items():
        assert parse_xff_item(raw) == norm, raw
    assert effective_client_ip(["::FFFF:203.0.113.7"], TRUSTED) == "203.0.113.7"
    assert effective_client_ip(["2001:DB8::1, ::1"], TRUSTED) == "2001:db8::1"
    assert effective_client_ip(["203.0.113.7, ::FFFF:127.0.0.1"], TRUSTED) == "203.0.113.7"


def test_nb_pxy_08_repeated_headers_concatenate_in_order() -> None:
    assert effective_client_ip(["203.0.113.7", "198.51.100.9, 127.0.0.1"], TRUSTED) == "198.51.100.9"
    assert effective_client_ip(["198.51.100.9", "203.0.113.7, 127.0.0.1"], TRUSTED) == "203.0.113.7"
    assert effective_client_ip(["203.0.113.7, 198.51.100.9", "127.0.0.1"], TRUSTED) == "198.51.100.9"
    head = (
        b"GET /qgw HTTP/1.1\r\n"
        b"Host: 127.0.0.1:7300\r\n"
        b"X-Forwarded-For: 203.0.113.7\r\n"
        b"Upgrade: websocket\r\n"
        b"x-forwarded-for: 198.51.100.9\r\n"
        b"X-FORWARDED-FOR: 127.0.0.1\r\n"
        b"\r\n"
    )
    req = parse_upgrade_head(head)
    assert req.xff() == ["203.0.113.7", "198.51.100.9", "127.0.0.1"]
    assert effective_client_ip(req.xff(), TRUSTED) == "198.51.100.9"
