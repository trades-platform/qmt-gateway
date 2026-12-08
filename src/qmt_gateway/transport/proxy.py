"""Same-host trusted reverse proxy helpers (design D8, §3.14): pure functions, no I/O.

The Gateway only authenticates the *last hop*: the direct peer must be in the listener's ``proxy.trusted``
loopback CIDRs **and** present ``X-QGW-Proxy-Secret``. The effective client is then the rightmost
``X-Forwarded-For`` entry that is not trusted; any ambiguity is a hard ``400`` (never fall back to the peer).

``parse_xff_item`` accepts any literal ``ipaddress.ip_address()`` parses (runtime rule) and is deliberately
independent from the configuration-layer *canonical literal* rule used for listener hosts.
"""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
from collections.abc import Iterable, Sequence
from dataclasses import dataclass

from qmt_gateway.transport.spi import normalize_ip

MAX_XFF_ITEMS = 16
PROXY_SECRET_HEADER = "x-qgw-proxy-secret"
XFF_HEADER = "x-forwarded-for"

IPNetwork = ipaddress.IPv4Network | ipaddress.IPv6Network


@dataclass(frozen=True, slots=True)
class ProxySettings:
    trusted: tuple[str, ...]
    secret: str
    cert_files: tuple[str, ...] = ()
    # Build budget of the proxy-certificate holder (northbound.tls_reload_timeout_s, same as the TLS holders).
    reload_timeout_s: float = 10.0


class XffError(ValueError):
    """Rejected forwarding chain; ``reason`` ∈ {xff_missing, xff_invalid, xff_too_many, xff_all_trusted}."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


def parse_cidrs(items: Iterable[str]) -> tuple[IPNetwork, ...]:
    return tuple(ipaddress.ip_network(s, strict=False) for s in items)


def ip_in_cidrs(ip: str, cidrs: Sequence[IPNetwork]) -> bool:
    try:
        addr = ipaddress.ip_address(normalize_ip(ip))
    except ValueError:
        return False
    return any(addr.version == net.version and addr in net for net in cidrs)


def parse_xff_item(item: str) -> str:
    """One ``X-Forwarded-For`` entry -> normalized IP (IPv4-mapped -> IPv4, IPv6 -> compressed lowercase).

    Rejects ports, brackets, zones, host names, embedded whitespace and leading-zero IPv4 octets."""
    if not item or any(c in item for c in " \t[]%/") or item != item.strip():
        raise XffError("xff_invalid")
    try:
        addr = ipaddress.ip_address(item)
    except ValueError as exc:
        raise XffError("xff_invalid") from exc
    if isinstance(addr, ipaddress.IPv6Address) and addr.ipv4_mapped is not None:
        return str(addr.ipv4_mapped)
    return str(addr)


def effective_client_ip(xff_headers: Sequence[str], trusted: Sequence[IPNetwork]) -> str:
    """Strict rightmost-untrusted rule over all ``X-Forwarded-For`` headers concatenated in arrival order."""
    if not xff_headers or not any(h.strip(" \t") for h in xff_headers):
        raise XffError("xff_missing")
    items = [part.strip(" \t") for part in ",".join(xff_headers).split(",")]
    if any(not it for it in items):
        raise XffError("xff_invalid")
    if len(items) > MAX_XFF_ITEMS:
        raise XffError("xff_too_many")
    parsed = [parse_xff_item(it) for it in items]
    for ip in reversed(parsed):
        if not ip_in_cidrs(ip, trusted):
            return ip
    raise XffError("xff_all_trusted")


def secret_matches(provided: str | None, expected: str) -> bool:
    """Constant-time comparison (digests compared, so neither content nor length leaks through timing)."""
    a = hashlib.sha256((provided or "").encode("utf-8", "surrogateescape")).digest()
    b = hashlib.sha256(expected.encode("utf-8", "surrogateescape")).digest()
    return provided is not None and hmac.compare_digest(a, b)
