#!/usr/bin/env python3
"""Standalone consumer smoke test for an installed ``qmt-gateway-sdk`` wheel.

Uses ONLY Python stdlib + the installed ``qmt_gateway.sdk`` distribution (zero repository imports). Designed to be
invoked with ``python -I`` from a neutral working directory outside the repository.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib.metadata as importlib_metadata
import importlib.util as importlib_util
import os
from pathlib import Path
import re
import socket
import sys
import sysconfig
import tempfile
import uuid

FORBIDDEN_QMT_PREFIXES: tuple[str, ...] = (
    "qmt_gateway.app",
    "qmt_gateway.config",
    "qmt_gateway.service",
    "qmt_gateway.core",
    "qmt_gateway.storage",
    "qmt_gateway.northbound",
    "qmt_gateway.web",
    "qmt_gateway.__main__",
)
FORBIDDEN_EXTERNAL_MODULES: tuple[str, ...] = (
    "yaml",
    "fastapi",
    "uvicorn",
    "cryptography",
    "websockets",
    "zmq",
)
FORBIDDEN_FILE_PREFIXES: tuple[str, ...] = (
    "qmt_gateway/app.py",
    "qmt_gateway/config.py",
    "qmt_gateway/service.py",
    "qmt_gateway/core/",
    "qmt_gateway/storage/",
    "qmt_gateway/northbound/",
    "qmt_gateway/web/",
    "qmt_gateway/__main__.py",
    "qmt_agent/",
)
FORBIDDEN_FILE_SUFFIXES: tuple[str, ...] = (".sql", ".yaml", ".yml")

_SPECIFIER_ITEM = r"(?:===|==|!=|<=|>=|~=|<(?!>)|>)\s*[0-9][0-9A-Za-z._*-]*"
_MSGSPEC_REQ_RE = re.compile(rf"^msgspec\s*{_SPECIFIER_ITEM}(?:\s*,\s*{_SPECIFIER_ITEM})*$", re.IGNORECASE)
_SYSCONFIG_DATA_RE = re.compile(r"^_sysconfigdata_[A-Za-z0-9_-]*$")
_ALLOWED_DELTA_TOPS: frozenset[str] = (
    frozenset(sys.stdlib_module_names)
    | frozenset(sys.builtin_module_names)
    | frozenset({"qmt_gateway", "msgspec", "__main__"})
)


def _matches_prefix(mod: str, prefix: str) -> bool:
    return mod == prefix or mod.startswith(prefix + ".")


def _is_allowed_top(top: str) -> bool:
    if top in _ALLOWED_DELTA_TOPS:
        return True
    if _SYSCONFIG_DATA_RE.fullmatch(top) is not None:
        mod = sys.modules.get(top)
        origin = getattr(mod, "__file__", None)
        if origin is None:
            return True
        stdlib = Path(sysconfig.get_paths()["stdlib"]).resolve()
        return Path(origin).resolve().is_relative_to(stdlib)
    return False


def _check_module_delta(before: set[str], stage: str) -> None:
    """Inspect only modules newly loaded since ``before`` (handles seeded-venv startup modules like _distutils_hack)."""
    delta = set(sys.modules) - before
    forbidden_qmt = sorted(m for m in delta if any(_matches_prefix(m, p) for p in FORBIDDEN_QMT_PREFIXES))
    if forbidden_qmt:
        raise AssertionError(f"[{stage}] forbidden qmt_gateway modules loaded: {forbidden_qmt}")
    bad_tops = sorted({m.split(".", 1)[0] for m in delta if not _is_allowed_top(m.split(".", 1)[0])})
    if bad_tops:
        raise AssertionError(f"[{stage}] unexpected third-party modules loaded: {bad_tops}")


def _assert_absent(mod: str) -> None:
    try:
        spec = importlib_util.find_spec(mod)
    except ModuleNotFoundError:
        spec = None
    if spec is not None:
        raise AssertionError(f"forbidden module {mod!r} is discoverable at {spec.origin!r}")


def _check_provenance_and_metadata(expected_requires_dist: str | None) -> tuple[str, Path]:
    try:
        full_dist = importlib_metadata.distribution("qmt-gateway")
    except importlib_metadata.PackageNotFoundError:
        full_dist = None
    if full_dist is not None:
        raise AssertionError("full 'qmt-gateway' distribution must not be installed in an isolated SDK consumer env")

    import qmt_gateway  # noqa: PLC0415

    if qmt_gateway.__file__ is None:
        raise AssertionError("qmt_gateway.__file__ is None (PEP 420 namespace instead of regular package)")
    origin = Path(qmt_gateway.__file__).resolve()
    purelib = Path(sysconfig.get_paths()["purelib"]).resolve()
    if not origin.is_relative_to(purelib):
        raise AssertionError(f"qmt_gateway loaded from {origin}, outside purelib {purelib}")

    dist_ver = importlib_metadata.version("qmt-gateway-sdk")
    if dist_ver != qmt_gateway.__version__:
        raise AssertionError(f"dist version {dist_ver!r} != qmt_gateway.__version__ {qmt_gateway.__version__!r}")

    reqs = list(importlib_metadata.requires("qmt-gateway-sdk") or [])
    if len(reqs) != 1 or not _MSGSPEC_REQ_RE.fullmatch(reqs[0].strip()):
        raise AssertionError(f"unexpected Requires-Dist for qmt-gateway-sdk: {reqs!r}")
    if expected_requires_dist is not None and reqs[0].strip() != expected_requires_dist.strip():
        raise AssertionError(f"Requires-Dist {reqs[0]!r} != expected {expected_requires_dist!r}")

    files = list(importlib_metadata.files("qmt-gateway-sdk") or [])
    if not files:
        raise AssertionError("importlib.metadata.files('qmt-gateway-sdk') is empty")
    for f in files:
        rel = f.as_posix()
        if rel.startswith(FORBIDDEN_FILE_PREFIXES) or rel.endswith(FORBIDDEN_FILE_SUFFIXES):
            raise AssertionError(f"forbidden file present in installed qmt-gateway-sdk metadata: {rel!r}")

    return dist_ver, origin


def _check_transports() -> list[str]:
    from qmt_gateway.sdk import ConfigError, GatewayClient, TlsClientSettings  # noqa: PLC0415
    from qmt_gateway.transport import registry  # noqa: PLC0415

    registry._ensure_builtin_registered()
    schemes = sorted(registry._CLIENTS)
    expected_schemes = ["npipe", "tcp", "tls", "unix", "ws", "wss"]
    if schemes != expected_schemes:
        raise AssertionError(f"registered client schemes mismatch: {schemes!r} != {expected_schemes!r}")

    secret = "s" * 43
    valid_urls = [
        ("tcp://127.0.0.1:7201", None),
        ("ws://127.0.0.1:7201/qgw", None),
        ("tls://127.0.0.1:7443", TlsClientSettings()),
        ("wss://127.0.0.1:8443/qgw", TlsClientSettings()),
    ]
    if sys.platform == "win32":
        valid_urls.append(("npipe://./pipe/qgw-sdk-smoke", None))
        invalid_urls = ["unix:///tmp/qgw-sdk-smoke.sock"]
    else:
        valid_urls.append(("unix:///tmp/qgw-sdk-smoke.sock", None))
        invalid_urls = ["npipe://./pipe/qgw-sdk-smoke"]
    invalid_urls.extend(["tcp://10.0.0.1:7201", "ws://10.0.0.1:7201/qgw", "zmq+tcp://127.0.0.1:7201"])

    for url, tls in valid_urls:
        cli = GatewayClient(url, "smoke1", secret, accounts=["htsc_stock_01"], tls=tls)
        if cli.url != url:
            raise AssertionError(f"unexpected cli.url {cli.url!r} for {url!r}")

    for bad_url in invalid_urls:
        try:
            GatewayClient(bad_url, "smoke1", secret, accounts=["htsc_stock_01"])
        except ConfigError:
            pass
        else:
            raise AssertionError(f"expected ConfigError for invalid URL {bad_url!r}")

    if sys.platform == "win32":
        from qmt_gateway.transport import npipe_backend  # noqa: PLC0415
        from qmt_gateway.transport.npipe_win import WinIocpBackend  # noqa: PLC0415

        backend = npipe_backend.default_backend()
        if not isinstance(backend, WinIocpBackend):
            raise AssertionError(f"expected WinIocpBackend on win32, got {type(backend).__name__}")

    return schemes


async def _exercise_offline_url(url: str, seq_store_path: Path, label: str) -> list[str]:
    from qmt_gateway.sdk import ClientHandlers, ClientState, GatewayClient  # noqa: PLC0415

    states: list[str] = []
    backoff_evt = asyncio.Event()

    def _on_state(st: ClientState, detail: str | None) -> None:
        states.append(st.value)
        if st is ClientState.BACKOFF:
            backoff_evt.set()

    cli = GatewayClient(
        url,
        "smoke1",
        "s" * 43,
        accounts=["htsc_stock_01"],
        seq_store_path=str(seq_store_path),
        connect_timeout_s=1.0,
        handlers=ClientHandlers(on_connection_state=_on_state),
    )
    lock_path = Path(str(seq_store_path) + ".lock")
    await cli.start()
    try:
        if not lock_path.exists():
            raise AssertionError(f"[{label}] cursor lock file not created at {lock_path}")
        try:
            await asyncio.wait_for(backoff_evt.wait(), timeout=3.0)
        except TimeoutError as exc:
            raise AssertionError(f"[{label}] client never reached BACKOFF (states={states})") from exc
        if cli.stats.connect_attempts < 1:
            raise AssertionError(f"[{label}] expected >=1 connect attempt, got {cli.stats.connect_attempts}")
        try:
            await cli.wait_ready(timeout=0.15)
        except TimeoutError:
            pass
        else:
            raise AssertionError(f"[{label}] wait_ready unexpectedly succeeded against closed endpoint")
    finally:
        await asyncio.wait_for(cli.close(), timeout=5.0)

    if cli.state is not ClientState.CLOSED:
        raise AssertionError(f"[{label}] expected CLOSED after close(), got {cli.state}")
    return states


async def _check_offline_lifecycle() -> list[str]:
    with tempfile.TemporaryDirectory(prefix="qgw-sdk-smoke-") as tmp_dir:
        tmp = Path(tmp_dir)
        if sys.platform != "win32":
            os.chmod(tmp, 0o700)

        # Bind an ephemeral loopback socket WITHOUT calling listen() so the port stays reserved and refuses dials.
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
            states = await _exercise_offline_url(f"tcp://127.0.0.1:{port}", tmp / "tcp_seq.json", "tcp")
        finally:
            sock.close()

        if sys.platform == "win32":
            pipe_url = f"npipe://./pipe/qgw-sdk-smoke-{uuid.uuid4().hex[:12]}"
            await _exercise_offline_url(pipe_url, tmp / "npipe_seq.json", "npipe")

    return states


def _check_catalog_sdk_surface() -> None:
    import inspect  # noqa: PLC0415
    import msgspec  # noqa: PLC0415
    import qmt_gateway.sdk as sdk  # noqa: PLC0415
    from qmt_gateway.sdk.rpc import SDK_METHODS  # noqa: PLC0415

    for method_name in ("get_account_mappings", "get_discovered_accounts"):
        if method_name not in SDK_METHODS:
            raise AssertionError(f"missing {method_name!r} in qmt_gateway.sdk.rpc.SDK_METHODS")
        fn = getattr(sdk.GatewayClient, method_name, None)
        if not inspect.iscoroutinefunction(fn):
            raise AssertionError(f"GatewayClient.{method_name} must be an async method")
        sig = inspect.signature(fn)
        for pname, param in list(sig.parameters.items())[1:]:
            if param.kind is not inspect.Parameter.KEYWORD_ONLY:
                raise AssertionError(f"GatewayClient.{method_name} parameter {pname!r} must be keyword-only")

    for export_name in (
        "AccountMappingDTO",
        "DiscoveredAccountDTO",
        "DiscoveryAgentDTO",
        "GetAccountMappingsResultDTO",
        "GetDiscoveredAccountsResultDTO",
    ):
        if not hasattr(sdk, export_name):
            raise AssertionError(f"qmt_gateway.sdk missing export {export_name!r}")

    sample_map = sdk.GetAccountMappingsResultDTO(
        mappings=[
            sdk.AccountMappingDTO(
                account_id="htsc_stock_01",
                account_type=sdk.AccountType.STOCK,
                provider="htsc",
                agent_id="htsc-01",
                broker_account_mask="****0001",
                source="CONFIG",
                effective=True,
                pending_restart=False,
                risk_configured=True,
                in_scope=True,
            )
        ],
        server_us=1,
    )
    decoded_map = msgspec.json.decode(msgspec.json.encode(sample_map), type=sdk.GetAccountMappingsResultDTO)
    if decoded_map != sample_map:
        raise AssertionError("GetAccountMappingsResultDTO JSON roundtrip mismatch")

    sample_disc = sdk.GetDiscoveredAccountsResultDTO(
        agents=[
            sdk.DiscoveryAgentDTO(
                agent_id="htsc-01",
                provider="htsc",
                connected=True,
                register_state="ACCEPTED",
                missing=0,
                unexpected=0,
            )
        ],
        items=[
            sdk.DiscoveredAccountDTO(
                discovery_id=1,
                agent_id="htsc-01",
                provider="htsc",
                broker_account_mask="****0003",
                trust="UNVERIFIED",
                declared_account_types=[sdk.AccountType.CREDIT],
                present=True,
                stale=False,
                first_seen_us=1,
                last_reported_us=1,
                status="PENDING",
                effective_status="PENDING",
                type_report_mismatch=False,
            )
        ],
        server_us=1,
    )
    decoded_disc = msgspec.json.decode(msgspec.json.encode(sample_disc), type=sdk.GetDiscoveredAccountsResultDTO)
    if decoded_disc != sample_disc:
        raise AssertionError("GetDiscoveredAccountsResultDTO JSON roundtrip mismatch")

    # Downstream quant-platform _sdk_shim.py structural sentinel: preserve private seams on GatewayClient.
    probe_cli = sdk.GatewayClient("tcp://127.0.0.1:7201", "smoke1", "s" * 43, accounts=["htsc_stock_01"])
    for attr in ("state", "_gen", "_book", "_call_on"):
        if not hasattr(probe_cli, attr):
            raise AssertionError(f"GatewayClient missing required seam {attr!r}")
    for book_attr in ("gateway_id", "session_epoch", "observe_all"):
        if not hasattr(probe_cli._book, book_attr):
            raise AssertionError(f"GatewayClient._book missing required seam {book_attr!r}")
    if not callable(probe_cli._call_on):
        raise AssertionError("GatewayClient._call_on must be callable")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Standalone consumer smoke test for qmt-gateway-sdk.")
    parser.add_argument(
        "--expected-requires-dist",
        default=None,
        help="Optional exact Requires-Dist string to assert against installed metadata",
    )
    args = parser.parse_args(argv)

    # Capture startup modules BEFORE importing qmt_gateway so seeded-venv startup hooks (_distutils_hack, etc.)
    # do not cause false positives while the SDK import/runtime delta stays strictly checked.
    before = set(sys.modules)

    for forbidden in (*FORBIDDEN_QMT_PREFIXES, *FORBIDDEN_EXTERNAL_MODULES):
        _assert_absent(forbidden)

    version, origin = _check_provenance_and_metadata(args.expected_requires_dist)

    import qmt_gateway.sdk as sdk  # noqa: F401, PLC0415

    _check_module_delta(before, "after_sdk_import")

    _check_catalog_sdk_surface()
    _check_module_delta(before, "after_catalog_surface")

    schemes = _check_transports()
    _check_module_delta(before, "after_registry_init")

    states = asyncio.run(_check_offline_lifecycle())
    _check_module_delta(before, "after_lifecycle")

    print(
        f"OK qmt-gateway-sdk {version} origin={origin} schemes={','.join(schemes)} "
        f"states={'->'.join(states[:4])}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
