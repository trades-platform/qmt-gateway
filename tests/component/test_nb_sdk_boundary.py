"""SDK dependency boundary (design D1/D21, tasks §20.8): T-NB-SDK-46.

Preferred path: a fresh virtual environment (``python -m venv --without-pip``, no system site packages) into which
only the ``msgspec`` and ``pyyaml`` distributions of the running interpreter are copied (offline, no index); the
repository ``src`` is the only other import root. Fallback (when no venv can be created): an isolated subprocess
(``-I -S``) whose meta-path hook refuses every top-level module that is neither stdlib nor ``msgspec``/``yaml``.
Either way ``import qmt_gateway.sdk`` must succeed without loading the Gateway runtime.
"""

from __future__ import annotations

import importlib.util
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[2]
SRC = REPO / "src"
ALLOWED_THIRD_PARTY = {"msgspec", "yaml", "_yaml"}
FORBIDDEN_PREFIXES = (
    "qmt_gateway.service",
    "qmt_gateway.core",
    "qmt_gateway.storage",
    "qmt_gateway.northbound",
    "qmt_gateway.web",
    "qmt_gateway.app",
    "qmt_gateway.config",
    "qmt_gateway.__main__",
)

_PROBE = r"""
import importlib.util, json, sys
import qmt_gateway.sdk as sdk
c = sdk.GatewayClient("tcp://127.0.0.1:7201", "alpha1", "s" * 43, accounts=["htsc_stock_01"])
assert c.state is sdk.ClientState.CLOSED
c_tls = sdk.GatewayClient("tls://127.0.0.1:7443", "alpha1", "s" * 43, accounts=["htsc_stock_01"])
assert c_tls.state is sdk.ClientState.CLOSED
assert "zmq" not in sys.modules
names = sorted(sys.modules)
third = sorted({
    n.split(".")[0] for n in names
    if n.split(".")[0] not in sys.stdlib_module_names and n.split(".")[0] != "qmt_gateway"
    and not n.startswith("_sysconfigdata") and not n.startswith("__")
    and n not in ("sitecustomize", "usercustomize")
})
def _absent(m):
    try:
        return importlib.util.find_spec(m) is None
    except ImportError:
        return True
print(json.dumps({
    "qmt": [n for n in names if n.startswith("qmt_gateway")],
    "third_party": third,
    "absent": [m for m in ("cryptography", "websockets", "zmq", "fastapi", "uvicorn") if _absent(m)],
}))
"""

_HOOK = r"""
import importlib.abc, sys
ALLOWED = {"msgspec", "yaml", "_yaml", "qmt_gateway"}
class _Deny(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path=None, target=None):
        top = name.split(".")[0]
        if top in sys.stdlib_module_names or top in ALLOWED or top.startswith("_sysconfigdata"):
            return None
        raise ImportError(f"blocked third-party module {name}")
sys.meta_path.insert(0, _Deny())
sys.path[:0] = [SRC_DIR, SITE_DIR]
"""


def _clean_env(extra: dict[str, str]) -> dict[str, str]:
    keep = ("PATH", "SYSTEMROOT", "HOME", "TEMP", "TMP", "LANG")
    env = {k: os.environ[k] for k in keep if k in os.environ}
    env.update(extra)
    return env


def _dist_dirs(site: Path, names: tuple[str, ...]) -> list[Path]:
    out: list[Path] = []
    for entry in site.iterdir():
        low = entry.name.lower()
        if any(low == n or low.startswith(n + "-") and low.endswith(".dist-info") for n in names):
            out.append(entry)
    return out


def _venv_probe(root: Path) -> dict[str, list[str]]:
    venv = root / "venv"
    subprocess.run(
        [sys.executable, "-m", "venv", "--without-pip", str(venv)], check=True, timeout=60, capture_output=True
    )
    py = venv / ("Scripts/python.exe" if sys.platform == "win32" else "bin/python")
    purelib = subprocess.run(
        [str(py), "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"],
        check=True,
        timeout=30,
        capture_output=True,
        text=True,
        env=_clean_env({}),
    ).stdout.strip()
    target = Path(purelib)
    import msgspec
    import yaml

    site = Path(msgspec.__file__).parent.parent
    assert Path(yaml.__file__).parent.parent == site
    for src in _dist_dirs(site, ("msgspec", "yaml", "_yaml", "pyyaml")):
        if src.is_dir():
            shutil.copytree(src, target / src.name)
        else:
            shutil.copy2(src, target / src.name)
    out = subprocess.run(
        [str(py), "-c", _PROBE],
        check=True,
        timeout=60,
        capture_output=True,
        text=True,
        cwd=str(root),
        env=_clean_env({"PYTHONPATH": str(SRC)}),
    )
    res: dict[str, list[str]] = json.loads(out.stdout.strip().splitlines()[-1])
    return res


def _isolated_subprocess_probe(root: Path) -> dict[str, list[str]]:
    import msgspec

    site = str(Path(msgspec.__file__).parent.parent)
    hook = _HOOK.replace("SRC_DIR", repr(str(SRC))).replace("SITE_DIR", repr(site))
    out = subprocess.run(
        [sys.executable, "-I", "-S", "-c", hook + _PROBE],
        check=True,
        timeout=60,
        capture_output=True,
        text=True,
        cwd=str(root),
        env=_clean_env({}),
    )
    res: dict[str, list[str]] = json.loads(out.stdout.strip().splitlines()[-1])
    return res


@pytest.mark.contract
def test_nb_sdk_46_sdk_imports_with_only_msgspec_and_pyyaml(
    tmp_path: Path, record_property: pytest.RecordProperty
) -> None:
    assert importlib.util.find_spec("msgspec") is not None and importlib.util.find_spec("yaml") is not None
    try:
        res = _venv_probe(tmp_path)
        path = "venv"
    except (subprocess.CalledProcessError, OSError, AssertionError) as exc:
        record_property("venv_error", repr(exc))
        res = _isolated_subprocess_probe(tmp_path)
        path = "isolated-subprocess"
    record_property("isolation", path)
    print(f"T-NB-SDK-46 isolation path: {path}")
    loaded = res["qmt"]
    assert "qmt_gateway.sdk" in loaded and "qmt_gateway.sdk.client" in loaded
    assert [m for m in loaded if m.startswith(FORBIDDEN_PREFIXES)] == []
    assert set(res["third_party"]) <= ALLOWED_THIRD_PARTY, res["third_party"]
    if path == "venv":
        assert {"cryptography", "websockets", "zmq", "fastapi", "uvicorn"} <= set(res["absent"])
