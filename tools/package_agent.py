#!/usr/bin/env python3
"""Package qmt_agent/ + agent.example.json into a self-contained zip archive for big-QMT deployment."""

from __future__ import annotations

import argparse
from pathlib import Path
import zipfile


def package_agent(repo_root: Path, output_path: Path) -> Path:
    agent_dir = repo_root / "qmt_agent"
    example_cfg = repo_root / "config" / "agent.example.json"
    output_path.parent.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(output_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for file_path in sorted(agent_dir.rglob("*.py")):
            if "__pycache__" in file_path.parts:
                continue
            rel = file_path.relative_to(repo_root)
            zf.write(file_path, arcname=str(rel))
        if example_cfg.exists():
            zf.write(example_cfg, arcname="agent.example.json")
    return output_path


def main() -> int:
    parser = argparse.ArgumentParser(description="Bundle qmt_agent into a deployable zip archive.")
    parser.add_argument(
        "-o",
        "--output",
        default="dist/qmt_agent-1.0.0.zip",
        help="Destination zip path",
    )
    args = parser.parse_args()
    root = Path(__file__).resolve().parent.parent
    out = package_agent(root, Path(args.output))
    print(f"Packaged qmt_agent -> {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
