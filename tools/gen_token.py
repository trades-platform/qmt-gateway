#!/usr/bin/env python3
"""Generate cryptographically strong per-principal authentication tokens (>=32 chars)."""

from __future__ import annotations

import argparse
import secrets


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate a high-entropy token for qmt-gateway principals.")
    parser.add_argument("-n", "--count", type=int, default=1, help="Number of tokens to generate")
    parser.add_argument("--bytes", type=int, default=32, help="Random byte length (default 32 -> 43 chars)")
    args = parser.parse_args()
    for _ in range(args.count):
        print(secrets.token_urlsafe(args.bytes))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
