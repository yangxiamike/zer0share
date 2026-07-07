#!/usr/bin/env python3
"""Run a zer0share local pro.query call from the command line."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from zer0share import pro_api


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Query local zer0share data.")
    parser.add_argument("api_name", help="Local API name, e.g. daily or stock_basic.")
    params_group = parser.add_mutually_exclusive_group()
    params_group.add_argument(
        "--params",
        default=None,
        help="JSON object passed as keyword arguments to pro.query.",
    )
    params_group.add_argument(
        "--params-file",
        default=None,
        help="UTF-8 JSON file containing the keyword arguments for pro.query.",
    )
    parser.add_argument(
        "--config",
        default="config/settings.toml",
        help="Path to zer0share settings.toml.",
    )
    parser.add_argument(
        "--head",
        type=int,
        default=20,
        help="Print the first N rows. Use 0 to print all rows.",
    )
    return parser.parse_args()


def load_params(args: argparse.Namespace) -> dict:
    if args.params_file:
        try:
            raw = Path(args.params_file).read_text(encoding="utf-8-sig")
        except OSError as exc:
            raise SystemExit(f"failed to read --params-file: {exc}") from exc
    else:
        raw = args.params or "{}"

    try:
        params = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"invalid JSON for query parameters: {exc}") from exc

    if not isinstance(params, dict):
        raise SystemExit("--params/--params-file must contain a JSON object")
    return params


def main() -> None:
    args = parse_args()
    params = load_params(args)

    pro = pro_api(args.config)
    df = pro.query(args.api_name, **params)

    print(f"api={args.api_name} rows={len(df)} columns={list(df.columns)}")
    preview = df if args.head == 0 else df.head(args.head)
    print(preview.to_string(index=False))


if __name__ == "__main__":
    main()