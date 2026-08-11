from __future__ import annotations

import argparse
import json
from pathlib import Path

from zer0share.daily_tacolake_publish import (
    inspect_daily_tacolake_release,
    publish_daily_tacolake_release,
)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake-root", required=True, type=Path)
    parser.add_argument("--source-root", required=True, type=Path)
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--release-version", required=True)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    action = inspect_daily_tacolake_release if args.dry_run else publish_daily_tacolake_release
    result = action(
        args.lake_root, args.source_root, args.trade_date, release_version=args.release_version
    )
    print(json.dumps(result, ensure_ascii=False, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
