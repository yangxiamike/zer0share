"""Build frozen physical-integrity evidence for official stock_st partitions."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from zer0share.stock_status_integrity import (
    build_stock_status_official_integrity,
    write_stock_status_official_integrity,
)


DEFAULT_DATA_DIR = Path(r"C:\Users\hp\Documents\zer0share\data")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    manifest = build_stock_status_official_integrity(args.data_dir)
    if not args.dry_run:
        write_stock_status_official_integrity(args.data_dir)
    print(
        json.dumps(
            {
                "mode": "dry-run" if args.dry_run else "publish",
                "manifest_id": manifest["manifest_id"],
                "partition_count": manifest["partition_count"],
                "writes": 0 if args.dry_run else 1,
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
