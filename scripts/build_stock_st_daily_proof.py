"""Explicit post-sync recovery command for immutable stock_st daily evidence."""

from __future__ import annotations

import argparse
from pathlib import Path

from zer0share.stock_status_daily_proof import write_post_sync_recovery_stock_st_daily_proof


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--sync-frontier", required=True)
    args = parser.parse_args()
    path = write_post_sync_recovery_stock_st_daily_proof(
        args.data_dir, args.trade_date, sync_frontier=args.sync_frontier
    )
    print(path)


if __name__ == "__main__":
    main()
