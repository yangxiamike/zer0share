from __future__ import annotations

import argparse
import json
from pathlib import Path

from zer0share.daily_preview import preview_daily_release


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake-root", required=True, type=Path)
    parser.add_argument("--trade-date", required=True)
    parser.add_argument("--release-version")
    args = parser.parse_args()
    print(
        json.dumps(
            preview_daily_release(
                args.lake_root,
                args.trade_date,
                release_version=args.release_version,
            ),
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
