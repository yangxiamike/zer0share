from __future__ import annotations

import argparse
import json
from pathlib import Path

from zer0share.reconciliation import reconcile_tacolake_release


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--legacy-data-root", required=True, type=Path)
    parser.add_argument("--lake-root", required=True, type=Path)
    parser.add_argument("--release-version", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    result = reconcile_tacolake_release(
        args.legacy_data_root,
        args.lake_root,
        release_version=args.release_version,
    )
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8", newline="\n") as handle:
        json.dump(result, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")
    print(
        json.dumps(
            {
                key: result[key]
                for key in ("decision", "check_count", "passed_checks", "failed_checks")
            },
            ensure_ascii=False,
        )
    )
    if result["decision"] != "accepted":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
