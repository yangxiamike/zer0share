from dataclasses import dataclass
from pathlib import Path


@dataclass
class QueryContext:
    data_dir: Path
    universe_dir: Path | None = None
    release_version: str | None = None
    data_version: str | None = None
