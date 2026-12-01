"""Read one or more timestamped YouTube analytics JSON exports."""

import json
from pathlib import Path


def load_path(path):
    source = Path(path)
    with source.open(encoding="utf-8") as handle:
        records = json.load(handle)
    if isinstance(records, dict):
        records = records.get("videos", records.get("data"))
    if not isinstance(records, list):
        raise ValueError(f"{source}: expected a list or an object containing videos/data")
    return records


def load_files(data_dir, pattern="*.json"):
    """Yield (path, records) for every matching file in stable order."""
    for path in sorted(Path(data_dir).glob(pattern)):
        if path.is_file():
            yield path, load_path(path)
