"""Read the raw Olist CSV files and save them to the staging area."""
import json
import logging
from pathlib import Path

import pandas as pd

from .config import RAW_DIR, SOURCES, STAGING_DIR
from .errors import ExtractError

log = logging.getLogger(__name__)

ENCODINGS = ("utf-8", "utf-8-sig", "latin-1")


def extract_csv(name, raw_dir=None):
    """Read ONE raw file and return it as a DataFrame (no cleaning at all).

    Fails fast with ExtractError when the file is missing, empty, or has
    columns that differ from the registry (source schema changed).
    """
    if name not in SOURCES:
        raise ExtractError(f"Unknown source '{name}'. Known: {sorted(SOURCES)}")

    spec = SOURCES[name]
    path = Path(raw_dir or RAW_DIR) / spec["file"]

    if not path.exists():
        raise ExtractError(f"[{name}] file not found: {path}")
    if path.stat().st_size == 0:
        raise ExtractError(f"[{name}] file is empty: {path}")

    last_error = None
    for encoding in ENCODINGS:
        try:
            header = pd.read_csv(path, nrows=0, encoding=encoding)
            missing = [c for c in spec["columns"] if c not in header.columns]
            if missing:
                raise ExtractError(f"[{name}] missing columns {missing} in {path.name}")

            dtype = {c: spec["numeric"].get(c, "str") for c in header.columns}
            df = pd.read_csv(path, dtype=dtype, encoding=encoding)
            break
        except UnicodeDecodeError as exc:
            last_error = exc
            log.warning("[%s] encoding %s failed, trying next", name, encoding)
        except pd.errors.EmptyDataError as exc:
            raise ExtractError(f"[{name}] no data in {path.name}") from exc
    else:
        raise ExtractError(f"[{name}] could not decode {path.name}") from last_error

    if df.empty:
        raise ExtractError(f"[{name}] file has a header but no rows: {path.name}")

    log.info("[%s] read %d rows x %d cols from %s", name, len(df), df.shape[1], path.name)
    return df


def extract_all_csv(raw_dir=None, staging_dir=None):
    """Read every source, write each to staging as Parquet, return a manifest.

    The manifest (also saved as manifest.json) maps each source name to the
    staged file path and its row count. The next Airflow task receives
    PATHS, not DataFrames.
    """
    staging_dir = Path(staging_dir or STAGING_DIR)
    staging_dir.mkdir(parents=True, exist_ok=True)

    manifest = {}
    for name in SOURCES:
        df = extract_csv(name, raw_dir)
        out_path = staging_dir / f"{name}.parquet"
        df.to_parquet(out_path, index=False)
        manifest[name] = {"path": str(out_path), "rows": int(len(df))}
        log.info("[%s] staged -> %s", name, out_path)

    with open(staging_dir / "manifest.json", "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2)
    return manifest
