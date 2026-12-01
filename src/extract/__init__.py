"""Extract stage (owner: Sara). The Airflow DAG calls `run_extract`."""
import logging
from pathlib import Path

from .api_extractor import extract_fx_rate
from .csv_extractor import extract_all_csv, extract_csv
from .config import STAGING_DIR
from .errors import ExtractError
from .sample import make_sample

log = logging.getLogger(__name__)

__all__ = ["run_extract", "extract_csv", "extract_all_csv", "extract_fx_rate",
           "make_sample", "ExtractError"]


def run_extract(raw_dir=None, staging_dir=None, with_api=False):
    """Single entry point for the DAG. Returns the manifest (dict of paths)."""
    manifest = extract_all_csv(raw_dir, staging_dir)
    if with_api:
        fx = extract_fx_rate()
        out = Path(staging_dir or STAGING_DIR) / "fx_rate.parquet"
        fx.to_parquet(out, index=False)
        manifest["fx_rate"] = {"path": str(out), "rows": int(len(fx))}
    log.info("extract finished: %s", {k: v["rows"] for k, v in manifest.items()})
    return manifest
