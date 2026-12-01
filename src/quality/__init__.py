"""Quality stage (owner: Mariam). The DAG calls run_quality after the load."""
import logging
from pathlib import Path

import pandas as pd

from src.transform.config import CLEAN_DIR, QUALITY_DIR, STAR_DIR

from .checks import raise_if_failed, run_quality_checks, save_report
from .errors import QualityError

log = logging.getLogger(__name__)

__all__ = ["run_quality", "run_quality_checks", "QualityError"]

STAR_TABLES = ["fact_sales", "dim_customer", "dim_product", "dim_seller", "dim_date"]


def run_quality(star_dir=None, clean_dir=None, quality_dir=None, fail_on_error=True):
    """Load the star tables, run the checks, save the report, fail if critical."""
    star_dir, clean_dir = Path(star_dir or STAR_DIR), Path(clean_dir or CLEAN_DIR)
    star = {n: pd.read_parquet(star_dir / f"{n}.parquet") for n in STAR_TABLES}
    items = pd.read_parquet(clean_dir / "order_items.parquet")
    payments = pd.read_parquet(clean_dir / "payments_by_order.parquet")

    report = run_quality_checks(star, clean_items_rows=len(items), payments_by_order=payments)
    path = save_report(report, quality_dir or QUALITY_DIR)
    log.info("quality: %d/%d checks passed, record pass rate %.4f%% -> %s",
             report["checks_passed"], report["checks_total"],
             report["record_pass_rate"] * 100, path)
    if fail_on_error:
        raise_if_failed(report)
    return report
