"""End-to-end test on the 1000-order sample (skipped when the sample folder is missing)."""
from pathlib import Path

import pandas as pd
import pytest

from src.extract import make_sample, run_extract
from src.quality import run_quality
from src.transform import run_transform, run_validate

SAMPLE = Path("data/sample")
RAW = Path("data/raw")
STAR = ["fact_sales", "dim_customer", "dim_product", "dim_seller", "dim_date"]

pytestmark = pytest.mark.skipif(not SAMPLE.exists(), reason="data/sample not found")


def run_all(work):
    staging, clean, star = work / "staging", work / "clean", work / "star"
    quality, rejected = work / "quality", work / "rejected"
    run_extract(SAMPLE, staging)
    run_validate(staging, quality)
    manifest = run_transform(staging, clean, star, rejected)
    report = run_quality(star, clean, quality)
    return manifest, report, star


def test_full_pipeline_on_sample(tmp_path):
    manifest, report, _ = run_all(tmp_path)
    assert report["overall_passed"]
    assert set(manifest["star"]) == set(STAR)
    assert all(info["rows"] > 0 for info in manifest["star"].values())


def test_rerun_gives_identical_tables(tmp_path):
    """Idempotency (NFR): the same input must give the same output every time."""
    _, _, first = run_all(tmp_path / "run1")
    _, _, second = run_all(tmp_path / "run2")
    for name in STAR:
        a = pd.read_parquet(first / f"{name}.parquet")
        b = pd.read_parquet(second / f"{name}.parquet")
        assert a.equals(b), name


@pytest.mark.skipif(not (RAW / "olist_orders_dataset.csv").exists(),
                    reason="raw Olist files not found in data/raw")
def test_make_sample_keeps_relationships(tmp_path):
    make_sample(RAW, tmp_path, n_orders=50)
    orders = pd.read_csv(tmp_path / "olist_orders_dataset.csv", dtype=str)
    items = pd.read_csv(tmp_path / "olist_order_items_dataset.csv", dtype=str)
    assert len(orders) == 50
    assert items["order_id"].isin(orders["order_id"]).all()
