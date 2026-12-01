"""The two functions the Airflow DAG calls for this stage: validate and transform."""
import json
import logging
from pathlib import Path

import pandas as pd

from src.extract.config import SOURCES

from .build import (build_dim_customer, build_dim_date, build_dim_product,
                    build_dim_seller, build_fact_sales)
from .clean import (aggregate_payments, clean_category_translation, clean_customers,
                    clean_geolocation, clean_order_items, clean_orders, clean_payments,
                    clean_products, clean_reviews, clean_sellers)
from .config import (CLEAN_CSV_DIR, CLEAN_DIR, QUALITY_DIR, REJECT_DIR, STAGING_DIR,
                     STAR_DIR)
from .errors import ValidationError
from .validate import validate_raw

log = logging.getLogger(__name__)


def load_staging(staging_dir=None):
    """Read every staged Parquet file written by the extract stage."""
    staging_dir = Path(staging_dir or STAGING_DIR)
    return {name: pd.read_parquet(staging_dir / f"{name}.parquet") for name in SOURCES}


def run_validate(staging_dir=None, quality_dir=None, raise_on_fail=True):
    """Validate all raw tables, save validation_report.json, fail if any table fails."""
    raw = load_staging(staging_dir)
    reports = [validate_raw(df, name, raise_on_fail=False) for name, df in raw.items()]

    quality_dir = Path(quality_dir or QUALITY_DIR)
    quality_dir.mkdir(parents=True, exist_ok=True)
    (quality_dir / "validation_report.json").write_text(
        json.dumps(reports, indent=2), encoding="utf-8")

    failed = [r["table"] for r in reports if not r["passed"]]
    log.info("validation finished: %d tables, failed=%s", len(reports), failed)
    if failed and raise_on_fail:
        raise ValidationError(f"Validation failed for: {failed}")
    return reports


def _save(df, directory, name, csv_dir=None):
    directory.mkdir(parents=True, exist_ok=True)
    df.to_parquet(directory / f"{name}.parquet", index=False)
    if csv_dir is not None:
        csv_dir.mkdir(parents=True, exist_ok=True)
        df.to_csv(csv_dir / f"{name}.csv", index=False, encoding="utf-8-sig")


def run_transform(staging_dir=None, clean_dir=None, star_dir=None, reject_dir=None,
                  export_csv=False, csv_dir=None):
    """Clean all tables (dimensions first), build the 5 star tables, save everything."""
    clean_dir = Path(clean_dir or CLEAN_DIR)
    star_dir = Path(star_dir or STAR_DIR)
    reject_dir = Path(reject_dir or REJECT_DIR)
    csv_dir = Path(csv_dir or CLEAN_CSV_DIR) if export_csv else None

    raw = load_staging(staging_dir)
    rejects = {}

    # reference / dimension tables first, transactional tables after
    customers = clean_customers(raw["customers"], rejects)
    sellers = clean_sellers(raw["sellers"], rejects)
    geo = clean_geolocation(raw["geolocation"], rejects)
    translation = clean_category_translation(raw["category_translation"], raw["products"])
    products = clean_products(raw["products"], translation, rejects)
    orders = clean_orders(raw["orders"], rejects)
    items = clean_order_items(raw["order_items"], orders, products, sellers, rejects)
    payments = clean_payments(raw["payments"], orders, rejects)
    reviews = clean_reviews(raw["reviews"], rejects)
    payments_by_order = aggregate_payments(payments)

    cleaned = {"customers": customers, "sellers": sellers, "geolocation": geo,
               "category_translation": translation, "products": products, "orders": orders,
               "order_items": items, "payments": payments, "reviews": reviews,
               "payments_by_order": payments_by_order}
    for name, df in cleaned.items():
        _save(df, clean_dir, name, csv_dir)

    star = {"dim_customer": build_dim_customer(customers, orders, geo),
            "dim_product": build_dim_product(products),
            "dim_seller": build_dim_seller(sellers, geo),
            "dim_date": build_dim_date(orders),
            "fact_sales": build_fact_sales(items, orders, customers)}
    for name, df in star.items():
        _save(df, star_dir, name)

    reject_dir.mkdir(parents=True, exist_ok=True)
    for name, df in rejects.items():
        df.to_csv(reject_dir / f"{name}_rejected.csv", index=False, encoding="utf-8-sig")

    manifest = {
        "clean": {n: {"path": str(clean_dir / f"{n}.parquet"), "rows": int(len(d))}
                  for n, d in cleaned.items()},
        "star": {n: {"path": str(star_dir / f"{n}.parquet"), "rows": int(len(d))}
                 for n, d in star.items()},
        "rejected": {n: int(len(d)) for n, d in rejects.items()},
    }
    star_dir.mkdir(parents=True, exist_ok=True)
    (star_dir / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log.info("transform finished: star=%s rejected=%s",
             {n: v["rows"] for n, v in manifest["star"].items()}, manifest["rejected"])
    return manifest
