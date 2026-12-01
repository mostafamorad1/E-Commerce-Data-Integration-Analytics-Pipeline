"""Build a small, CONSISTENT sample of the raw data for fast testing.

Taking head(1000) of each file would break the relationships (items without
their orders, etc.). Instead we sample orders first and keep only the rows
connected to them.
"""
import logging
from pathlib import Path


from .config import RAW_DIR, SAMPLE_DIR, SOURCES
from .csv_extractor import extract_csv

log = logging.getLogger(__name__)


def make_sample(raw_dir=None, out_dir=None, n_orders=1000, seed=42):
    out_dir = Path(out_dir or SAMPLE_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_dir = raw_dir or RAW_DIR

    t = {name: extract_csv(name, raw_dir) for name in SOURCES}

    orders = t["orders"].sample(n=min(n_orders, len(t["orders"])), random_state=seed)
    order_ids = set(orders["order_id"])

    items = t["order_items"][t["order_items"]["order_id"].isin(order_ids)]
    customers = t["customers"][t["customers"]["customer_id"].isin(orders["customer_id"])]
    products = t["products"][t["products"]["product_id"].isin(items["product_id"])]
    sellers = t["sellers"][t["sellers"]["seller_id"].isin(items["seller_id"])]
    payments = t["payments"][t["payments"]["order_id"].isin(order_ids)]
    reviews = t["reviews"][t["reviews"]["order_id"].isin(order_ids)]
    zips = set(customers["customer_zip_code_prefix"]) | set(sellers["seller_zip_code_prefix"])
    geo = t["geolocation"][t["geolocation"]["geolocation_zip_code_prefix"].isin(zips)]

    sample = {
        "customers": customers, "sellers": sellers, "geolocation": geo,
        "category_translation": t["category_translation"], "products": products,
        "orders": orders, "order_items": items, "payments": payments, "reviews": reviews,
    }
    counts = {}
    for name, df in sample.items():
        df.to_csv(out_dir / SOURCES[name]["file"], index=False, encoding="utf-8")
        counts[name] = len(df)
    log.info("sample written to %s: %s", out_dir, counts)
    return counts
