"""Validate RAW data before any cleaning (requirement FR-03).

Three result levels per check:
  pass  - nothing wrong
  warn  - a few bad values; the clean stage handles them
  fail  - structure is wrong or too many bad values -> the DAG task must stop
"""
import logging

import pandas as pd

from src.extract.config import SOURCES

from .config import MAX_VIOLATION_RATE
from .errors import ValidationError

log = logging.getLogger(__name__)

KEY_COLUMNS = {
    "customers": ["customer_id", "customer_unique_id"],
    "sellers": ["seller_id"],
    "geolocation": ["geolocation_zip_code_prefix"],
    "category_translation": ["product_category_name", "product_category_name_english"],
    "products": ["product_id"],
    "orders": ["order_id", "customer_id", "order_status"],
    "order_items": ["order_id", "order_item_id", "product_id", "seller_id"],
    "payments": ["order_id"],
    "reviews": ["review_id", "order_id"],
}

# column -> (minimum, maximum); None = no limit
RANGE_RULES = {
    "geolocation": {"geolocation_lat": (-34.0, 6.0), "geolocation_lng": (-74.0, -34.0)},
    "products": {"product_weight_g": (0.01, None), "product_length_cm": (0.01, None),
                 "product_height_cm": (0.01, None), "product_width_cm": (0.01, None)},
    "order_items": {"order_item_id": (1, None), "price": (0, None), "freight_value": (0, None)},
    "payments": {"payment_installments": (0, None), "payment_value": (0, None)},
    "reviews": {"review_score": (1, 5)},
}

DATE_COLUMNS = {
    "orders": ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
               "order_delivered_customer_date", "order_estimated_delivery_date"],
    "order_items": ["shipping_limit_date"],
    "reviews": ["review_creation_date", "review_answer_timestamp"],
}


def _result(name, status, count, detail=""):
    return {"check": name, "status": status, "count": int(count), "detail": detail}


def _level(bad, total):
    """warn for a few bad values, fail above the allowed share."""
    if bad == 0:
        return "pass"
    return "fail" if bad / max(total, 1) > MAX_VIOLATION_RATE else "warn"


def validate_raw(df, name, raise_on_fail=True):
    """Check one raw table and return a report dict."""
    spec = SOURCES[name]
    checks = []

    missing = [c for c in spec["columns"] if c not in df.columns]
    checks.append(_result("schema: expected columns present",
                          "fail" if missing else "pass", len(missing), f"missing={missing}"))

    for col in spec["numeric"]:
        if col in df.columns and not pd.api.types.is_numeric_dtype(df[col]):
            checks.append(_result(f"type: {col} is numeric", "fail", 1, str(df[col].dtype)))

    for col in KEY_COLUMNS.get(name, []):
        if col in df.columns:
            nulls = df[col].isna().sum()
            checks.append(_result(f"key not null: {col}", "fail" if nulls else "pass", nulls))

    for col, (low, high) in RANGE_RULES.get(name, {}).items():
        if col not in df.columns:
            continue
        values = df[col].dropna()
        bad = (values < low).sum() if low is not None else 0
        bad += (values > high).sum() if high is not None else 0
        checks.append(_result(f"range: {col} in [{low}, {high}]", _level(bad, len(values)), bad))

    for col in DATE_COLUMNS.get(name, []):
        if col not in df.columns:
            continue
        present = df[col].dropna()
        bad = pd.to_datetime(present, errors="coerce").isna().sum()
        checks.append(_result(f"date parses: {col}", _level(bad, len(present)), bad))

    duplicates = int(df.duplicated().sum())
    checks.append(_result("info: exact duplicate rows", "pass", duplicates,
                          "removed later by the clean stage"))

    failed = [c for c in checks if c["status"] == "fail"]
    report = {"table": name, "rows": int(len(df)), "passed": not failed, "checks": checks}
    for c in checks:
        if c["status"] != "pass":
            log.warning("[validate:%s] %s -> %s (%d) %s", name, c["check"],
                        c["status"], c["count"], c["detail"])
    if failed and raise_on_fail:
        raise ValidationError(f"[{name}] " + "; ".join(c["check"] for c in failed))
    return report
