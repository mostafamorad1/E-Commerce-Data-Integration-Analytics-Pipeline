"""Post-load style quality checks on the 5 star tables (requirement FR-10).

Every check records: how many records were tested, how many failed, and the
pass rate. Critical checks fail the pipeline; the report is always saved.
"""
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from .errors import QualityError

log = logging.getLogger(__name__)

PAYMENT_TOLERANCE = 0.011        # one cent plus float noise
PAYMENT_MIN_PASS_RATE = 0.98     # KPI: data quality pass rate >= 98%


def _check(checks, name, table, failed, total, min_pass_rate=1.0, detail=""):
    failed, total = int(failed), int(total)
    pass_rate = 1.0 if total == 0 else (total - failed) / total
    checks.append({"check": name, "table": table, "records_checked": total,
                   "records_failed": failed, "pass_rate": round(pass_rate, 4),
                   "required_pass_rate": min_pass_rate,
                   "passed": pass_rate >= min_pass_rate, "detail": detail})


def run_quality_checks(star, clean_items_rows=None, payments_by_order=None):
    """Run all checks. `star` is a dict of the 5 star DataFrames."""
    fact, d_cust = star["fact_sales"], star["dim_customer"]
    d_prod, d_sell, d_date = star["dim_product"], star["dim_seller"], star["dim_date"]
    checks = []

    # 1. primary keys are unique (KPI: 0% duplicates after cleaning)
    keys = [("fact_sales", fact, ["order_id", "order_item_id"]),
            ("dim_customer", d_cust, ["customer_unique_id"]),
            ("dim_product", d_prod, ["product_id"]),
            ("dim_seller", d_sell, ["seller_id"]),
            ("dim_date", d_date, ["date_key"])]
    for table, df, cols in keys:
        _check(checks, "primary key is unique", table,
               df.duplicated(subset=cols).sum(), len(df), detail="/".join(cols))

    # 2. no nulls in key fields (KPI: 0% nulls in keys)
    null_cols = [("fact_sales", fact, ["order_id", "order_item_id", "customer_unique_id",
                                       "product_id", "seller_id", "date_key"]),
                 ("dim_customer", d_cust, ["customer_unique_id"]),
                 ("dim_product", d_prod, ["product_id"]),
                 ("dim_seller", d_sell, ["seller_id"]),
                 ("dim_date", d_date, ["date_key"])]
    for table, df, cols in null_cols:
        for col in cols:
            _check(checks, "no nulls in key field", table, df[col].isna().sum(), len(df),
                   detail=col)

    # 3. every foreign key has a matching dimension row (US-01 acceptance criteria)
    links = [("customer_unique_id", d_cust), ("product_id", d_prod),
             ("seller_id", d_sell), ("date_key", d_date)]
    for col, dim in links:
        _check(checks, "foreign key exists in dimension", "fact_sales",
               (~fact[col].isin(dim[col])).sum(), len(fact), detail=col)

    # 4. value rules
    _check(checks, "price >= 0", "fact_sales", (fact["price"] < 0).sum(), len(fact))
    _check(checks, "freight_value >= 0", "fact_sales", (fact["freight_value"] < 0).sum(), len(fact))
    gap = (fact["total_item_value"] - (fact["price"] + fact["freight_value"])).abs()
    _check(checks, "total_item_value = price + freight_value", "fact_sales",
           (gap > 0.005).sum(), len(fact))
    _check(checks, "delivery_days >= 0", "fact_sales",
           (fact["delivery_days"].dropna() < 0).sum(), fact["delivery_days"].notna().sum())

    # 5. nothing was lost between the cleaned items and the fact table
    if clean_items_rows is not None:
        _check(checks, "fact rows = cleaned order_items rows", "fact_sales",
               abs(len(fact) - clean_items_rows), clean_items_rows)

    # 6. revenue reconciliation with payments (payments are NOT in the fact table)
    if payments_by_order is not None:
        per_order = fact.groupby("order_id")["total_item_value"].sum().rename("items_total")
        joined = per_order.to_frame().join(
            payments_by_order.set_index("order_id")["total_payment_value"], how="inner")
        mismatch = ((joined["items_total"] - joined["total_payment_value"]).abs()
                    > PAYMENT_TOLERANCE).sum()
        _check(checks, "order total matches payments", "fact_sales vs payments",
               mismatch, len(joined), min_pass_rate=PAYMENT_MIN_PASS_RATE,
               detail="orders whose price+freight differs from the paid amount")

    total = sum(c["records_checked"] for c in checks)
    failed = sum(c["records_failed"] for c in checks)
    return {
        "run_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "overall_passed": all(c["passed"] for c in checks),
        "checks_passed": sum(c["passed"] for c in checks),
        "checks_total": len(checks),
        "record_pass_rate": round(1 - failed / max(total, 1), 6),
        "checks": checks,
    }


def save_report(report, quality_dir):
    quality_dir = Path(quality_dir)
    quality_dir.mkdir(parents=True, exist_ok=True)
    (quality_dir / "quality_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    pd.DataFrame(report["checks"]).assign(run_at=report["run_at"]).to_csv(
        quality_dir / "quality_report.csv", index=False, encoding="utf-8-sig")
    return quality_dir / "quality_report.json"


def raise_if_failed(report):
    failed = [f'{c["table"]}: {c["check"]} ({c["detail"]})'
              for c in report["checks"] if not c["passed"]]
    if failed:
        raise QualityError("Critical quality checks failed: " + "; ".join(failed))
