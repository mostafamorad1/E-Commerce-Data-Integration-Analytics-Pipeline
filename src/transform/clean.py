"""One clean_* function per raw file (the 9 milestones of the cleaning roadmap).

Rules for every function:
  * input  = the raw DataFrame produced by the extract stage
  * output = a NEW cleaned DataFrame (the input is never modified)
  * rows that are dropped because they are invalid go to `rejects`
  * nothing is read from disk here (reading is Sara's job, saving is the pipeline's)
"""
import logging

import numpy as np
import pandas as pd

from .config import BRAZIL_LAT, BRAZIL_LNG, EXTRA_TRANSLATIONS
from .helpers import fix_zip, normalize_city, record_rejects, to_datetime

log = logging.getLogger(__name__)

PHYSICAL_COLS = ["product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]
COUNT_COLS = ["product_name_length", "product_description_length", "product_photos_qty"]


# ----------------------------------------------------------------- Milestone 1
def clean_customers(df, rejects=None):
    out = df.copy()
    for col in ("customer_id", "customer_unique_id"):
        out[col] = out[col].str.strip()
    out["customer_city"] = normalize_city(out["customer_city"])
    out["customer_state"] = out["customer_state"].str.strip().str.upper()
    out["customer_zip_code_prefix"] = fix_zip(out["customer_zip_code_prefix"])
    before = len(out)
    out = out.drop_duplicates(subset="customer_id")
    log.info("[customers] %d rows in, %d duplicate customer_id removed", before, before - len(out))
    return out.reset_index(drop=True)


# ----------------------------------------------------------------- Milestone 2
def clean_sellers(df, rejects=None):
    out = df.copy()
    out["seller_id"] = out["seller_id"].str.strip()
    out["seller_city"] = normalize_city(out["seller_city"])
    out["seller_state"] = out["seller_state"].str.strip().str.upper()
    out["seller_zip_code_prefix"] = fix_zip(out["seller_zip_code_prefix"])
    before = len(out)
    out = out.drop_duplicates(subset="seller_id")
    log.info("[sellers] %d rows in, %d duplicate seller_id removed", before, before - len(out))
    return out.reset_index(drop=True)


# ----------------------------------------------------------------- Milestone 3
def _top_value_per_zip(df, column):
    """Most frequent value of `column` for every zip (ties -> alphabetical)."""
    key = "geolocation_zip_code_prefix"
    counts = df.groupby([key, column]).size().reset_index(name="n")
    counts = counts.sort_values([key, "n", column], ascending=[True, False, True])
    return counts.drop_duplicates(key).set_index(key)[column]


def clean_geolocation(df, rejects=None):
    """Return ONE row per zip prefix (median coordinates, most common city/state)."""
    key = "geolocation_zip_code_prefix"
    before = len(df)
    out = df.drop_duplicates().copy()                       # step 1: exact duplicates
    log.info("[geolocation] %d exact duplicate rows removed", before - len(out))

    out[key] = fix_zip(out[key])
    out["geolocation_city"] = normalize_city(out["geolocation_city"])
    out["geolocation_state"] = out["geolocation_state"].str.strip().str.upper()

    inside = (out["geolocation_lat"].between(*BRAZIL_LAT)
              & out["geolocation_lng"].between(*BRAZIL_LNG))
    record_rejects(rejects, "geolocation", out[~inside], "coordinates outside Brazil")
    out = out[inside]

    grouped = out.groupby(key).agg(geolocation_lat=("geolocation_lat", "median"),
                                   geolocation_lng=("geolocation_lng", "median"))
    grouped["geolocation_city"] = _top_value_per_zip(out, "geolocation_city")
    grouped["geolocation_state"] = _top_value_per_zip(out, "geolocation_state")
    grouped = grouped.reset_index()
    log.info("[geolocation] %d rows -> %d zip prefixes", len(out), len(grouped))
    return grouped


# ----------------------------------------------------------------- Milestone 4
def clean_category_translation(translation, products):
    """Trim the translation table and add the categories it is missing."""
    out = translation.copy()
    for col in out.columns:
        out[col] = out[col].str.strip()
    out = out.drop_duplicates(subset="product_category_name")

    used = set(products["product_category_name"].dropna().str.strip())
    missing = sorted(used - set(out["product_category_name"]))
    extra = []
    for category in missing:
        english = EXTRA_TRANSLATIONS.get(category)
        if english is None:
            english = category
            log.warning("[translation] no English name known for '%s', using it as-is", category)
        extra.append({"product_category_name": category,
                      "product_category_name_english": english})
    extra.append({"product_category_name": "unknown",
                  "product_category_name_english": "unknown"})
    out = pd.concat([out, pd.DataFrame(extra)], ignore_index=True)
    out = out.drop_duplicates(subset="product_category_name")
    log.info("[translation] %d categories added (%s)", len(missing), ", ".join(missing))
    return out.reset_index(drop=True)


# ----------------------------------------------------------------- Milestone 5
def clean_products(df, translation, rejects=None):
    out = df.rename(columns={"product_name_lenght": "product_name_length",
                             "product_description_lenght": "product_description_length"})
    out = out.copy()
    out["product_id"] = out["product_id"].str.strip()
    out["product_category_name"] = out["product_category_name"].str.strip()
    out["product_category_name"] = out["product_category_name"].replace("", np.nan)
    out["product_category_name"] = out["product_category_name"].fillna("unknown")

    # 0 grams / 0 cm are impossible values -> treat them as missing
    for col in PHYSICAL_COLS:
        out[col] = out[col].where(out[col] > 0)

    # counts: fill with the overall median (rounded, they are counts)
    for col in COUNT_COLS:
        out[col] = out[col].fillna(out[col].median()).round().astype("Int64")

    # physical size: category median first, then overall median
    for col in PHYSICAL_COLS:
        by_category = out.groupby("product_category_name")[col].transform("median")
        filled = out[col].fillna(by_category)
        out[col] = filled.fillna(out[col].median())

    english = translation.set_index("product_category_name")["product_category_name_english"]
    out["product_category_name_english"] = (out["product_category_name"].map(english)
                                            .fillna("unknown").astype("str"))
    before = len(out)
    out = out.drop_duplicates(subset="product_id")
    log.info("[products] %d rows in, %d duplicate product_id removed", before, before - len(out))
    return out.reset_index(drop=True)


# ----------------------------------------------------------------- Milestone 6
DATE_COLS_ORDERS = ["order_purchase_timestamp", "order_approved_at",
                    "order_delivered_carrier_date", "order_delivered_customer_date",
                    "order_estimated_delivery_date"]


def clean_orders(df, rejects=None):
    out = df.copy()
    out["order_id"] = out["order_id"].str.strip()
    out["customer_id"] = out["customer_id"].str.strip()
    out["order_status"] = out["order_status"].str.strip().str.lower()
    for col in DATE_COLS_ORDERS:
        out[col] = to_datetime(out[col], f"orders.{col}")      # missing stays NaT

    purchase = out["order_purchase_timestamp"]
    approved = out["order_approved_at"]
    carrier = out["order_delivered_carrier_date"]
    customer = out["order_delivered_customer_date"]
    out["has_timestamp_anomaly"] = (
        (approved < purchase) | (carrier < approved)
        | (customer < carrier) | (customer < purchase)
        | ((out["order_status"] == "delivered") & customer.isna())
    )
    log.info("[orders] %d orders flagged with a timestamp anomaly (kept, not changed)",
             int(out["has_timestamp_anomaly"].sum()))
    out = out.drop_duplicates(subset="order_id")
    return out.reset_index(drop=True)


# ----------------------------------------------------------------- Milestone 7
def clean_order_items(df, orders, products, sellers, rejects=None):
    out = df.copy()
    for col in ("order_id", "product_id", "seller_id"):
        out[col] = out[col].str.strip()
    out["shipping_limit_date"] = to_datetime(out["shipping_limit_date"],
                                             "order_items.shipping_limit_date")

    negative = (out["price"] < 0) | (out["freight_value"] < 0)
    record_rejects(rejects, "order_items", out[negative], "negative price or freight")
    out = out[~negative]

    orphan = (~out["order_id"].isin(orders["order_id"])
              | ~out["product_id"].isin(products["product_id"])
              | ~out["seller_id"].isin(sellers["seller_id"]))
    record_rejects(rejects, "order_items", out[orphan], "order/product/seller not in master table")
    out = out[~orphan]

    before = len(out)
    out = out.drop_duplicates(subset=["order_id", "order_item_id"])
    log.info("[order_items] %d duplicate (order_id, order_item_id) removed", before - len(out))

    q1, q3 = out["price"].quantile([0.25, 0.75])
    outliers = int((out["price"] > q3 + 3 * (q3 - q1)).sum())
    log.info("[order_items] %d zero-freight rows kept, %d high-price outliers "
             "(IQR rule) kept - inspect only",
             int((out["freight_value"] == 0).sum()), outliers)
    return out.reset_index(drop=True)


# ----------------------------------------------------------------- Milestone 8
def clean_payments(df, orders=None, rejects=None):
    out = df.copy()
    out["order_id"] = out["order_id"].str.strip()
    out["payment_type"] = out["payment_type"].str.strip().str.lower()
    undefined = int((out["payment_type"] == "not_defined").sum())
    out["payment_type"] = out["payment_type"].replace("not_defined", "unknown")
    log.info("[payments] %d 'not_defined' rows renamed to 'unknown' (kept)", undefined)

    if orders is not None:
        zero = out[out["payment_value"] == 0].merge(
            orders[["order_id", "order_status"]], on="order_id", how="left")
        log.info("[payments] zero-value payments by order status: %s",
                 zero["order_status"].value_counts().to_dict())
    out = out.drop_duplicates(subset=["order_id", "payment_sequential"])
    return out.reset_index(drop=True)


def aggregate_payments(payments):
    """One row per order (split payments are summed). Used for revenue checks."""
    ordered = payments.sort_values(["order_id", "payment_value"], ascending=[True, False])
    main_type = ordered.drop_duplicates("order_id").set_index("order_id")["payment_type"]
    agg = payments.groupby("order_id").agg(
        total_payment_value=("payment_value", "sum"),
        payment_count=("payment_sequential", "count"),
        max_installments=("payment_installments", "max"))
    agg["main_payment_type"] = main_type
    return agg.reset_index()


# ----------------------------------------------------------------- Milestone 9
def clean_reviews(df, rejects=None):
    out = df.copy()
    for col in ("review_id", "order_id"):
        out[col] = out[col].str.strip()
    out["review_creation_date"] = to_datetime(out["review_creation_date"], "reviews.creation")
    out["review_answer_timestamp"] = to_datetime(out["review_answer_timestamp"], "reviews.answer")

    for col in ("review_comment_title", "review_comment_message"):
        text = out[col].str.replace(r"[\r\n]+", " ", regex=True)
        text = text.str.replace(r"\s+", " ", regex=True).str.strip()
        text = text.replace("", np.nan)
        out["has_" + col.replace("review_", "")] = text.notna()
        out[col] = text.fillna("No comment")

    out = out.sort_values("review_answer_timestamp")
    before = len(out)
    out = out.drop_duplicates(subset=["review_id", "order_id"], keep="last")
    log.info("[reviews] %d duplicate (review_id, order_id) removed", before - len(out))
    return out.reset_index(drop=True)


def latest_review_per_order(reviews):
    """1 review per order (the most recent one) for order-level analysis."""
    ordered = reviews.sort_values(["review_answer_timestamp", "review_creation_date"])
    return ordered.drop_duplicates("order_id", keep="last").reset_index(drop=True)
