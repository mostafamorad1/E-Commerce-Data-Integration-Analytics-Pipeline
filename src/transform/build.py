"""Build the 5 star-schema tables from the cleaned tables.

Surrogate keys (customer_key, product_key, seller_key, sales_key) are NOT created
here: PostgreSQL generates them (serial/identity) and the Load stage swaps the
natural keys (customer_unique_id, product_id, seller_id) for them.
`date_key` is a natural key (YYYYMMDD), so it is created here.
"""
import logging

import pandas as pd

log = logging.getLogger(__name__)

DIM_CUSTOMER_COLS = ["customer_unique_id", "customer_city", "customer_state",
                     "customer_zip_code_prefix", "lat", "lng"]
DIM_SELLER_COLS = ["seller_id", "seller_city", "seller_state",
                   "seller_zip_code_prefix", "lat", "lng"]
DIM_PRODUCT_COLS = ["product_id", "product_category_name", "product_category_name_english",
                    "product_name_length", "product_description_length", "product_photos_qty",
                    "product_weight_g", "product_length_cm", "product_height_cm",
                    "product_width_cm"]
DIM_DATE_COLS = ["date_key", "full_date", "day", "month", "month_name", "quarter",
                 "year", "day_of_week", "is_weekend"]
FACT_COLS = ["order_id", "order_item_id", "customer_unique_id", "product_id", "seller_id",
             "date_key", "order_status", "price", "freight_value", "total_item_value",
             "delivery_days"]


def _geo_lookup(geo):
    return (geo[["geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"]]
            .rename(columns={"geolocation_zip_code_prefix": "zip",
                             "geolocation_lat": "lat", "geolocation_lng": "lng"}))


def build_dim_customer(customers, orders, geo):
    """One row per REAL customer (customer_unique_id), using their latest order's address."""
    last_order = orders[["customer_id", "order_purchase_timestamp"]]
    merged = customers.merge(last_order, on="customer_id", how="left")
    merged = merged.sort_values(["customer_unique_id", "order_purchase_timestamp", "customer_id"],
                                na_position="first")
    latest = merged.drop_duplicates("customer_unique_id", keep="last")
    dim = latest.merge(_geo_lookup(geo), left_on="customer_zip_code_prefix",
                       right_on="zip", how="left")
    log.info("[dim_customer] %d customers, %d without coordinates",
             len(dim), int(dim["lat"].isna().sum()))
    return dim[DIM_CUSTOMER_COLS].reset_index(drop=True)


def build_dim_seller(sellers, geo):
    dim = sellers.merge(_geo_lookup(geo), left_on="seller_zip_code_prefix",
                        right_on="zip", how="left")
    log.info("[dim_seller] %d sellers, %d without coordinates",
             len(dim), int(dim["lat"].isna().sum()))
    return dim[DIM_SELLER_COLS].reset_index(drop=True)


def build_dim_product(products):
    return products[DIM_PRODUCT_COLS].reset_index(drop=True)


def build_dim_date(orders):
    """Every calendar day from the first to the last purchase (no gaps)."""
    purchase = orders["order_purchase_timestamp"]
    days = pd.date_range(purchase.min().normalize(), purchase.max().normalize(), freq="D")
    dim = pd.DataFrame({"full_date": days})
    dim["date_key"] = dim["full_date"].dt.strftime("%Y%m%d").astype("int64")
    dim["day"] = dim["full_date"].dt.day
    dim["month"] = dim["full_date"].dt.month
    dim["month_name"] = dim["full_date"].dt.month_name()
    dim["quarter"] = dim["full_date"].dt.quarter
    dim["year"] = dim["full_date"].dt.year
    dim["day_of_week"] = dim["full_date"].dt.day_name()
    dim["is_weekend"] = dim["full_date"].dt.dayofweek >= 5
    return dim[DIM_DATE_COLS]


def build_fact_sales(items, orders, customers):
    """Grain: one row per order item (order_id + order_item_id)."""
    order_cols = ["order_id", "customer_id", "order_status",
                  "order_purchase_timestamp", "order_delivered_customer_date"]
    fact = items.merge(orders[order_cols], on="order_id", how="inner")
    fact = fact.merge(customers[["customer_id", "customer_unique_id"]],
                      on="customer_id", how="inner")

    fact["date_key"] = fact["order_purchase_timestamp"].dt.strftime("%Y%m%d").astype("int64")
    fact["total_item_value"] = (fact["price"] + fact["freight_value"]).round(2)

    delivered = ((fact["order_status"] == "delivered")
                 & fact["order_delivered_customer_date"].notna())
    days = (fact["order_delivered_customer_date"] - fact["order_purchase_timestamp"]).dt.days
    fact["delivery_days"] = days.where(delivered & (days >= 0)).astype("Int64")

    log.info("[fact_sales] %d rows (items in: %d)", len(fact), len(items))
    return fact[FACT_COLS].reset_index(drop=True)
