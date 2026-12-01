"""Settings and the source registry for the extract stage.

Paths come from environment variables so that Airflow / Docker can change
them without touching the code (NFR: no hard-coded paths or secrets).
"""
import os
from pathlib import Path

RAW_DIR = Path(os.getenv("RAW_DIR", "data/raw"))
STAGING_DIR = Path(os.getenv("STAGING_DIR", "data/staging"))
SAMPLE_DIR = Path(os.getenv("SAMPLE_DIR", "data/sample"))
CACHE_DIR = Path(os.getenv("CACHE_DIR", "data/cache"))
FALLBACK_DIR = Path(os.getenv("FALLBACK_DIR", "data/fallback"))

# Registry: short name -> file name, expected columns, numeric columns.
# Every column NOT listed under "numeric" is read as text on purpose:
#  - ids and zip codes must stay text (keep leading zeros, e.g. "01037")
#  - dates stay text here; converting them is the Transform stage's job
SOURCES = {
    "customers": {
        "file": "olist_customers_dataset.csv",
        "columns": ["customer_id", "customer_unique_id",
                    "customer_zip_code_prefix", "customer_city", "customer_state"],
        "numeric": {},
    },
    "sellers": {
        "file": "olist_sellers_dataset.csv",
        "columns": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
        "numeric": {},
    },
    "geolocation": {
        "file": "olist_geolocation_dataset.csv",
        "columns": ["geolocation_zip_code_prefix", "geolocation_lat",
                    "geolocation_lng", "geolocation_city", "geolocation_state"],
        "numeric": {"geolocation_lat": "float64", "geolocation_lng": "float64"},
    },
    "category_translation": {
        "file": "product_category_name_translation.csv",
        "columns": ["product_category_name", "product_category_name_english"],
        "numeric": {},
    },
    "products": {
        "file": "olist_products_dataset.csv",
        # NOTE: the raw file has the typos "lenght" - cleaning renames them.
        "columns": ["product_id", "product_category_name", "product_name_lenght",
                    "product_description_lenght", "product_photos_qty",
                    "product_weight_g", "product_length_cm",
                    "product_height_cm", "product_width_cm"],
        "numeric": {c: "float64" for c in [
            "product_name_lenght", "product_description_lenght", "product_photos_qty",
            "product_weight_g", "product_length_cm", "product_height_cm",
            "product_width_cm"]},
    },
    "orders": {
        "file": "olist_orders_dataset.csv",
        "columns": ["order_id", "customer_id", "order_status",
                    "order_purchase_timestamp", "order_approved_at",
                    "order_delivered_carrier_date", "order_delivered_customer_date",
                    "order_estimated_delivery_date"],
        "numeric": {},
    },
    "order_items": {
        "file": "olist_order_items_dataset.csv",
        "columns": ["order_id", "order_item_id", "product_id", "seller_id",
                    "shipping_limit_date", "price", "freight_value"],
        "numeric": {"order_item_id": "int64", "price": "float64",
                    "freight_value": "float64"},
    },
    "payments": {
        "file": "olist_order_payments_dataset.csv",
        "columns": ["order_id", "payment_sequential", "payment_type",
                    "payment_installments", "payment_value"],
        "numeric": {"payment_sequential": "int64", "payment_installments": "int64",
                    "payment_value": "float64"},
    },
    "reviews": {
        "file": "olist_order_reviews_dataset.csv",
        "columns": ["review_id", "order_id", "review_score", "review_comment_title",
                    "review_comment_message", "review_creation_date",
                    "review_answer_timestamp"],
        "numeric": {"review_score": "int64"},
    },
}
