"""Unit tests for the validate / transform / quality stages (tiny hand-made tables)."""
import pandas as pd
import pytest

from src.quality import QualityError, run_quality_checks
from src.quality.checks import raise_if_failed
from src.transform import (ValidationError, aggregate_payments, build_dim_date,
                           build_fact_sales, clean_geolocation, clean_orders,
                           clean_products, clean_reviews, latest_review_per_order,
                           validate_raw)
from src.transform.helpers import normalize_city_value


@pytest.mark.parametrize("raw, expected", [
    ("São Paulo", "sao paulo"),
    ("  sao   paulo ", "sao paulo"),
    ("lages - sc", "lages"),
    ("andira-pr", "andira"),
    ("mogi-guacu", "mogi-guacu"),
    ("auriflama/sp", "auriflama"),
    ("santa barbara d´oeste", "santa barbara d'oeste"),
    ("04482255", "unknown"),
    ("sbc/sp", "sao bernardo do campo"),
])
def test_normalize_city(raw, expected):
    assert normalize_city_value(raw) == expected


def test_geolocation_one_row_per_zip_and_outliers_rejected():
    geo = pd.DataFrame({
        "geolocation_zip_code_prefix": ["01037", "01037", "01037", "02000", "03000"],
        "geolocation_lat": [-23.5, -23.7, -23.7, -23.0, 40.0],
        "geolocation_lng": [-46.6, -46.8, -46.8, -43.0, -8.0],
        "geolocation_city": ["são paulo", "sao paulo", "sao paulo", "rio", "lisboa"],
        "geolocation_state": ["SP", "SP", "SP", "RJ", "RJ"],
    })
    rejects = {}
    out = clean_geolocation(geo, rejects)
    assert out["geolocation_zip_code_prefix"].is_unique
    assert len(out) == 2                       # the 03000 row is outside Brazil
    assert len(rejects["geolocation"]) == 1
    row = out[out["geolocation_zip_code_prefix"] == "01037"].iloc[0]
    assert row["geolocation_city"] == "sao paulo"


def test_products_typos_fixed_and_missing_values_filled():
    products = pd.DataFrame({
        "product_id": ["a", "b", "c"],
        "product_category_name": ["toys", "toys", None],
        "product_name_lenght": [10.0, 30.0, None],
        "product_description_lenght": [100.0, 300.0, None],
        "product_photos_qty": [1.0, 3.0, None],
        "product_weight_g": [100.0, 0.0, 500.0],
        "product_length_cm": [10.0, 20.0, 5.0],
        "product_height_cm": [10.0, 20.0, 5.0],
        "product_width_cm": [10.0, 20.0, 5.0],
    })
    translation = pd.DataFrame({"product_category_name": ["toys", "unknown"],
                                "product_category_name_english": ["toys", "unknown"]})
    out = clean_products(products, translation)
    assert "product_name_length" in out.columns
    assert "product_name_lenght" not in out.columns
    assert out.isna().sum().sum() == 0
    assert out.loc[1, "product_weight_g"] == 100.0       # 0 g replaced by category median
    assert out.loc[2, "product_category_name"] == "unknown"


def test_orders_dates_and_anomaly_flag():
    orders = pd.DataFrame({
        "order_id": ["1", "2"], "customer_id": ["c1", "c2"],
        "order_status": [" Delivered ", "canceled"],
        "order_purchase_timestamp": ["2018-01-01 10:00:00", "2018-01-02 10:00:00"],
        "order_approved_at": ["2018-01-01 11:00:00", None],
        "order_delivered_carrier_date": ["2018-01-01 09:00:00", None],   # before approval
        "order_delivered_customer_date": ["2018-01-05 10:00:00", None],
        "order_estimated_delivery_date": ["2018-01-10", "2018-01-12"],
    })
    out = clean_orders(orders)
    assert str(out["order_purchase_timestamp"].dtype).startswith("datetime64")
    assert out["order_approved_at"].isna().sum() == 1     # missing stays NaT
    assert out.loc[0, "order_status"] == "delivered"
    flags = out["has_timestamp_anomaly"].tolist()
    assert flags == [True, False]


def test_payments_are_summed_per_order():
    payments = pd.DataFrame({
        "order_id": ["1", "1", "2"], "payment_sequential": [1, 2, 1],
        "payment_type": ["credit_card", "voucher", "boleto"],
        "payment_installments": [3, 1, 1], "payment_value": [80.0, 20.0, 50.0]})
    out = aggregate_payments(payments).set_index("order_id")
    assert out.loc["1", "total_payment_value"] == 100.0
    assert out.loc["1", "main_payment_type"] == "credit_card"


def test_reviews_text_cleaned_and_latest_review_per_order():
    reviews = pd.DataFrame({
        "review_id": ["r1", "r2"], "order_id": ["o1", "o1"], "review_score": [1, 5],
        "review_comment_title": [None, "great"],
        "review_comment_message": ["bad\r\nproduct  ", None],
        "review_creation_date": ["2018-01-01 00:00:00", "2018-01-03 00:00:00"],
        "review_answer_timestamp": ["2018-01-02 10:00:00", "2018-01-04 10:00:00"]})
    clean = clean_reviews(reviews)
    assert clean.loc[clean["review_id"] == "r1", "review_comment_message"].iloc[0] == "bad product"
    assert clean.loc[clean["review_id"] == "r2", "review_comment_message"].iloc[0] == "No comment"
    assert latest_review_per_order(clean).loc[0, "review_id"] == "r2"


def _orders_items_customers():
    orders = pd.DataFrame({
        "order_id": ["o1"], "customer_id": ["c1"], "order_status": ["delivered"],
        "order_purchase_timestamp": pd.to_datetime(["2018-03-01 10:00:00"]),
        "order_delivered_customer_date": pd.to_datetime(["2018-03-06 10:00:00"])})
    items = pd.DataFrame({"order_id": ["o1", "o1"], "order_item_id": [1, 2],
                          "product_id": ["p1", "p2"], "seller_id": ["s1", "s1"],
                          "price": [10.0, 20.0], "freight_value": [1.5, 2.5]})
    customers = pd.DataFrame({"customer_id": ["c1"], "customer_unique_id": ["u1"]})
    return orders, items, customers


def test_fact_sales_grain_and_measures():
    orders, items, customers = _orders_items_customers()
    fact = build_fact_sales(items, orders, customers)
    assert len(fact) == 2 and not fact.duplicated(["order_id", "order_item_id"]).any()
    assert fact["total_item_value"].tolist() == [11.5, 22.5]
    assert fact["delivery_days"].tolist() == [5, 5]
    assert fact["date_key"].tolist() == [20180301, 20180301]


def test_dim_date_has_no_gaps():
    orders = pd.DataFrame({"order_purchase_timestamp":
                           pd.to_datetime(["2018-03-01 10:00", "2018-03-05 09:00"])})
    dim = build_dim_date(orders)
    assert dim["date_key"].tolist() == [20180301, 20180302, 20180303, 20180304, 20180305]


def test_validate_raw_fails_on_missing_column():
    bad = pd.DataFrame({"customer_id": ["a"], "customer_unique_id": ["b"]})
    with pytest.raises(ValidationError):
        validate_raw(bad, "customers")


def _star():
    orders, items, customers = _orders_items_customers()
    return {
        "fact_sales": build_fact_sales(items, orders, customers),
        "dim_customer": pd.DataFrame({"customer_unique_id": ["u1"]}),
        "dim_product": pd.DataFrame({"product_id": ["p1", "p2"]}),
        "dim_seller": pd.DataFrame({"seller_id": ["s1"]}),
        "dim_date": pd.DataFrame({"date_key": [20180301]}),
    }


def test_quality_passes_on_good_data():
    report = run_quality_checks(_star(), clean_items_rows=2)
    assert report["overall_passed"]
    raise_if_failed(report)


def test_quality_detects_orphan_foreign_key_and_duplicate_key():
    star = _star()
    star["dim_product"] = pd.DataFrame({"product_id": ["p1"]})          # p2 is missing
    star["dim_seller"] = pd.DataFrame({"seller_id": ["s1", "s1"]})      # duplicate key
    report = run_quality_checks(star, clean_items_rows=2)
    assert not report["overall_passed"]
    with pytest.raises(QualityError):
        raise_if_failed(report)
