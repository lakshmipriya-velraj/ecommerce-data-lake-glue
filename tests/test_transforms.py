from datetime import datetime

import pytest

from src.transforms import (
    build_fact_order_items,
    build_fact_orders,
    clean_products,
    latest_review_per_order,
)


def test_clean_products_renames_and_labels_unknown(spark):
    translation = spark.createDataFrame(
        [("beleza_saude", "health_beauty")],
        "product_category_name string, product_category_name_english string",
    )
    products = spark.createDataFrame(
        [("p1", "beleza_saude", 40), ("p2", None, None), ("p3", "pc_gamer", 10)],
        "product_id string, product_category_name string, product_name_lenght int",
    )
    result = clean_products(products, translation)
    categories = {r["product_id"]: r["product_category_name_english"] for r in result.collect()}
    assert categories == {"p1": "health_beauty", "p2": "unknown", "p3": "pc_gamer"}
    assert "product_name_length" in result.columns
    assert "product_name_lenght" not in result.columns


def test_latest_review_per_order_keeps_most_recent(spark):
    reviews = spark.createDataFrame(
        [
            ("r1", "o1", 5, datetime(2018, 1, 1)),
            ("r2", "o1", 3, datetime(2018, 1, 5)),
            ("r3", "o2", 4, datetime(2018, 1, 2)),
        ],
        "review_id string, order_id string, review_score int, review_answer_timestamp timestamp",
    )
    result = latest_review_per_order(reviews)
    kept = {r["order_id"]: r["review_id"] for r in result.collect()}
    assert kept == {"o1": "r2", "o2": "r3"}


def _sample_frames(spark):
    orders = spark.createDataFrame(
        [
            ("o1", "c1", "delivered", datetime(2018, 1, 10, 10), datetime(2018, 1, 20, 10), datetime(2018, 1, 15)),
            ("o2", "c2", "shipped", datetime(2018, 2, 1, 10), None, datetime(2018, 2, 10)),
        ],
        "order_id string, customer_id string, order_status string, "
        "order_purchase_timestamp timestamp, order_delivered_customer_date timestamp, "
        "order_estimated_delivery_date timestamp",
    )
    customers = spark.createDataFrame(
        [("c1", "u1", "sao paulo", "SP"), ("c2", "u2", "rio de janeiro", "RJ")],
        "customer_id string, customer_unique_id string, customer_city string, customer_state string",
    )
    items = spark.createDataFrame(
        [("o1", 1, "p1", "s1", 10.0, 1.0), ("o1", 2, "p1", "s1", 20.0, 2.0), ("o2", 1, "p1", "s1", 5.0, 1.0)],
        "order_id string, order_item_id int, product_id string, seller_id string, "
        "price double, freight_value double",
    )
    payments = spark.createDataFrame(
        [("o1", 1, "credit_card", 2, 20.0), ("o1", 2, "voucher", 1, 13.0), ("o2", 1, "boleto", 1, 6.0)],
        "order_id string, payment_sequential int, payment_type string, "
        "payment_installments int, payment_value double",
    )
    reviews = spark.createDataFrame([("o1", 5)], "order_id string, review_score int")
    return orders, customers, items, payments, reviews


def test_fact_orders_has_one_row_per_order_and_no_fan_out(spark):
    orders, customers, items, payments, reviews = _sample_frames(spark)
    result = build_fact_orders(orders, customers, items, payments, reviews)
    assert result.count() == 2
    rows = {r["order_id"]: r for r in result.collect()}
    o1 = rows["o1"]
    assert o1["items_count"] == 2
    assert o1["items_revenue"] == pytest.approx(30.0)  # not doubled by 2 payments
    assert o1["freight_total"] == pytest.approx(3.0)
    assert o1["payment_total"] == pytest.approx(33.0)
    assert o1["payment_count"] == 2
    assert o1["primary_payment_type"] == "credit_card"
    assert o1["review_score"] == 5
    assert (o1["order_year"], o1["order_month"]) == (2018, 1)


def test_fact_orders_delivery_metrics(spark):
    orders, customers, items, payments, reviews = _sample_frames(spark)
    rows = {r["order_id"]: r for r in build_fact_orders(orders, customers, items, payments, reviews).collect()}
    assert rows["o1"]["delivery_days"] == 10
    assert rows["o1"]["is_late"] is True
    assert rows["o2"]["delivery_days"] is None
    assert rows["o2"]["is_late"] is None
    assert rows["o2"]["review_score"] is None


def test_fact_order_items_keeps_rows_and_revenue(spark):
    orders, customers, items, _, _ = _sample_frames(spark)
    products = spark.createDataFrame(
        [("p1", "health_beauty")], "product_id string, product_category_name_english string"
    )
    sellers = spark.createDataFrame(
        [("s1", 1000, "sao paulo", "SP")],
        "seller_id string, seller_zip_code_prefix int, seller_city string, seller_state string",
    )
    result = build_fact_order_items(items, orders, customers, products, sellers)
    assert result.count() == 3
    total_price = sum(r["price"] for r in result.collect())
    assert total_price == pytest.approx(35.0)
    first = result.filter("order_id = 'o1' AND order_item_id = 1").first()
    assert first["item_total"] == pytest.approx(11.0)
    assert first["product_category_name_english"] == "health_beauty"