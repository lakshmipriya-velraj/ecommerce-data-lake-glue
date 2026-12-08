from pyspark.sql import DataFrame, Window, functions as F

EXTRA_TRANSLATIONS = [
    ("pc_gamer", "pc_gamer"),
    ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_food_preparers"),
]


def clean_products(products: DataFrame, translation: DataFrame) -> DataFrame:
    """Fix source typos, add English category, label missing categories unknown."""
    extra = translation.sparkSession.createDataFrame(
        EXTRA_TRANSLATIONS, ["product_category_name", "product_category_name_english"]
    )
    full_translation = translation.unionByName(extra)
    return (
        products.withColumnRenamed("product_name_lenght", "product_name_length")
        .withColumnRenamed("product_description_lenght", "product_description_length")
        .join(full_translation, "product_category_name", "left")
        .withColumn(
            "product_category_name_english",
            F.coalesce(F.col("product_category_name_english"), F.lit("unknown")),
        )
    )


def latest_review_per_order(reviews: DataFrame) -> DataFrame:
    """Keep one review per order: the most recently answered."""
    latest_first = Window.partitionBy("order_id").orderBy(
        F.col("review_answer_timestamp").desc(), F.col("review_id")
    )
    return (
        reviews.withColumn("rn", F.row_number().over(latest_first))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )


def add_order_period(orders: DataFrame) -> DataFrame:
    return orders.withColumn(
        "order_year", F.year("order_purchase_timestamp")
    ).withColumn("order_month", F.month("order_purchase_timestamp"))


def build_fact_orders(orders, customers, items, payments, reviews) -> DataFrame:
    """One row per order. Many-rows-per-order tables are summarized BEFORE joining."""
    items_agg = items.groupBy("order_id").agg(
        F.count("*").alias("items_count"),
        F.round(F.sum("price"), 2).alias("items_revenue"),
        F.round(F.sum("freight_value"), 2).alias("freight_total"),
    )
    payments_agg = payments.groupBy("order_id").agg(
        F.round(F.sum("payment_value"), 2).alias("payment_total"),
        F.count("*").alias("payment_count"),
        F.max("payment_installments").alias("max_installments"),
        F.min_by("payment_type", "payment_sequential").alias("primary_payment_type"),
    )
    customers_slim = customers.select(
        "customer_id", "customer_unique_id", "customer_city", "customer_state"
    )
    return (
        add_order_period(orders)
        .join(customers_slim, "customer_id", "left")
        .join(items_agg, "order_id", "left")
        .join(payments_agg, "order_id", "left")
        .join(reviews.select("order_id", "review_score"), "order_id", "left")
        .withColumn(
            "delivery_days",
            F.datediff("order_delivered_customer_date", "order_purchase_timestamp"),
        )
        .withColumn(
            "is_late",
            F.when(
                F.col("order_delivered_customer_date").isNotNull(),
                F.col("order_delivered_customer_date")
                > F.col("order_estimated_delivery_date"),
            ),
        )
    )


def build_fact_order_items(items, orders, customers, products, sellers) -> DataFrame:
    """One row per order item."""
    customers_slim = customers.select(
        "customer_id", "customer_unique_id", "customer_city", "customer_state"
    )
    orders_slim = add_order_period(orders).select(
        "order_id", "customer_id", "order_status",
        "order_purchase_timestamp", "order_year", "order_month",
    )
    return (
        items.join(orders_slim, "order_id")
        .join(customers_slim, "customer_id")
        .join(products.select("product_id", "product_category_name_english"), "product_id", "left")
        .join(sellers, "seller_id", "left")
        .withColumn("item_total", F.round(F.col("price") + F.col("freight_value"), 2))
    )