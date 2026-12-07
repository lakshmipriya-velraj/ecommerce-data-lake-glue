from pathlib import Path
from pyspark.sql import SparkSession, functions as F

CLEAN = Path("data/clean").resolve()
CURATED = Path("data/curated").resolve()

spark = SparkSession.builder.master("local[*]").appName("curated_zone").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def read_clean(name):
    return spark.read.parquet(str(CLEAN / name))


orders = (
    read_clean("orders")
    .withColumn("order_year", F.year("order_purchase_timestamp"))
    .withColumn("order_month", F.month("order_purchase_timestamp"))
)
customers = read_clean("customers").select(
    "customer_id", "customer_unique_id", "customer_city", "customer_state"
)
items = read_clean("order_items")
payments = read_clean("order_payments")
reviews = read_clean("order_reviews").select("order_id", "review_score")
products = read_clean("products").select("product_id", "product_category_name_english")
sellers = read_clean("sellers")

# Summarize many-rows-per-order tables BEFORE joining, to avoid fan-out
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

fact_orders = (
    orders.join(customers, "customer_id", "left")
    .join(items_agg, "order_id", "left")
    .join(payments_agg, "order_id", "left")
    .join(reviews, "order_id", "left")
    .withColumn(
        "delivery_days",
        F.datediff("order_delivered_customer_date", "order_purchase_timestamp"),
    )
    .withColumn(
        "is_late",
        F.when(
            F.col("order_delivered_customer_date").isNotNull(),
            F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date"),
        ),
    )
)

fact_order_items = (
    items.join(
        orders.select(
            "order_id", "customer_id", "order_status",
            "order_purchase_timestamp", "order_year", "order_month",
        ),
        "order_id",
    )
    .join(customers, "customer_id")
    .join(products, "product_id", "left")
    .join(sellers, "seller_id", "left")
    .withColumn("item_total", F.round(F.col("price") + F.col("freight_value"), 2))
)

# Checks: joins must not add or lose rows or change revenue
assert fact_orders.count() == orders.count(), "fact_orders row count changed"
assert fact_order_items.count() == items.count(), "fact_order_items row count changed"
src_revenue = items.agg(F.round(F.sum("price"), 2)).first()[0]
fact_revenue = fact_order_items.agg(F.round(F.sum("price"), 2)).first()[0]
assert src_revenue == fact_revenue, f"revenue mismatch: {src_revenue} vs {fact_revenue}"
print("Checks passed: row counts and item revenue match the clean zone.")

for name, df in {"fact_orders": fact_orders, "fact_order_items": fact_order_items}.items():
    target = str(CURATED / name)
    (
        df.repartition("order_year", "order_month")
        .write.mode("overwrite")
        .partitionBy("order_year", "order_month")
        .parquet(target)
    )
    print(f"{name}: {spark.read.parquet(target).count():,} rows written to {target}")

spark.stop()