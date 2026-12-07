from pathlib import Path
from pyspark.sql import SparkSession, functions as F

RAW = Path("data/raw").resolve()

spark = SparkSession.builder.master("local[*]").appName("profile").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def read(filename):
    return (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(str(RAW / filename))
    )


orders = read("olist_orders_dataset.csv")
items = read("olist_order_items_dataset.csv")
payments = read("olist_order_payments_dataset.csv")
reviews = read("olist_order_reviews_dataset.csv")
products = read("olist_products_dataset.csv")
translation = read("product_category_name_translation.csv")
customers = read("olist_customers_dataset.csv")


def null_counts(df, name):
    print(f"\n--- null counts: {name} ---")
    df.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
    ).show(truncate=False, vertical=True)


def dup_check(df, key_cols, name):
    total = df.count()
    distinct = df.select(*key_cols).distinct().count()
    print(f"{name}: {total:,} rows, {distinct:,} distinct on {key_cols}")


print("\n=== 1. Null counts ===")
for df, name in [(orders, "orders"), (products, "products"), (reviews, "reviews")]:
    null_counts(df, name)

print("\n=== 2. Duplicate keys ===")
dup_check(orders, ["order_id"], "orders")
dup_check(customers, ["customer_id"], "customers")
dup_check(products, ["product_id"], "products")
dup_check(items, ["order_id", "order_item_id"], "order_items")
dup_check(reviews, ["review_id"], "reviews")
dup_check(reviews, ["order_id"], "reviews by order")
dup_check(payments, ["order_id"], "payments by order")

print("\n=== 3. Order status counts ===")
orders.groupBy("order_status").count().orderBy(F.desc("count")).show()

print("\n=== 4. Purchase date range ===")
orders.select(
    F.min("order_purchase_timestamp").alias("first_order"),
    F.max("order_purchase_timestamp").alias("last_order"),
).show(truncate=False)

print("\n=== 5. Orphan checks (should be 0) ===")
print("items with no order:", items.join(orders, "order_id", "left_anti").count())
print("items with no product:", items.join(products, "product_id", "left_anti").count())
print("orders with no customer:", orders.join(customers, "customer_id", "left_anti").count())

print("\n=== 6. Category translation gaps ===")
products.join(translation, "product_category_name", "left_anti") \
    .groupBy("product_category_name").count().show(truncate=False)

spark.stop()