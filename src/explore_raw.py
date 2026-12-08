from pathlib import Path
from pyspark.sql import SparkSession

RAW = Path("data/raw").resolve()

TABLES = {
    "customers": "olist_customers_dataset.csv",
    "geolocation": "olist_geolocation_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "order_payments": "olist_order_payments_dataset.csv",
    "order_reviews": "olist_order_reviews_dataset.csv",
    "orders": "olist_orders_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

spark = SparkSession.builder.master("local[*]").appName("explore_raw").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

for name, filename in TABLES.items():
    df = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(str(RAW / filename))
    )
    print(f"\n=== {name}: {df.count():,} rows ===")
    df.printSchema()
    df.show(3, truncate=40)

spark.stop()