from pathlib import Path
from pyspark.sql import SparkSession, Window, functions as F

RAW = Path("data/raw").resolve()
CLEAN = Path("data/clean").resolve()

SOURCES = {
    "orders": (
        "olist_orders_dataset.csv",
        "order_id STRING, customer_id STRING, order_status STRING, "
        "order_purchase_timestamp TIMESTAMP, order_approved_at TIMESTAMP, "
        "order_delivered_carrier_date TIMESTAMP, "
        "order_delivered_customer_date TIMESTAMP, "
        "order_estimated_delivery_date TIMESTAMP",
    ),
    "customers": (
        "olist_customers_dataset.csv",
        "customer_id STRING, customer_unique_id STRING, "
        "customer_zip_code_prefix INT, customer_city STRING, customer_state STRING",
    ),
    "order_items": (
        "olist_order_items_dataset.csv",
        "order_id STRING, order_item_id INT, product_id STRING, seller_id STRING, "
        "shipping_limit_date TIMESTAMP, price DOUBLE, freight_value DOUBLE",
    ),
    "order_payments": (
        "olist_order_payments_dataset.csv",
        "order_id STRING, payment_sequential INT, payment_type STRING, "
        "payment_installments INT, payment_value DOUBLE",
    ),
    "order_reviews": (
        "olist_order_reviews_dataset.csv",
        "review_id STRING, order_id STRING, review_score INT, "
        "review_comment_title STRING, review_comment_message STRING, "
        "review_creation_date TIMESTAMP, review_answer_timestamp TIMESTAMP",
    ),
    "products": (
        "olist_products_dataset.csv",
        "product_id STRING, product_category_name STRING, product_name_lenght INT, "
        "product_description_lenght INT, product_photos_qty INT, "
        "product_weight_g INT, product_length_cm INT, product_height_cm INT, "
        "product_width_cm INT",
    ),
    "sellers": (
        "olist_sellers_dataset.csv",
        "seller_id STRING, seller_zip_code_prefix INT, seller_city STRING, "
        "seller_state STRING",
    ),
    "category_translation": (
        "product_category_name_translation.csv",
        "product_category_name STRING, product_category_name_english STRING",
    ),
}

spark = SparkSession.builder.master("local[*]").appName("clean_zone").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")


def read_raw(table):
    filename, ddl = SOURCES[table]
    return (
        spark.read.schema(ddl)
        .option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(str(RAW / filename))
    )


tables = {name: read_raw(name) for name in SOURCES}

# Translation: add the two categories missing from the source table
missing = spark.createDataFrame(
    [
        ("pc_gamer", "pc_gamer"),
        ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_food_preparers"),
    ],
    ["product_category_name", "product_category_name_english"],
)
translation = tables["category_translation"].unionByName(missing)

# Products: fix the source typos, attach English category, label the gaps
products = (
    tables["products"]
    .withColumnRenamed("product_name_lenght", "product_name_length")
    .withColumnRenamed("product_description_lenght", "product_description_length")
    .join(translation, "product_category_name", "left")
    .withColumn(
        "product_category_name_english",
        F.coalesce(F.col("product_category_name_english"), F.lit("unknown")),
    )
)

# Reviews: keep only the latest review for each order
latest_first = Window.partitionBy("order_id").orderBy(
    F.col("review_answer_timestamp").desc(), F.col("review_id")
)
reviews = (
    tables["order_reviews"]
    .withColumn("rn", F.row_number().over(latest_first))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

outputs = {
    **tables,
    "products": products,
    "order_reviews": reviews,
    "category_translation": translation,
}

for name, df in outputs.items():
    target = str(CLEAN / name)
    df.write.mode("overwrite").parquet(target)
    rows = spark.read.parquet(target).count()
    print(f"{name}: {rows:,} rows written to {target}")

spark.stop()