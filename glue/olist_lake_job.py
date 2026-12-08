import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import Window, functions as F

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
glue_context = GlueContext(SparkContext.getOrCreate())
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

BASE = f"s3://{args['BUCKET']}"
RAW, CLEAN, CURATED = f"{BASE}/raw", f"{BASE}/clean", f"{BASE}/curated"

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


def read_raw(table):
    filename, ddl = SOURCES[table]
    return (
        spark.read.schema(ddl)
        .option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .csv(f"{RAW}/{filename}")
    )


# ---------- RAW -> CLEAN ----------
tables = {name: read_raw(name) for name in SOURCES}

missing = spark.createDataFrame(
    [
        ("pc_gamer", "pc_gamer"),
        ("portateis_cozinha_e_preparadores_de_alimentos", "portable_kitchen_food_preparers"),
    ],
    ["product_category_name", "product_category_name_english"],
)
translation = tables["category_translation"].unionByName(missing)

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

latest_first = Window.partitionBy("order_id").orderBy(
    F.col("review_answer_timestamp").desc(), F.col("review_id")
)
reviews = (
    tables["order_reviews"]
    .withColumn("rn", F.row_number().over(latest_first))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

clean_outputs = {
    **tables,
    "products": products,
    "order_reviews": reviews,
    "category_translation": translation,
}
for name, df in clean_outputs.items():
    df.write.mode("overwrite").parquet(f"{CLEAN}/{name}")
    print(f"clean/{name}: {spark.read.parquet(f'{CLEAN}/{name}').count():,} rows")


# ---------- CLEAN -> CURATED ----------
def read_clean(name):
    return spark.read.parquet(f"{CLEAN}/{name}")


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
reviews_slim = read_clean("order_reviews").select("order_id", "review_score")
products_slim = read_clean("products").select("product_id", "product_category_name_english")
sellers = read_clean("sellers")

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
    .join(reviews_slim, "order_id", "left")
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
    .join(products_slim, "product_id", "left")
    .join(sellers, "seller_id", "left")
    .withColumn("item_total", F.round(F.col("price") + F.col("freight_value"), 2))
)

assert fact_orders.count() == orders.count(), "fact_orders row count changed"
assert fact_order_items.count() == items.count(), "fact_order_items row count changed"
src_revenue = items.agg(F.round(F.sum("price"), 2)).first()[0]
fact_revenue = fact_order_items.agg(F.round(F.sum("price"), 2)).first()[0]
assert src_revenue == fact_revenue, f"revenue mismatch: {src_revenue} vs {fact_revenue}"
print("Checks passed: row counts and item revenue match the clean zone.")

for name, df in {"fact_orders": fact_orders, "fact_order_items": fact_order_items}.items():
    (
        df.repartition("order_year", "order_month")
        .write.mode("overwrite")
        .partitionBy("order_year", "order_month")
        .parquet(f"{CURATED}/{name}")
    )
    print(f"curated/{name}: {spark.read.parquet(f'{CURATED}/{name}').count():,} rows")

job.commit()