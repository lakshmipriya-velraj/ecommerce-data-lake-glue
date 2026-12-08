from pathlib import Path
from pyspark.sql import SparkSession, functions as F

CURATED = Path("data/curated").resolve()

spark = SparkSession.builder.master("local[*]").appName("check").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet(str(CURATED / "fact_orders"))
df.filter(F.col("order_status") == "delivered").agg(
    F.count("*").alias("orders"),
    F.round(F.sum("items_revenue"), 2).alias("revenue"),
).show()

spark.stop()