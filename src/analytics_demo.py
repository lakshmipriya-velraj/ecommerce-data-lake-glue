from pathlib import Path
from pyspark.sql import SparkSession

CURATED = Path("data/curated").resolve()

spark = SparkSession.builder.master("local[*]").appName("analytics").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

spark.read.parquet(str(CURATED / "fact_orders")).createOrReplaceTempView("fact_orders")
spark.read.parquet(str(CURATED / "fact_order_items")).createOrReplaceTempView("fact_order_items")

print("\n=== Monthly revenue (delivered orders) ===")
spark.sql("""
    SELECT order_year, order_month,
           COUNT(*) AS orders,
           ROUND(SUM(items_revenue), 2) AS revenue,
           ROUND(AVG(delivery_days), 1) AS avg_delivery_days
    FROM fact_orders
    WHERE order_status = 'delivered'
    GROUP BY order_year, order_month
    ORDER BY order_year, order_month
""").show(30)

print("\n=== Top 10 categories by revenue ===")
spark.sql("""
    SELECT product_category_name_english AS category,
           COUNT(*) AS items_sold,
           ROUND(SUM(price), 2) AS revenue
    FROM fact_order_items
    WHERE order_status = 'delivered'
    GROUP BY product_category_name_english
    ORDER BY revenue DESC
    LIMIT 10
""").show(truncate=False)

print("\n=== Late delivery rate by customer state (top 10 by orders) ===")
spark.sql("""
    SELECT customer_state,
           COUNT(*) AS orders,
           ROUND(100 * AVG(CASE WHEN is_late THEN 1 ELSE 0 END), 1) AS late_pct
    FROM fact_orders
    WHERE order_status = 'delivered'
    GROUP BY customer_state
    ORDER BY orders DESC
    LIMIT 10
""").show()

print("\n=== Partition pruning check ===")
spark.sql(
    "SELECT COUNT(*) FROM fact_orders WHERE order_year = 2018 AND order_month = 1"
).explain()

spark.stop()