from pyspark.sql import SparkSession

spark = SparkSession.builder.master("local[*]").appName("smoke").getOrCreate()
df = spark.createDataFrame([(1, "US"), (2, "BR"), (3, "US")], ["order_id", "country"])
df.groupBy("country").count().show()
spark.stop()