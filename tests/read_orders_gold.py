from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TestOrdersGold") \
    .getOrCreate()

df = spark.read.parquet("data/gold/orders_summary")

df.show(truncate=False)

print("Rows:", df.count())

spark.stop()