from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("TestInventoryGold") \
    .getOrCreate()

df = spark.read.parquet("data/gold/inventory_summary")

df.show(truncate=False)

print("Rows:", df.count())

spark.stop()