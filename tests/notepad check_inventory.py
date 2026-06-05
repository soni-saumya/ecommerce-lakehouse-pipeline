from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("CheckInventory").getOrCreate()

df = spark.read.parquet("data/gold/inventory_summary")
df.show(truncate=False)

spark.stop()