from pyspark.sql import SparkSession
from pyspark.sql.functions import count, avg, sum

spark = SparkSession.builder \
    .appName("InventoryGold") \
    .getOrCreate()

inventory_df = spark.read.parquet("data/silver/inventory")

gold_df = inventory_df.groupBy("product_name").agg(
    count("*").alias("inventory_records"),
    avg("available_stock").alias("avg_stock"),
    sum("available_stock").alias("total_stock")
)

gold_df.show(truncate=False)

gold_df.write.mode("overwrite") \
    .parquet("data/gold/inventory_summary")

print("Inventory Gold Layer Created Successfully")

spark.stop()