from pyspark.sql import SparkSession
from pyspark.sql.functions import count, sum, avg

spark = SparkSession.builder \
    .appName("SilverToGold") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Read Silver Layer
silver_df = spark.read.format("delta").load(
    "data/silver/orders"
)

# Gold Aggregation
gold_df = silver_df.groupBy("product").agg(
    count("*").alias("total_orders"),
    sum("amount").alias("total_revenue"),
    avg("amount").alias("avg_order_value")
)

gold_df.show()

# Write Gold Layer
gold_df.write.format("delta") \
    .mode("overwrite") \
    .save("data/gold/orders_summary")

print("Gold Layer Created Successfully!")

spark.stop()