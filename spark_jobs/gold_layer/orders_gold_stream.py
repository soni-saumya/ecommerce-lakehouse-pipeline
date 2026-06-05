from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# Create Spark Session
spark = SparkSession.builder \
    .appName("OrdersGoldStreaming") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read Silver Layer
silver_df = spark.readStream \
    .format("delta") \
    .load("data/silver/orders")

# Aggregation
gold_df = silver_df.groupBy("product") \
    .agg(
        count("order_id").alias("total_orders"),
        sum("total_amount").alias("total_revenue"),
        avg("total_amount").alias("avg_order_value")
    )

# Write Gold Layer
query = gold_df.writeStream \
    .format("delta") \
    .outputMode("complete") \
    .option("checkpointLocation", "data/checkpoints/orders_gold_checkpoint") \
    .trigger(processingTime='10 seconds') \
    .start("data/gold/orders_summary")

query.awaitTermination()