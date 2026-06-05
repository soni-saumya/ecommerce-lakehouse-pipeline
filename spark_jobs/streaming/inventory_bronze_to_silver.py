from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("InventoryBronzeToSilver") \
    .getOrCreate()

schema = StructType([
    StructField("product_id", IntegerType(), True),
    StructField("product_name", StringType(), True),
    StructField("available_stock", IntegerType(), True),
    StructField("warehouse_location", StringType(), True),
    StructField("inventory_timestamp", StringType(), True)
])

bronze_df = spark.readStream \
    .format("json") \
    .schema(
        StructType([
            StructField("inventory_json", StringType(), True)
        ])
    ) \
    .load("data/bronze/inventory")

silver_df = bronze_df.select(
    from_json(
        col("inventory_json"),
        schema
    ).alias("data")
).select("data.*")

query = silver_df.writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", "data/silver/inventory") \
    .option("checkpointLocation", "checkpoints/inventory_silver") \
    .start()

query.awaitTermination()