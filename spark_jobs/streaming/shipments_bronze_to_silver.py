from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import *

spark = SparkSession.builder \
    .appName("ShipmentsSilverStream") \
    .getOrCreate()

schema = StructType([
    StructField("shipment_id", IntegerType(), True),
    StructField("order_id", IntegerType(), True),
    StructField("shipment_status", StringType(), True),
    StructField("delivery_partner", StringType(), True),
    StructField("shipment_timestamp", StringType(), True)
])

bronze_df = spark.readStream \
    .format("delta") \
    .load("data/bronze/shipments")

silver_df = bronze_df.select(
    from_json(col("shipment_json"), schema).alias("data")
).select("data.*")

query = silver_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation",
            "data/checkpoints/shipments_silver") \
    .start("data/silver/shipments")

query.awaitTermination()