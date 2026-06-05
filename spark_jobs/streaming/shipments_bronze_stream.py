from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("ShipmentsBronzeStream") \
    .getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "shipments_topic") \
    .option("startingOffsets", "latest") \
    .load()

bronze_df = df.selectExpr(
    "CAST(value AS STRING) as shipment_json"
)

query = bronze_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation",
            "data/checkpoints/shipments_bronze") \
    .start("data/bronze/shipments")

query.awaitTermination()