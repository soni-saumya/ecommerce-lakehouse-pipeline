from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("InventoryBronzeStream") \
    .getOrCreate()

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "inventory_topic") \
    .option("startingOffsets", "latest") \
    .load()

inventory_df = df.selectExpr(
    "CAST(value AS STRING) as inventory_json"
)

query = inventory_df.writeStream \
    .format("json") \
    .outputMode("append") \
    .option("path", "data/bronze/inventory") \
    .option("checkpointLocation", "checkpoints/inventory_bronze") \
    .start()

query.awaitTermination()