from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import StructType, StringType, IntegerType, DoubleType

# Create Spark Session with Delta Support
spark = SparkSession.builder \
    .appName("OrdersBronzeStreaming") \
    .config("spark.sql.shuffle.partitions", "2") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Define Schema
order_schema = StructType() \
    .add("order_id", IntegerType()) \
    .add("customer_id", IntegerType()) \
    .add("customer_name", StringType()) \
    .add("product", StringType()) \
    .add("quantity", IntegerType()) \
    .add("price", DoubleType()) \
    .add("payment_status", StringType()) \
    .add("order_timestamp", StringType())

# Read Stream From Kafka
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", "orders_topic") \
    .option("startingOffsets", "latest") \
    .load()

# Convert Kafka Value To String
value_df = kafka_df.selectExpr("CAST(value AS STRING)")

# Parse JSON
parsed_df = value_df.select(
    from_json(col("value"), order_schema).alias("data")
).select("data.*")

# Write Stream To Delta Bronze Layer
query = parsed_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "data/checkpoints/orders_bronze_checkpoint") \
    .start("data/bronze/orders")

query.awaitTermination()