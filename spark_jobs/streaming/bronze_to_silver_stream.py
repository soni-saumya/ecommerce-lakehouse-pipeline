from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ==============================
# CREATE SPARK SESSION
# ==============================

spark = SparkSession.builder \
    .appName("BronzeToSilverStreaming") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# ==============================
# DEFINE SCHEMA
# ==============================

schema = StructType([
    StructField("order_id", IntegerType(), True),
    StructField("customer_name", StringType(), True),
    StructField("product", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
    StructField("order_date", StringType(), True),
    StructField("payment_method", StringType(), True),
    StructField("city", StringType(), True)
])

# ==============================
# READ BRONZE DELTA STREAM
# ==============================

bronze_df = spark.readStream \
    .format("delta") \
    .load("data/bronze/orders")

# ==============================
# CLEAN & TRANSFORM
# ==============================

silver_df = bronze_df \
    .withColumn("quantity", col("quantity").cast("int")) \
    .withColumn("price", col("price").cast("double")) \
    .withColumn("order_timestamp", to_timestamp(col("order_date"))) \
    .dropna(subset=["order_id", "product"]) \
    .dropDuplicates(["order_id"])

# ==============================
# WRITE TO SILVER LAYER
# ==============================

query = silver_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "checkpoints/silver_orders_checkpoint") \
    .start("data/silver/orders")

query.awaitTermination()