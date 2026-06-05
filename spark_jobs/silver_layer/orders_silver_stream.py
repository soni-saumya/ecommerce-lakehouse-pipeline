from pyspark.sql import SparkSession
from pyspark.sql.functions import *

spark = SparkSession.builder \
    .appName("OrdersSilverStreaming") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ----------------------------
# 1. STREAM ORDERS
# ----------------------------
orders_df = spark.readStream \
    .format("delta") \
    .load("data/bronze/orders")

# ----------------------------
# 2. STATIC PRODUCTS
# ----------------------------
products_df = spark.read \
    .format("delta") \
    .load("data/bronze/products")

# ----------------------------
# 3. CLEAN ORDERS (FIXED)
# ----------------------------
orders_clean = orders_df \
    .withWatermark("order_timestamp", "10 minutes") \
    .dropDuplicates(["order_id"]) \
    .filter(col("order_id").isNotNull()) \
    .filter(col("quantity") > 0) \
    .filter(col("price") > 0) \
    .withColumn("customer_name", initcap(col("customer_name"))) \
    .withColumn("payment_status", upper(col("payment_status")))

# ----------------------------
# 4. JOIN ENRICHMENT
# ----------------------------
enriched_df = orders_clean.join(
    products_df,
    on="product_id",
    how="left"
)

# ----------------------------
# 5. BUSINESS LOGIC
# ----------------------------
silver_df = enriched_df.withColumn(
    "total_amount",
    col("quantity") * col("price")
)

# ----------------------------
# 6. WRITE SILVER LAYER (DELTA)
# ----------------------------
query = silver_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "data/checkpoints/orders_silver_checkpoint") \
    .start("data/silver/orders")

query.awaitTermination()