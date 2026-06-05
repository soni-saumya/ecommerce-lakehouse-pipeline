from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("PaymentsSilverLayer") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

bronze_path = "data/bronze/payments"
silver_path = "data/silver/payments"

df = spark.readStream \
    .format("delta") \
    .load(bronze_path)

silver_df = df.filter(
    (col("payment_amount") > 0) &
    (col("payment_status").isNotNull())
)

query = silver_df.writeStream \
    .format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", "data/checkpoints/payments_silver") \
    .start(silver_path)

query.awaitTermination()