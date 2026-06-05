from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import *

spark = (
    SparkSession.builder
    .appName("PaymentsBronzeStream")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

schema = StructType([
    StructField("payment_id", IntegerType(), True),
    StructField("order_id", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("payment_method", StringType(), True),
    StructField("payment_amount", DoubleType(), True),
    StructField("payment_status", StringType(), True),
    StructField("payment_timestamp", StringType(), True)
])

df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "payments_topic")
    .option("startingOffsets", "latest")
    .load()
)

from pyspark.sql.functions import from_json

parsed_df = (
    df.selectExpr("CAST(value AS STRING) as json_data")
      .select(from_json(col("json_data"), schema).alias("data"))
      .select("data.*")
)

query = (
    parsed_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "checkpoints/payments_bronze")
    .start("data/bronze/payments")
)

query.awaitTermination()