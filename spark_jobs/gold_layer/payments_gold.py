from pyspark.sql import SparkSession
from pyspark.sql.functions import count, sum, when

spark = SparkSession.builder \
    .appName("PaymentsGold") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

silver_path = "data/silver/payments"
gold_path = "data/gold/payments_summary"

df = spark.read.format("delta").load(silver_path)

gold_df = df.groupBy("payment_method").agg(
    count("*").alias("total_payments"),
    sum("payment_amount").alias("total_amount"),
    count(when(df.payment_status == "SUCCESS", True)).alias("successful_payments"),
    count(when(df.payment_status == "FAILED", True)).alias("failed_payments")
)

gold_df.show()

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(gold_path)

print("Payments Gold Layer Created Successfully")