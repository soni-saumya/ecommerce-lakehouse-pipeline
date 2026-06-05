from pyspark.sql import SparkSession
from pyspark.sql.functions import count, when

spark = SparkSession.builder \
    .appName("ShipmentsGold") \
    .getOrCreate()

shipments_df = spark.read.format("delta") \
    .load("data/silver/shipments")

gold_df = shipments_df.groupBy("delivery_partner").agg(
    count("*").alias("total_shipments"),
    count(
        when(shipments_df.shipment_status == "Delivered", True)
    ).alias("delivered_shipments")
)

gold_df.show()

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .save("data/gold/shipments_summary")

print("Shipment Gold Layer Created Successfully")