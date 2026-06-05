from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("check").getOrCreate()

df = spark.read.format("delta").load("data/silver/orders")

df.show(20, False)

spark.stop()
