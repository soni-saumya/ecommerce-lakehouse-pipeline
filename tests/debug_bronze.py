from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("DebugBronze") \
    .getOrCreate()

paths = [
    "data/bronze/orders",
    "data/bronze/inventory",
    "data/bronze/payments",
    "data/bronze/shipments"
]

for path in paths:
    print(f"\n===== {path} =====")

    try:
        df = spark.read.format("delta").load(path)

        print("Rows:", df.count())

        df.printSchema()

        df.show(10, truncate=False)

    except Exception as e:
        print("ERROR:", e)

spark.stop()