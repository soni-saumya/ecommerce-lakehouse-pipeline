from pyspark.sql import SparkSession

# 1. Create Spark session FIRST
spark = SparkSession.builder \
    .appName("Read Gold Layer") \
    .master("local[*]") \
    .getOrCreate()

# 2. Read data
path = r"C:\my_projects\ecommerce-lakehouse-pipeline\data\gold\inventory_summary"
df = spark.read.parquet(path)

# 3. DEBUG / ANALYSIS (ALL BEFORE STOP)
print("===== SCHEMA =====")
df.printSchema()

print("===== DATA =====")
df.show(50, truncate=False)

print("===== DISTINCT PRODUCT NAME =====")
df.select("product_name").distinct().show()

print("===== COUNT =====")
print(df.count())

# 4. STOP ONLY AT THE END
spark.stop()