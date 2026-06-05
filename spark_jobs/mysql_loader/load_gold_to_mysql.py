from pyspark.sql import SparkSession

# Create Spark Session with Delta Lake support
spark = SparkSession.builder \
    .appName("LoadGoldToMySQL") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .getOrCreate()

# Read Gold Layer Delta Table
gold_df = spark.read.format("delta").load("data/gold/orders_summary")

# Show Data
print("Gold Layer Data:")
gold_df.show()

# MySQL Connection Properties
mysql_url = "jdbc:mysql://localhost:3306/ecommerce_analytics"

mysql_properties = {
    "user": "root",
    "password": "1234",
    "driver": "com.mysql.cj.jdbc.Driver"
}


# Write Data to MySQL
gold_df.write \
    .format("jdbc") \
    .option("url", mysql_url) \
    .option("dbtable", "orders_summary") \
    .option("user", mysql_properties["user"]) \
    .option("password", mysql_properties["password"]) \
    .option("driver", mysql_properties["driver"]) \
    .mode("overwrite") \
    .save()

print("Gold Layer loaded successfully into MySQL!")

# Stop Spark Session
spark.stop()