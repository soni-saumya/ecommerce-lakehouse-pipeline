from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

# ----------------------------
# SPARK SESSION
# ----------------------------
spark = SparkSession.builder \
    .appName("GoldToMySQL") \
    .config("spark.jars", r"C:\my_projects\fraud_project\jars\mysql-connector-j-9.7.0\mysql-connector-j-9.7.0.jar") \
    .config("spark.driver.extraClassPath", r"C:\my_projects\fraud_project\jars\mysql-connector-j-9.7.0\mysql-connector-j-9.7.0.jar") \
    .getOrCreate()

# ----------------------------
# LOAD GOLD DATA
# ----------------------------
gold_df = spark.read.parquet("data/gold/final_gold_table")

# ----------------------------
# CLEAN (REMOVE DUPLICATES)
# ----------------------------
gold_df = gold_df.dropDuplicates(["order_id"])

# ----------------------------
# CREATE FINAL GOLD STRUCTURE
# (FIXED FOR YOUR ACTUAL SCHEMA)
# ----------------------------
gold_df = gold_df.select(
    col("order_id"),
    to_date(col("order_timestamp")).alias("order_date"),
    col("customer_id"),
    col("customer_name"),
    col("product_id"),
    col("product_name"),
    col("quantity"),
    col("price"),
    col("total_amount"),
    col("payment_status")
)

# ----------------------------
# MYSQL CONNECTION DETAILS
# ----------------------------
mysql_url = "jdbc:mysql://localhost:3306/gold"

# ----------------------------
# WRITE TO MYSQL
# ----------------------------
gold_df.write \
    .mode("append") \
    .format("jdbc") \
    .option("url", "jdbc:mysql://localhost:3306/ecommerce_analytics") \
    .option("dbtable", "fact_ecommerce_sales") \
    .option("user", "root") \
    .option("password", 1234) \
    .option("driver", "com.mysql.cj.jdbc.Driver") \
    .save()

print("SUCCESS: GOLD DATA STORED INTO MYSQL")