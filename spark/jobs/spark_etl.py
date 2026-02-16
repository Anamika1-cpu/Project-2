from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, sum as spark_sum
from pyspark.sql.types import StructType, StructField, StringType, FloatType, TimestampType

# -----------------------------------
# 1. Create Spark Session with Delta
# -----------------------------------

spark = SparkSession.builder \
    .appName("CustomerTransactionETL") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# -----------------------------------
# 2. Define Paths (Based on Your Setup)
# -----------------------------------

CSV_PATH = "/home/jovyan/scripts/customer_transactions.csv"
DELTA_PATH = "/home/jovyan/delta-lake/customer_transactions"
OUTPUT_PATH = "/home/jovyan/delta-lake/daily_totals_output"

# -----------------------------------
# 3. Read CSV Data
# -----------------------------------

df = spark.read \
    .option("header", True) \
    .option("inferSchema", True) \
    .csv(CSV_PATH)

print("Raw Data Count:", df.count())

# -----------------------------------
# 4. Write to Delta Lake (Overwrite)
# -----------------------------------

df.write \
    .format("delta") \
    .mode("overwrite") \
    .save(DELTA_PATH)

print("Data written to Delta Lake")

# -----------------------------------
# 5. Read from Delta Lake
# -----------------------------------

delta_df = spark.read.format("delta").load(DELTA_PATH)

# -----------------------------------
# 6. Deduplicate
# -----------------------------------

dedup_df = delta_df.dropDuplicates(["transaction_id"])

print("After Dedup Count:", dedup_df.count())

# -----------------------------------
# 7. Filter Invalid Amounts
# -----------------------------------

valid_df = dedup_df.filter(col("amount") > 0)

print("After Filtering Invalid Amounts:", valid_df.count())

# -----------------------------------
# 8. Add transaction_date Column
# -----------------------------------

processed_df = valid_df.withColumn(
    "transaction_date",
    to_date("timestamp")
)

# -----------------------------------
# 9. Aggregate Daily Totals
# -----------------------------------

agg_df = processed_df.groupBy(
    "customer_id",
    "transaction_date"
).agg(
    spark_sum("amount").alias("daily_total")
)

print("Aggregated Result Preview:")
agg_df.show(10, False)

# -----------------------------------
# 10. Save Aggregated Output (Parquet)
# -----------------------------------

agg_df.write \
    .mode("overwrite") \
    .parquet(OUTPUT_PATH)

print("Aggregated output saved successfully")

# -----------------------------------
# 11. Show Delta History (Versioning Proof)
# -----------------------------------

print("Delta Table History:")
spark.sql(f"DESCRIBE HISTORY delta.`{DELTA_PATH}`").show(truncate=False)

spark.stop()
