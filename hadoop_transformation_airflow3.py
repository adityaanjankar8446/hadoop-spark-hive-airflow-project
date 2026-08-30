from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, sum, row_number, desc
from pyspark.sql.window import Window
from pyspark.sql.functions import *
import time

spark = SparkSession.builder \
    .appName("TradePipeline") \
    .config("spark.sql.parquet.compression.codec", "uncompressed") \
    .getOrCreate()

df = spark.read.csv("hdfs://hadoop-namenode:9000/data/bronze/trade_csv/trade_data_part_1.csv",
                    header=True, inferSchema=True)
print("RAW COUNT:", df.count())
df.show(5, False)


df_tr1 = df.withColumn(
    "normalized_status",
    when(col("trade_status").isin("NEW","VALIDATED"), "ACTIVE")
    .when(col("trade_status") == "FAILED", "REJECTED")
    .otherwise("COMPLETED")
)
df_tr1.show(5, False)

df_tr2 = df_tr1.withColumn(
    "trade_value",
    col("trade_amount").cast("double") * col("trade_price").cast("double")
)

df_tr2.show(5, False)

df_tr3 = df_tr2.select(
    col("client_id"),
    col("client_name").cast("string"),
    col("portfolio_id").cast("string"),
    col("product_type").cast("string"),
    col("product_name").cast("string"),
    col("trade_id"),
    col("trade_date").cast("date"),
    col("settlement_date").cast("date"),
    col("trade_amount").cast("double"),
    col("trade_price").cast("double"),
    col("quantity").cast("int"),
    col("ingestion_timestamp").cast("timestamp"),
    col("trade_status"),
    col("normalized_status"),
    col("trade_value")
)


print("SILVER COUNT:", df_tr3.count())
df_tr3.show(5, False)



df_tr3.write.mode("append").parquet(
    "hdfs://hadoop-namenode:9000/data/silver/trade_data/")

print("TRANSFORMATION DONE AT SILVER LAYER AND FILE LOADED SUCCESSFULLY")
