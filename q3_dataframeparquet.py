import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


start_time = time.time()

spark = SparkSession.builder.appName("Q3-DataFrame-Parquet").getOrCreate()

df_trips = (
    spark.read.option("header", True)
              .option("inferSchema", True)
              .parquet("hdfs://hdfs-namenode:9000/user/dbelememis/data/yellow_tripdata_2024.parquet")
)


df_lookup = (
    spark.read.option("header", True)
              .option("inferSchema", True)
              .parquet("hdfs://hdfs-namenode:9000/user/dbelememis/data/taxi_zone_lookup.parquet")
)


df_pickup = df_trips.join(
    df_lookup.withColumnRenamed("LocationID", "PULocationID"),
    on="PULocationID",
    how="left"
).select(
    col("PULocationID"),
    col("DOLocationID"),
    col("Borough").alias("pickup_borough")
)


df_complete = df_pickup.join(
    df_lookup.withColumnRenamed("LocationID", "DOLocationID"),
    on="DOLocationID",
    how="left"
).select(
    col("pickup_borough"),
    col("Borough").alias("dropoff_borough")
)


df_filtered = df_complete.filter(col("pickup_borough") == col("dropoff_borough"))


df_result = df_filtered.groupBy("pickup_borough").count() \
                       .withColumnRenamed("pickup_borough", "Borough") \
                       .withColumnRenamed("count", "TotalTrips") \
                       .orderBy(col("TotalTrips").desc())

#(Catalyst Optimizer)
df_result.explain(mode="formatted")


df_result.show(truncate=False)

# Αποθήκευση στο HDFS
df_result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q3_result_df_parquet")


end_time = time.time()
print(f"\nΧρόνος εκτέλεσης (Q3 DataFrame API Parquet): {end_time - start_time:.2f} δευτερόλεπτα")

spark.stop()
