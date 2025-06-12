from pyspark.sql import SparkSession
import time


start_time = time.time()

# Δημιουργία SparkSession
spark = SparkSession.builder.appName("Q2-SQL-API").getOrCreate()

# Διαβάζουμε τα δεδομένα
df = (
    spark.read.option("header", True)
              .option("inferSchema", True)
              .csv("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2015.csv")
)


df.createOrReplaceTempView("trips")


query = """
SELECT
  VendorID,
  distance_km,
  duration_min
FROM (
  SELECT
    VendorID,
    6371 * 2 * atan2(sqrt(a), sqrt(1-a)) AS distance_km,
    (unix_timestamp(tpep_dropoff_datetime) - unix_timestamp(tpep_pickup_datetime)) / 60 AS duration_min,
    ROW_NUMBER() OVER (PARTITION BY VendorID ORDER BY (6371 * 2 * atan2(sqrt(a), sqrt(1-a))) DESC) AS rn
  FROM (
    SELECT *,
      POWER(SIN(RADIANS(dropoff_latitude - pickup_latitude) / 2), 2)
        + COS(RADIANS(pickup_latitude))
        * COS(RADIANS(dropoff_latitude))
        * POWER(SIN(RADIANS(dropoff_longitude - pickup_longitude) / 2), 2) AS a
    FROM trips
    WHERE pickup_latitude != 0 AND pickup_longitude != 0
      AND dropoff_latitude != 0 AND dropoff_longitude != 0
  )
)
WHERE rn = 1
ORDER BY VendorID
"""


df_result = spark.sql(query)






df_result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q2_result_sql")

end_time = time.time()
print(f"\nΧρόνος εκτέλεσης (q2 SQL API): {end_time - start_time:.2f} δευτερόλεπτα")

spark.stop()