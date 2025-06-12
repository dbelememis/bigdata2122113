from pyspark.sql import SparkSession
import time

start_time = time.time()

spark = SparkSession.builder.appName("Q4-SQL-parquet").getOrCreate()

# αναγνωση CSV
df = (
    spark.read.option("header", True)
              .option("inferSchema", True)
              .parquet("hdfs://hdfs-namenode:9000/user/dbelememis/data/yellow_tripdata_2024.parquet")
)

# εγγραφη προσωρινου view για χρηση με SQL
df.createOrReplaceTempView("trips")

# Ερώτημα SQL
query = """
SELECT
  VendorID,
  COUNT(*) AS NightTrips
FROM (
  SELECT *
  FROM trips
  WHERE HOUR(CAST(tpep_pickup_datetime AS TIMESTAMP)) IN (23, 0, 1, 2, 3, 4, 5, 6)
) AS night_data
GROUP BY VendorID
ORDER BY NightTrips DESC
"""

# εκτελειται το query και εμφανιζεται το αποτελεσμα
df_result = spark.sql(query)

# εμφανιζεται το πλανο εκτελεσης
df_result.explain(mode="formatted")

df_result.show()

#αποθηκευση στο hdfs
df_result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q4_result_sql_parquet")

end_time = time.time()
print(f"\nχρονος εκτελεσης (q4 SQL API πανω σε Parquet): {end_time - start_time:.2f} δευτερολεπτα")

spark.stop()