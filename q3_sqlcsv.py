from pyspark.sql import SparkSession
from pyspark.sql.functions import col,radians,sin,cos,atan2,sqrt,max,struct
from pyspark.sql.types import DoubleType
import time


start_time=time.time()
spark = SparkSession.builder.appName("Q3-SQL-CSV").getOrCreate()

# φορτωνει πινακες
spark.read.csv("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2024.csv", header=True, inferSchema=True).createOrReplaceTempView("trips")
spark.read.csv("hdfs://hdfs-namenode:9000/data/taxi_zone_lookup.csv", header=True, inferSchema=True).createOrReplaceTempView("zones")

# το ερωτημα
query = """
SELECT
  z1.Borough AS Borough,
  COUNT(*) AS TotalTrips
FROM
  trips t
  JOIN zones z1 ON t.PULocationID = z1.LocationID
  JOIN zones z2 ON t.DOLocationID = z2.LocationID
WHERE
  z1.Borough = z2.Borough
GROUP BY
  z1.Borough
ORDER BY
  TotalTrips DESC
"""

df_result = spark.sql(query)
df_result.show(truncate=False)

# catalyst βελτιστοποιητης
df_result.explain(mode="formatted")
df_result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q3_result_SQL_CSV")
end_time = time.time()
print(f"\nΧρόνος εκτέλεσης (Q3 SQL API CSV): {end_time - start_time:.2f} δευτερόλεπτα")

spark.stop()