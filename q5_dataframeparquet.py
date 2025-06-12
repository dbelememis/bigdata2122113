from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count
import time

# φτιαχνουμε sparksession
start_time=time.time()
spark = SparkSession.builder.appName("Q5_PARQUET").getOrCreate()

# διαβαζουμε τα αρχεια
trips_2024 = spark.read.parquet("hdfs://hdfs-namenode:9000/user/dbelememis/data/yellow_tripdata_2024.parquet", header=True, inferSchema=True)
zones = spark.read.parquet("hdfs://hdfs-namenode:9000/user/dbelememis/data/taxi_zone_lookup.parquet", header=True, inferSchema=True)

#  Join για PickupZone
trips_with_pickup = trips_2024.join(zones.withColumnRenamed("LocationID", "PULocationID") \
                                             .withColumnRenamed("Zone", "PickupZone"),
                                    on="PULocationID", how="inner")

# join για droppof zone
trips_with_zones = trips_with_pickup.join(zones.withColumnRenamed("LocationID", "DOLocationID") \
                                                    .withColumnRenamed("Zone", "DropoffZone"),
                                          on="DOLocationID", how="inner")

# φιλτραρουμε 
filtered = trips_with_zones.filter(col("PickupZone") != col("DropoffZone"))

# omadopoioyme kai metrame
result = filtered.groupBy("PickupZone", "DropoffZone") \
                 .agg(count("*").alias("TotalTrips")) \
                 .orderBy(col("TotalTrips").desc())

# δειχνουμε τα πρωτα 20 αποτελεσματα
result.show(20, truncate=False)

end_time = time.time()
result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q5_result_parquet")

print(f"\nΧρόνος εκτέλεσης (Q5 DataFrame API parquet): {end_time - start_time:.2f} δευτερόλεπτα")

# σταματαει το spark
spark.stop()
