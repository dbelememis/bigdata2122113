from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count
import time

# φτιαχνουμε sparksession
start_time=time.time()
spark = SparkSession.builder.appName("Q5_CSV").getOrCreate()

# διαβαζουμε τα αρχεια
trips_2024 = spark.read.csv("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2024.csv", header=True, inferSchema=True)
zones = spark.read.csv("hdfs://hdfs-namenode:9000/data/taxi_zone_lookup.csv", header=True, inferSchema=True)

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
print(f"\nΧρόνος εκτέλεσης (Q5 DataFrame API csv): {end_time - start_time:.2f} δευτερόλεπτα")

result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q5_result_csv")


# σταματαει το spark
spark.stop()
