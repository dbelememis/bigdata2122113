from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, col
import time

# Χρονόμετρο
start_time = time.time()

# Δημιουργία SparkSession με δυνατότητα παραμετροποίησης για scaling
spark = (
    SparkSession.builder
    .appName("Q6_DataFrameAPI")
    .config("spark.executor.instances", "2")   
    .config("spark.executor.cores", "4")       
    .config("spark.executor.memory", "8g")     
    .getOrCreate()
)

# διαβαζουμε τα δεδομενα απο csv
trips = spark.read.csv("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2024.csv", header=True, inferSchema=True)
zones = spark.read.csv("hdfs://hdfs-namenode:9000/data/taxi_zone_lookup.csv", header=True, inferSchema=True)

# Κάνουμε join για να βρούμε το Borough της επιβίβασης (PULocationID)
trips_with_borough = trips.join(
    zones.withColumnRenamed("LocationID", "PULocationID"),
    on="PULocationID",
    how="inner"
)

# Ομαδοποιούμε και υπολογίζουμε τα αθροίσματα
result = trips_with_borough.groupBy("Borough").agg(
    sum("fare_amount").alias("Fare"),
    sum("tip_amount").alias("Tips"),
    sum("tolls_amount").alias("Tolls"),
    sum("extra").alias("Extras"),
    sum("mta_tax").alias("MTA_Tax"),
    sum("congestion_surcharge").alias("Congestion"),
    sum("airport_fee").alias("Airport_Fee"),
    sum("total_amount").alias("Total_Revenue")
).orderBy(col("Total_Revenue").desc())

# Εμφάνιση αποτελεσμάτων
result.show(truncate=False)

# Αποθήκευση στο HDFS
result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q6_result")

# Εκτύπωση χρόνου
end_time = time.time()
print(f"\nΧρόνος εκτέλεσης (Q6 DataFrame API 2 executors 4 cores 8gb memeory): {end_time - start_time:.2f} δευτερόλεπτα")

# Τέλος
spark.stop()
