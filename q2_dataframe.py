from pyspark.sql import SparkSession
from pyspark.sql.functions import col,radians,sin,cos,atan2,sqrt,max,struct
from pyspark.sql.types import DoubleType
import time

start_time=time.time()
spark=SparkSession.builder.appName("q2-dataframe").getOrCreate()

df=(
    spark.read.option("header",True)
               .option("inferSchema",True)
               .csv("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2015.csv")
)

df=df.withColumn("pickup_lat", col("pickup_latitude").cast(DoubleType()))
df=df.withColumn("pickup_lon", col("pickup_longitude").cast(DoubleType()))
df=df.withColumn("dropoff_lat", col("dropoff_latitude").cast(DoubleType()))
df=df.withColumn("dropoff_lon", col("dropoff_longitude").cast(DoubleType()))

df=df.filter((col("pickup_lat") !=0) & (col("pickup_lon") !=0) & (col("dropoff_lat") !=0) & (col("dropoff_lon") !=0))

df=df.withColumn("pickup_ts", col("tpep_pickup_datetime").cast("timestamp"))
df=df.withColumn("dropoff_ts", col("tpep_dropoff_datetime").cast("timestamp"))

df=df.withColumn("duration_min", (col("dropoff_ts").cast("long") - col("pickup_ts").cast("long")) / 60)

df = df.withColumn("dlat", radians(col("dropoff_lat") - col("pickup_lat")))
df = df.withColumn("dlon", radians(col("dropoff_lon") - col("pickup_lon")))
df = df.withColumn("a", sin(col("dlat")/2)**2 +
                         cos(radians(col("pickup_lat"))) *
                         cos(radians(col("dropoff_lat"))) *
                         sin(col("dlon")/2)**2)
df = df.withColumn("c", 2 * atan2(sqrt(col("a")), sqrt(1 - col("a"))))
df = df.withColumn("distance_km", col("c") * 6371)

df_result = (
    df.select("VendorID", "distance_km", "duration_min")
      .groupBy("VendorID")
      .agg(max(struct("distance_km", "duration_min")).alias("max_trip"))
      .select("VendorID", col("max_trip.distance_km"), col("max_trip.duration_min"))
)





df_result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q2_result_df")

end_time = time.time()  
print(f"\n χρονος εκτελεσης (q2 dataframe): {end_time - start_time:.2f} δευτερόλεπτα")

spark.stop()