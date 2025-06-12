from pyspark.sql import SparkSession
from pyspark.sql.functions import hour, avg ,col
import time

spark=SparkSession.builder.appName("Q1_DATAFRAME").getOrCreate()
df=spark.read.option("header","true").csv("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2015.csv")

df_clean=(
    df.withColumn("pickup_datetime",col("tpep_pickup_datetime").cast("timestamp"))
      .withColumn("pickup_latitude",col("pickup_latitude").cast("double"))
      .withColumn("pickup_longitude",col("pickup_longitude").cast("double"))
      .filter((col("pickup_latitude") !=0) & (col("pickup_longitude") !=0))
)

start_time=time.time()

df_result= (
    df_clean.withColumn("hour", hour("pickup_datetime"))
            .groupBy("hour")
            .agg(avg("pickup_latitude").alias("avg_latitude"),
                 avg("pickup_longitude").alias("avg_longitude"))
            .orderBy("hour")

)




df_result.write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q1_result_df")

end_time=time.time()
print(f"χρονος εκτελεσης (q1_dataframe): {end_time - start_time:.2f} δευτερολεπτα")


spark.stop()

