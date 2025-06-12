from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col, hour
from pyspark.sql.types import DoubleType, TimestampType
import time
from datetime import datetime


spark = SparkSession.builder.appName("Q1_UDF").getOrCreate()

start_time = time.time()


df = spark.read.option("header", "true").csv("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2015.csv")

# Ορισμός UDF για μετατροπή σε timestamp
@udf(returnType=TimestampType())
def parse_timestamp(ts_str):
    try:
        return datetime.strptime(ts_str, "%Y-%m-%d %H:%M:%S")
    except:
        return None

# Ορισμός UDF για μετατροπή σε double
@udf(returnType=DoubleType())
def parse_double(value):
    try:
        return float(value)
    except:
        return None

# Εφαρμογή UDFs και καθαρισμός
df_clean = (
    df.withColumn("pickup_datetime", parse_timestamp(col("tpep_pickup_datetime")))
      .withColumn("pickup_latitude", parse_double(col("pickup_latitude")))
      .withColumn("pickup_longitude", parse_double(col("pickup_longitude")))
      .filter((col("pickup_latitude").isNotNull()) & (col("pickup_latitude") != 0) &
              (col("pickup_longitude").isNotNull()) & (col("pickup_longitude") != 0))
)


df_result = (
    df_clean.withColumn("hour", hour("pickup_datetime"))
            .groupBy("hour")
            .avg("pickup_latitude", "pickup_longitude")
            .orderBy("hour")
            .withColumnRenamed("avg(pickup_latitude)", "avg_latitude")
            .withColumnRenamed("avg(pickup_longitude)", "avg_longitude")
)



# Αποθήκευση στο HDFS
df_result.coalesce(1).write.mode("overwrite").option("header", True).csv("hdfs://hdfs-namenode:9000/user/dbelememis/q1_result_udf")

end_time = time.time()
print(f"\nΧρόνος εκτέλεσης (Q1 με UDF): {end_time - start_time:.2f} δευτερόλεπτα")

# Τερματισμός
spark.stop()
