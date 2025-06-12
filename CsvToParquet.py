from pyspark import SparkContext
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("CSV_to_Parquet").getOrCreate()

tripdata_2015=spark.read.csv(f"hdfs://hdfs-namenode:9000/data/yellow_tripdata_2015.csv",header=True,inferSchema=True)


tripdata_2015.write.mode("overwrite").parquet(f"hdfs://hdfs-namenode:9000/user/dbelememis/data/yellow_tripdata_2015.parquet")

tripdata_2024=spark.read.csv(f"hdfs://hdfs-namenode:9000/data/yellow_tripdata_2024.csv",header=True,inferSchema=True)


tripdata_2024.write.mode("overwrite").parquet(f"hdfs://hdfs-namenode:9000/user/dbelememis/data/yellow_tripdata_2024.parquet")

taxi_zone=spark.read.csv(f"hdfs://hdfs-namenode:9000/data/taxi_zone_lookup.csv",header=True,inferSchema=True)


taxi_zone.write.mode("overwrite").parquet(f"hdfs://hdfs-namenode:9000/user/dbelememis/data/taxi_zone_lookup.parquet")

spark.stop()