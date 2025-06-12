# q1_rdd.py
from pyspark import SparkContext
from datetime import datetime
import time

def parse_line(line):
    parts = line.split(',')
    try:
        pickup_time = datetime.strptime(parts[1], "%Y-%m-%d %H:%M:%S")
        hour = pickup_time.hour
        lat = float(parts[5])
        lon = float(parts[6])
        if lat == 0.0 or lon == 0.0:
            return None
        return (hour, (lat, lon, 1))
    except:
        return None

if __name__ == "__main__":
    sc = SparkContext(appName="Q1_RDD")

    rdd = sc.textFile("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2015.csv")
    header = rdd.first()

    start_time = time.time()

    results = (
        rdd.filter(lambda line: line != header)
           .map(parse_line)
           .filter(lambda x: x is not None)
           .reduceByKey(lambda a, b: (a[0]+b[0], a[1]+b[1], a[2]+b[2]))
           .mapValues(lambda v: (v[0]/v[2], v[1]/v[2]))
           .sortByKey()
           .collect()
    )

    

    

    sc.parallelize([
        f"{hour:02d},{avg_lat:.6f},{avg_lon:.6f}" for hour, (avg_lat, avg_lon) in results
    ]).coalesce(1).saveAsTextFile("hdfs://hdfs-namenode:9000/user/dbelememis/q1_result_rdd")

    end_time = time.time()
    print(f"Χρόνος εκτέλεσης q1_rdd: {end_time - start_time:.2f} δευτερόλεπτα")

    sc.stop()
