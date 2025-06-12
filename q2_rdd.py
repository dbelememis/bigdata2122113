from pyspark import SparkContext
from datetime import datetime
from math import radians,cos,sin,atan2,sqrt
import time

def haversine(lat1, lon1, lat2, lon2):
    R = 6371  
    dlat = radians(lat2 - lat1)
    dlon = radians(lon2 - lon1)
    a = sin(dlat/2)**2 + cos(radians(lat1)) * cos(radians(lat2)) * sin(dlon/2)**2
    c = 2 * atan2(sqrt(a), sqrt(1 - a))
    return R * c

def synartisi(line):
        try:
            parts = line.split(',')
            if parts[0] == "VendorID":
                return None
            vendor = parts[0]
            pickup = datetime.strptime(parts[1], '%Y-%m-%d %H:%M:%S')
            dropoff = datetime.strptime(parts[2], '%Y-%m-%d %H:%M:%S')
            pickup_lon = float(parts[5])
            pickup_lat = float(parts[6])
            dropoff_lon = float(parts[9])
            dropoff_lat = float(parts[10])

            if 0.0 in (pickup_lat, pickup_lon, dropoff_lat, dropoff_lon):
                return None

            distance = haversine(pickup_lat, pickup_lon, dropoff_lat, dropoff_lon)
            duration = (dropoff - pickup).total_seconds() / 60.0  # σε λεπτα
            return (vendor, (distance, duration))
        except:
            return None

if __name__ == "__main__" :
    sc =SparkContext(appName="Q2_RDD")
    start_time=time.time()

    rdd=sc.textFile("hdfs://hdfs-namenode:9000/data/yellow_tripdata_2015.csv")

    results=(
        rdd.map(synartisi)
           .filter(lambda x : x is not None)
           .reduceByKey(lambda a,b : a if a[0]>b[0] else b)
           .collect()
           
    )
    

        
    sc.parallelize([
        f"{vendor},{distance:.2f},{duration:.1f}" for vendor, (distance, duration) in results
    ]).coalesce(1).saveAsTextFile("hdfs://hdfs-namenode:9000/user/dbelememis/q2_result_rdd")

    
    


    end_time=time.time()

    print(f"\n χρονος εκτελεσης (q2 rdd): {end_time - start_time:.2f} δευτερόλεπτα")


    sc.stop()


