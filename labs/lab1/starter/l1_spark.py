import pandas as pd
from pyspark.sql import SparkSession, functions as F
from common import files, date_range, ZONES

_spark = None

def prepare():
    global _spark
    _spark = (
        SparkSession.builder
        .master("local[*]")
        .appName("Lab1-Bench")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

def query(n: int) -> pd.DataFrame:
    if _spark is None:
        prepare()
        
    start, end = date_range(n)
    
    zones = _spark.read.csv(str(ZONES), header=True, inferSchema=True).select("LocationID", "Borough")
    trips = _spark.read.parquet(*files(n)).select(
        "tpep_pickup_datetime", "PULocationID", "fare_amount", "trip_distance"
    )
    
    res = (
        trips.filter(
            (F.col("fare_amount") > 0)
            & (F.col("trip_distance") > 0)
            & (F.col("tpep_pickup_datetime") >= F.lit(str(start)))
            & (F.col("tpep_pickup_datetime") < F.lit(str(end)))
        )
        .withColumn("hour", F.hour("tpep_pickup_datetime"))
        .join(zones, trips.PULocationID == zones.LocationID, "inner")
        .groupBy("Borough", "hour")
        .agg(
            F.count("*").alias("trips"),
            F.avg("fare_amount").alias("avg_fare"),
        )
        .orderBy("Borough", "hour")
    )
    return res.toPandas()