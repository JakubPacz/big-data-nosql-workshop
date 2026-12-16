import polars as pl
import pandas as pd
from common import files, date_range, ZONES

def query(n: int) -> pd.DataFrame:
    start, end = date_range(n)
    
    zones = pl.scan_csv(ZONES).select(["LocationID", "Borough"])
    trips = pl.scan_parquet(files(n)).select(
        ["tpep_pickup_datetime", "PULocationID", "fare_amount", "trip_distance"]
    )
    
    res = (
        trips.filter(
            (pl.col("fare_amount") > 0)
            & (pl.col("trip_distance") > 0)
            & (pl.col("tpep_pickup_datetime") >= start)
            & (pl.col("tpep_pickup_datetime") < end)
        )
        .with_columns(pl.col("tpep_pickup_datetime").dt.hour().alias("hour"))
        .join(zones, left_on="PULocationID", right_on="LocationID", how="inner")
        .group_by(["Borough", "hour"])
        .agg([
            pl.len().alias("trips"),
            pl.col("fare_amount").mean().alias("avg_fare"),
        ])
        .sort(["Borough", "hour"])
        .collect()
    )
    return res.to_pandas()