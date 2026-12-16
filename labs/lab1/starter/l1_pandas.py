import pandas as pd
from common import files, date_range, ZONES

COLS = ["tpep_pickup_datetime", "PULocationID", "fare_amount", "trip_distance"]

def query(n: int) -> pd.DataFrame:
    start, end = date_range(n)
    zones = pd.read_csv(ZONES, usecols=["LocationID", "Borough"])
    
    dfs = [pd.read_parquet(f, columns=COLS) for f in files(n)]
    df = pd.concat(dfs, ignore_index=True)
    
    mask = (
        (df["fare_amount"] > 0)
        & (df["trip_distance"] > 0)
        & (df["tpep_pickup_datetime"] >= start)
        & (df["tpep_pickup_datetime"] < end)
    )
    df = df.loc[mask].copy()
    df["hour"] = df["tpep_pickup_datetime"].dt.hour
    
    merged = df.merge(zones, left_on="PULocationID", right_on="LocationID", how="inner")
    
    res = (
        merged.groupby(["Borough", "hour"], as_index=False)
        .agg(trips=("fare_amount", "count"), avg_fare=("fare_amount", "mean"))
        .sort_values(["Borough", "hour"])
        .reset_index(drop=True)
    )
    return res