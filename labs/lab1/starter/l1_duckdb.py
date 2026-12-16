import duckdb
import pandas as pd
from common import files, date_range, ZONES

def query(n: int) -> pd.DataFrame:
    start, end = date_range(n)
    file_list = files(n)
    
    con = duckdb.connect()
    sql = """
        SELECT
            z.Borough AS Borough,
            EXTRACT(HOUR FROM t.tpep_pickup_datetime)::INTEGER AS hour,
            COUNT(*)::BIGINT AS trips,
            AVG(t.fare_amount) AS avg_fare
        FROM read_parquet($files) t
        JOIN read_csv_auto($zones) z
            ON t.PULocationID = z.LocationID
        WHERE t.fare_amount > 0
          AND t.trip_distance > 0
          AND t.tpep_pickup_datetime >= $start::TIMESTAMP
          AND t.tpep_pickup_datetime < $end::TIMESTAMP
        GROUP BY z.Borough, hour
        ORDER BY z.Borough, hour
    """
    res = con.execute(
        sql, {"files": file_list, "zones": str(ZONES), "start": str(start), "end": str(end)}
    ).df()
    con.close()
    return res