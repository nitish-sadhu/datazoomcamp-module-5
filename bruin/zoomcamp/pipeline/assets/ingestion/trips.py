"""@bruin
name: ingestion.trips
type: python
image: python:3.12
connection: duckdb-default

materialization:
  type: table
  strategy: append

columns:
  - name: pickup_datetime
    type: timestamp
    description: "When the meter was engaged"
  - name: dropoff_datetime
    type: timestamp
    description: "When the meter was disengaged"
  - name: taxi_type
    type: string
    description: "Yellow or green taxi"
  - name: payment_type
    type: integer
    description: "Payment method code (maps to payment_lookup.payment_type_id)"
@bruin"""

import os
import json
import io
import pandas as pd
import requests

def materialize():
    start_dt = os.environ["BRUIN_START_DATE"]
    end_dt = os.environ["BRUIN_END_DATE"]
    taxi_types = json.loads(os.environ["BRUIN_VARS"]).get("taxi_types", ["yellow"])

    

    start_date = pd.to_datetime(start_dt, utc=True)
    end_date = pd.to_datetime(end_dt, utc=True)



    def get_months(start_date: pd.Timestamp, end_date: pd.Timestamp):

        start_month = pd.Timestamp(year=start_date.year, month=start_date.month, day=1, tz="UTC")
        end_month = pd.Timestamp(year=end_date.year, month=end_date.month, day=1, tz="UTC")

        date_range = list(pd.date_range(start_month, end_month, freq = "MS"))

        return date_range 

    def normalize_columns(df: pd.DataFrame, taxi_type: str):
        
        pcol_list = ["pickup_datetime", "tpep_pickup_datetime", "lpep_pickup_datetime"]
        dcol_list = ["dropOff_datetime", "dropoff_datetime", "tpep_dropoff_datetime", "lpep_dropoff_datetime"]

        pcol_name = None 
        for name in pcol_list:
            if name in df.columns:
                pcol_name = name 
                break
                
        dcol_name = None 
        for name in dcol_list:
            if name in df.columns:
                dcol_name = name 
                break

        if pcol_name is None:
            raise RuntimeError(
                f"could not find a valid pickup date column in the list of columns {list(df.columns)}"
            )

        if dcol_name is None:
            raise RuntimeError(
                f"could not find a valid dropoff date column in the list of columns {list(df.columns)}"
            )
        
        payment_series = (
            df["payment_type"].astype("Int64")
            if "payment_type" in df.columns
            else pd.Series([None] * len(df), dtype="Int64")
        )
        output = pd.DataFrame(
            {
                "pickup_datetime" : pd.to_datetime(df[pcol_name], utc=True, errors="coerce"),
                "dropoff_datetime" : pd.to_datetime(df[dcol_name], utc=True, errors="coerce"),
                "taxi_type" : taxi_type,
                "payment_type" : payment_series
            }
        )

        return output


    def download_parquet(url: str):
        r = requests.get(url, timeout = 60)
        if r.status_code == 404:
            print("file not found")
            return None 
        r.raise_for_status()

        return r.content

    frames: list[pd.DataFrame] = []

    for taxi_type in taxi_types:
        for m in get_months(start_date, end_date):
            ym = m.strftime("%Y-%m")
            url = f"https://d37ci6vzurychx.cloudfront.net/trip-data/{taxi_type}_tripdata_{ym}.parquet"
            content = download_parquet(url)

            if content is None:
                continue

            df = pd.read_parquet(io.BytesIO(content), engine = "pyarrow")
            frames.append(normalize_columns(df, taxi_type))

    if not frames:
        raise RuntimeError(
            f"no parquet files found for the taxi_type - {taxi_types} for the date range {start_date.date()}, {end_date.date()}."
        )

    final_df = pd.concat(frames, ignore_index=True)

    final_df = final_df[
        (final_df["pickup_datetime"] >= start_date) &
        (final_df["pickup_datetime"] <= end_date)
    ].reset_index(drop=True)

    if final_df.empty:
        raise RuntimeError(
            f"no data within in the timeframe {start_date} and {end_date}"
        )

    return final_df

