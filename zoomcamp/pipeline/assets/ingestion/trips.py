"""@bruin
name: ingestion.trips
type: python
image: python:3.11
connection: duckdb-default

materialization:
  type: table
  strategy: append
@bruin"""

import json
import os
from datetime import datetime
from typing import List, Tuple

import pandas as pd
from dateutil.relativedelta import relativedelta

# NYC Taxi TLC data endpoint
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"


def generate_months_to_ingest(start_date: str, end_date: str) -> List[Tuple[int, int]]:
    start = datetime.fromisoformat(start_date.replace("Z", ""))
    end = datetime.fromisoformat(end_date.replace("Z", ""))
    months = []
    current = start
    while current <= end:
        months.append((current.year, current.month))
        current += relativedelta(months=1)
    return months


def build_parquet_url(taxi_type: str, year: int, month: int) -> str:
    return f"{BASE_URL}/{taxi_type}_tripdata_{year}-{month:02d}.parquet"


def fetch_trip_data(taxi_type: str, year: int, month: int) -> pd.DataFrame:
    url = build_parquet_url(taxi_type, year, month)
    df = pd.read_parquet(url)
    df["taxi_type"] = taxi_type
    df["extracted_at"] = datetime.utcnow()
    return df


def materialize() -> pd.DataFrame:
    start_date = os.environ.get("BRUIN_START_DATE", "2025-01-01T00:00:00Z")
    end_date = os.environ.get("BRUIN_END_DATE", "2025-01-31T23:59:59Z")
    
    taxi_types_raw = os.environ.get("BRUIN_VARS", '{"taxi_types": ["yellow"]}')
    taxi_types = json.loads(taxi_types_raw).get("taxi_types", ["yellow"])
    
    months = generate_months_to_ingest(start_date, end_date)
    
    dfs = []
    for taxi_type in taxi_types:
        for year, month in months:
            print(f"Fetching {taxi_type} trips for {year}-{month:02d}...")
            df = fetch_trip_data(taxi_type, year, month)
            dfs.append(df)
    
    return pd.concat(dfs, ignore_index=True)