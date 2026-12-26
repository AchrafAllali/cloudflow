"""Séismes des dernières 24 h (USGS) -> bucket bronze."""
import json
import os
from datetime import datetime, timedelta, timezone
from urllib.request import urlopen

import boto3
from airflow.sdk import dag, task

URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson"


@dag(
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["phase-2"],
)
def seismes_bronze():
    @task
    def ingest():
        with urlopen(URL, timeout=30) as response:
            raw = response.read()
        count = len(json.loads(raw)["features"])

        s3 = boto3.client(
            "s3",
            endpoint_url="http://seaweedfs:8333",
            aws_access_key_id=os.environ["S3_ACCESS_KEY"],
            aws_secret_access_key=os.environ["S3_SECRET_KEY"],
            region_name="us-east-1",
        )
        key = f"seismes/{datetime.now(timezone.utc):%Y-%m-%d/%H%M%S}.json"
        s3.put_object(Bucket="bronze", Key=key, Body=raw)
        print(f"{count} séismes enregistrés dans bronze/{key}")

    ingest()


seismes_bronze()