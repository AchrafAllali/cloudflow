"""Pipeline des séismes : API -> bronze -> silver -> PostgreSQL."""
import csv
import io
import json
import os
from datetime import datetime, timedelta, timezone
from urllib.request import urlopen

import boto3
import psycopg2
from airflow.sdk import dag, task

URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson"


def s3_client():
    return boto3.client(
        "s3", endpoint_url="http://seaweedfs:8333",
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        region_name="us-east-1")


@dag(schedule="@daily", start_date=datetime(2026, 12, 1), catchup=False,
     default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
     tags=["pipeline"])
def seismes_pipeline():
    @task
    def ingest():
        with urlopen(URL, timeout=30) as response:
            raw = response.read()
        key = f"seismes/{datetime.now(timezone.utc):%Y-%m-%d/%H%M%S}.json"
        s3_client().put_object(Bucket="bronze", Key=key, Body=raw)
        return key

    @task
    def clean(source):
        s3 = s3_client()
        data = json.load(s3.get_object(Bucket="bronze", Key=source)["Body"])
        rows = {}
        for f in data["features"]:
            p = f["properties"]
            c = (f.get("geometry") or {}).get("coordinates") or []
            if p["mag"] is None or not p["place"] or len(c) < 3:
                continue
            date = datetime.fromtimestamp(p["time"] / 1000, timezone.utc)
            rows[f["id"]] = [f["id"], date.isoformat(), p["mag"],
                             p["place"], c[1], c[0], c[2]]
        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow(["id", "date_utc", "magnitude", "lieu",
                         "latitude", "longitude", "profondeur_km"])
        writer.writerows(rows.values())
        target = source.replace(".json", ".csv")
        s3.put_object(Bucket="silver", Key=target,
                      Body=out.getvalue().encode("utf-8"))
        return target

    @task
    def load(source):
        body = s3_client().get_object(Bucket="silver", Key=source)["Body"]
        rows = list(csv.reader(io.StringIO(body.read().decode("utf-8"))))[1:]
        conn = psycopg2.connect(
            host="postgres", dbname="warehouse",
            user=os.environ["WAREHOUSE_USER"],
            password=os.environ["WAREHOUSE_PASSWORD"])
        with conn, conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS silver.seismes (
                    id text PRIMARY KEY, date_utc timestamptz,
                    magnitude numeric, lieu text, latitude numeric,
                    longitude numeric, profondeur_km numeric)""")
            cur.executemany("""
                INSERT INTO silver.seismes VALUES (%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (id) DO UPDATE SET
                    magnitude = EXCLUDED.magnitude,
                    lieu = EXCLUDED.lieu""", rows)
        conn.close()
        print(f"{len(rows)} lignes chargées depuis {source}")

    load(clean(ingest()))


seismes_pipeline()