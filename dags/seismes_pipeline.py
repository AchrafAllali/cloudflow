"""Pipeline des séismes : API -> bronze -> silver -> PostgreSQL -> gold."""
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


def connect():
    return psycopg2.connect(
        host="postgres", dbname="warehouse",
        user=os.environ["WAREHOUSE_USER"],
        password=os.environ["WAREHOUSE_PASSWORD"])


def run_sql(sql):
    conn = connect()
    with conn, conn.cursor() as cur:
        cur.execute(sql)
        result = cur.fetchone() if cur.description else None
    conn.close()
    return result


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
        conn = connect()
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

    @task
    def quality():
        total, invalid = run_sql("""
            SELECT count(*), count(*) FILTER (WHERE
                magnitude NOT BETWEEN -2 AND 10
                OR latitude NOT BETWEEN -90 AND 90
                OR longitude NOT BETWEEN -180 AND 180
                OR date_utc IS NULL)
            FROM silver.seismes""")
        if total == 0 or invalid > 0:
            raise ValueError(f"Qualité KO : {total} lignes, {invalid} invalides")
        print(f"Qualité OK : {total} lignes")

    @task
    def gold():
        run_sql("""
            CREATE OR REPLACE VIEW gold.seismes_par_jour AS
            SELECT (date_utc AT TIME ZONE 'UTC')::date AS jour,
                   count(*) AS nombre,
                   max(magnitude) AS magnitude_max,
                   round(avg(magnitude), 2) AS magnitude_moyenne
            FROM silver.seismes
            GROUP BY 1""")

    load(clean(ingest())) >> quality() >> gold()


seismes_pipeline()