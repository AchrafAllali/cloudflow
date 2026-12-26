"""Charge le dernier CSV silver dans PostgreSQL."""
import csv
import io
import os
from datetime import datetime

import boto3
import psycopg2
from airflow.sdk import dag, task


@dag(schedule="30 0 * * *", start_date=datetime(2026, 12, 1),
     catchup=False, tags=["phase-2"])
def seismes_postgres():
    @task
    def load():
        s3 = boto3.client(
            "s3",
            endpoint_url="http://seaweedfs:8333",
            aws_access_key_id=os.environ["S3_ACCESS_KEY"],
            aws_secret_access_key=os.environ["S3_SECRET_KEY"],
            region_name="us-east-1",
        )
        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket="silver", Prefix="seismes/")
        source = max(o["Key"] for p in pages for o in p.get("Contents", []))
        text = s3.get_object(Bucket="silver", Key=source)["Body"].read()
        rows = list(csv.reader(io.StringIO(text.decode("utf-8"))))[1:]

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

    load()


seismes_postgres()