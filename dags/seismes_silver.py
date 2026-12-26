"""Nettoie le dernier fichier bronze -> CSV dans silver."""
import csv
import io
import json
import os
from datetime import datetime, timezone

import boto3
from airflow.sdk import dag, task


@dag(schedule="15 0 * * *", start_date=datetime(2026, 12, 1),
     catchup=False, tags=["phase-2"])
def seismes_silver():
    @task
    def clean():
        s3 = boto3.client(
            "s3",
            endpoint_url="http://seaweedfs:8333",
            aws_access_key_id=os.environ["S3_ACCESS_KEY"],
            aws_secret_access_key=os.environ["S3_SECRET_KEY"],
            region_name="us-east-1",
        )
        pages = s3.get_paginator("list_objects_v2").paginate(
            Bucket="bronze", Prefix="seismes/")
        source = max(o["Key"] for p in pages for o in p.get("Contents", []))
        data = json.load(s3.get_object(Bucket="bronze", Key=source)["Body"])

        rows = {}
        for f in data["features"]:
            p = f["properties"]
            coords = (f.get("geometry") or {}).get("coordinates") or []
            if p["mag"] is None or not p["place"] or len(coords) < 3:
                continue
            date = datetime.fromtimestamp(p["time"] / 1000, timezone.utc)
            rows[f["id"]] = [f["id"], date.isoformat(), p["mag"],
                             p["place"], coords[1], coords[0], coords[2]]

        out = io.StringIO()
        writer = csv.writer(out)
        writer.writerow(["id", "date_utc", "magnitude", "lieu",
                         "latitude", "longitude", "profondeur_km"])
        writer.writerows(rows.values())

        target = source.replace(".json", ".csv")
        s3.put_object(Bucket="silver", Key=target,
                      Body=out.getvalue().encode("utf-8"))
        print(f"{len(data['features'])} lus, {len(rows)} gardés -> silver/{target}")

    clean()


seismes_silver()