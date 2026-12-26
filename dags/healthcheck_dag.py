"""Vérifie qu'Airflow atteint PostgreSQL et le stockage S3."""
import socket
from datetime import datetime, timedelta

from airflow.sdk import dag, task


@dag(
    schedule="@daily",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["phase-1"],
)
def healthcheck():
    @task
    def check(host: str, port: int):
        with socket.create_connection((host, port), timeout=5):
            print(f"{host}:{port} OK")

    check.override(task_id="postgres")("postgres", 5432)
    check.override(task_id="seaweedfs")("seaweedfs", 8333)


healthcheck()
