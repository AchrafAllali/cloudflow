import os

import psycopg
from fastapi import FastAPI
from psycopg.rows import dict_row

app = FastAPI(title="CloudFlow API")


@app.get("/stats")
def stats():
    with psycopg.connect(
        host="postgres", dbname="warehouse",
        user=os.environ["DB_USER"], password=os.environ["DB_PASSWORD"],
        row_factory=dict_row,
    ) as conn:
        return conn.execute(
            "SELECT * FROM gold.seismes_par_jour ORDER BY jour DESC"
        ).fetchall()