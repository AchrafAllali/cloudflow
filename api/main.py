import os

import psycopg
from fastapi import FastAPI
from psycopg.rows import dict_row

from fastapi.responses import HTMLResponse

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

#partie 2


PAGE = """<!doctype html>
<meta charset="utf-8">
<title>CloudFlow - Séismes</title>
<style>
  body { font-family: sans-serif; max-width: 700px; margin: 40px auto; padding: 0 16px; }
  .ligne { display: flex; align-items: center; gap: 10px; margin: 8px 0; }
  .barre { background: #2563eb; height: 24px; border-radius: 4px; }
</style>
<h1>CloudFlow : séismes par jour</h1>
<div id="graphique">Chargement...</div>
<script>
fetch("/stats").then(r => r.json()).then(data => {
  const max = Math.max(...data.map(d => d.nombre));
  document.getElementById("graphique").innerHTML = data.map(d => `
    <div class="ligne">
      <span>${d.jour}</span>
      <div class="barre" style="width:${300 * d.nombre / max}px"></div>
      <span>${d.nombre} séismes (max ${d.magnitude_max})</span>
    </div>`).join("");
});
</script>"""


@app.get("/", response_class=HTMLResponse)
def dashboard():
    return PAGE