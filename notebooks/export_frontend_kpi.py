# %% [markdown]
# # Pedali.ma - export des KPI Gold pour le front-end React (facultatif)
# Lit la table Delta Gold des KPI (lake/gold/...) et écrit notebooks/frontend_kpi.json, que `npm run sync`
# (dossier frontend/) intègre au tableau de bord. Ne modifie ni la table ni Docker.
# Lancement : docker exec -it jupyter python3 /workspace/notebooks/export_frontend_kpi.py --rows 48

# %%
import argparse, json, os
from pyspark.sql import functions as F
from common import get_spark, GOLD_KPI, GOLD_FORMAT, RESULTS_DIR

ap = argparse.ArgumentParser()
ap.add_argument("--rows", type=int, default=48, help="nombre de lignes les plus récentes exportées")
args = ap.parse_known_args()[0]

# %%
spark = get_spark("Pedali-Export-KPI-Frontend", delta=True)
df = spark.read.format("delta" if GOLD_FORMAT == "delta" else "parquet").load(GOLD_KPI)
rows = (df.orderBy(F.desc("window_start"), "city").limit(args.rows).toPandas())
for c in ("window_start", "window_end"):
    rows[c] = rows[c].astype(str).str.slice(0, 19)
out = os.path.join(RESULTS_DIR, "frontend_kpi.json")
with open(out, "w", encoding="utf-8") as f:
    json.dump(rows[["city", "window_start", "window_end", "nb_trajets_termines", "ca_mad", "duree_moyenne_s"]].to_dict("records"),
              f, indent=1, ensure_ascii=False, default=float)
print(f"{len(rows)} lignes exportées vers {out}")
spark.stop()
