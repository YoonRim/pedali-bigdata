# %% [markdown]
# # Pedali.ma - Partie 6 (3/3) : comparaison GraphX / GraphFrames, visualisation et tableau de bord
# Rim BRIDILA & Abdellah ELOUALI.
# Lit lake/gold/graph_analysis/ (produit par partie6_graphframes.py et PedaliGraphX.scala), compare sur un même
# sous-graphe (une ville), dessine le réseau et génère outputs/dashboard.html.
# Lancement : docker exec -it jupyter python3 /workspace/notebooks/partie6_compare_viz.py --city Marrakech

# %%
import argparse, base64, io, json, os
import numpy as np, pandas as pd
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx
from pyspark.sql import functions as F
from common import get_spark, GRAPH_OUT, GRAPH_INPUT, GOLD_KPI, GOLD_FORMAT, pagerank_reference, save_results

ap = argparse.ArgumentParser()
ap.add_argument("--city", default="Marrakech", help="sous-graphe comparé et dessiné")
ap.add_argument("--draw-cities", default="Marrakech,Casablanca", help="villes dessinées")
ap.add_argument("--max-edges", type=int, default=140, help="arêtes les plus fréquentes dessinées")
args = ap.parse_known_args()[0]
OUT = os.getenv("PEDALI_OUTPUTS", "/workspace/outputs"); os.makedirs(OUT, exist_ok=True)

spark = get_spark("Pedali-Partie6-Comparaison", delta=True)
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
res = spark.read.parquet(GRAPH_OUT).toPandas()
vert = spark.read.parquet(f"{GRAPH_INPUT}/vertices").toPandas().set_index("id")
edges = spark.read.parquet(f"{GRAPH_INPUT}/edges").toPandas()
pairs = edges.groupby(["src", "dst", "city"], as_index=False).nb_trips.sum()
types = set(res.result_type.unique())
gf_sfx = "gf" if "pagerank_gf" in types else ("df" if "pagerank_df" in types else None)
print("Types de résultats disponibles :", sorted(types))

# %% [markdown]
# ## 1. Même sous-graphe, deux moteurs : degrés et PageRank

# %%
city = args.city
sub = lambda rt, metric: res[(res.result_type == rt) & (res.metric == metric) & (res.city == city)].set_index("station_id").value
cmp_rows, report = [], {"ville": city, "moteur_dataframe": gf_sfx}

# degrés
deg = {}
for m in ("in_degree", "out_degree", "trips_in", "trips_out"):
    gx = sub("degrees_gx", m)
    deg[m] = {"gx": gx}
    if gf_sfx:
        gf = sub(f"degrees_{gf_sfx}", m); deg[m]["gf"] = gf
        joined = pd.concat([gx.rename("gx"), gf.rename("gf")], axis=1).fillna(0)
        same = float((joined.gx == joined.gf).mean() * 100)
        report[f"degres_{m}_identiques_pct"] = round(same, 2)
        cmp_rows.append((city, "comparison", "", "", "all", f"degres_{m}_identiques_pct", same, 0, ""))
        print(f"  {m:<11} : {same:.1f} % des {len(joined)} stations ont exactement la même valeur GraphX / {gf_sfx.upper()}")

# PageRank : GraphX, GraphFrames (ou repli), oracle NumPy
pr_gx = sub("pagerank_gx", "pagerank")
# l'oracle est calculé sur le graphe complet (la normalisation de GraphX porte sur les 400 sommets), puis restreint à la ville
oracle = pd.Series(pagerank_reference(list(vert.index), list(zip(pairs.src, pairs.dst))), name="oracle").reindex(vert[vert.city == city].index)
frames = {"graphx": pr_gx.rename("graphx"), "oracle": oracle}
if gf_sfx: frames[gf_sfx] = sub(f"pagerank_{gf_sfx}", "pagerank").rename(gf_sfx)
pr = pd.concat(frames.values(), axis=1)
print(f"PageRank ({city}, {len(pr)} stations, reset 0.15, 10 itérations) :")
base = "graphx"
for other in [c for c in pr.columns if c != base]:
    d = (pr[base] - pr[other]).abs()
    rho = pr[base].corr(pr[other], method="spearman")
    top = lambda s: set(s.sort_values(ascending=False).head(10).index)
    ov = len(top(pr[base]) & top(pr[other]))
    print(f"  graphx vs {other:<7}: écart absolu max = {d.max():.2e} | corrélation de Spearman = {rho:.4f} | top-10 communs = {ov}/10")
    report[f"pagerank_graphx_vs_{other}"] = {"ecart_max": float(d.max()), "spearman": round(float(rho), 6), "top10_communs": ov}
    cmp_rows += [(city, "comparison", "", "", "all", f"pagerank_ecart_max_graphx_vs_{other}", float(d.max()), 0, ""),
                 (city, "comparison", "", "", "all", f"pagerank_spearman_graphx_vs_{other}", float(rho), 0, "")]
top5 = pr.sort_values("graphx", ascending=False).head(5)
top5.insert(0, "zone", vert.zone_type.reindex(top5.index)); print(top5.round(4).to_string())

# temps d'exécution
tm = res[res.result_type == "timing"].copy(); tm["moteur"] = tm.metric.str.split(":").str[0]; tm["etape"] = tm.metric.str.split(":").str[1]
print("Temps d'exécution (s) :"); print(tm[["moteur", "etape", "value"]].to_string(index=False))
report["timings"] = tm[["moteur", "etape", "value"]].to_dict("records")
tp = res[(res.result_type == "pagerank_gx") & (res["rank"] <= 3)].sort_values(["city", "rank"])
report["top3_pagerank_graphx"] = [{"ville": r.city, "rang": int(r.rank), "station": r.station_id, "zone": vert.zone_type.get(r.station_id, ""), "pagerank": round(r.value, 3)} for r in tp.itertuples()]
lowest = res[(res.result_type == "pagerank_gx")].sort_values("value").head(3)
report["pagerank_le_plus_bas"] = [{"station": r.station_id, "ville": r.city, "pagerank": round(r.value, 3)} for r in lowest.itertuples()]
cc = res[res.result_type == "components_gx"]
report["composantes_par_ville"] = {c: int(g.details.map(lambda d: json.loads(d)["component"]).nunique()) for c, g in cc.groupby("city")}
sp = res[res.result_type == "shortest_paths_gx"]
report["plus_courts_chemins"] = [{"gare": g, "stations_atteignant": int(len(x)), "distance_moyenne": round(float(x.value.mean()), 2), "distance_max": int(x.value.max())} for g, x in sp.groupby("related_station_id")]

# %% [markdown]
# ## 2. Exports de comparaison dans le Gold

# %%
if cmp_rows:
    schema = "city string, result_type string, station_id string, related_station_id string, period string, metric string, value double, rank int, details string"
    spark.createDataFrame(cmp_rows, schema).write.mode("overwrite").option("partitionOverwriteMode", "dynamic") \
         .partitionBy("city", "result_type").parquet(GRAPH_OUT)
    print("Résultats de comparaison ajoutés à", GRAPH_OUT)

# %% [markdown]
# ## 3. Visualisation : taille des sommets = PageRank, épaisseur des arêtes = nombre de trajets

# %%
ZCOL = {"gare": "#d62728", "centre d'affaires": "#1f77b4", "résidentiel": "#7f7f7f", "université": "#9467bd",
        "plage": "#17becf", "tourisme": "#ff7f0e"}
scen_path = os.getenv("PEDALI_SCENARIOS", "/workspace/data/scenarios.json")
scen = json.load(open(scen_path, encoding="utf-8")) if os.path.exists(scen_path) else {}
images = {}


def draw(c):
    pr_c = res[(res.result_type == "pagerank_gx") & (res.city == c)].set_index("station_id").value
    ec = pairs[pairs.city == c].sort_values("nb_trips", ascending=False).head(args.max_edges)
    G = nx.DiGraph()
    for s in vert[vert.city == c].index: G.add_node(s)
    for r in ec.itertuples(): G.add_edge(r.src, r.dst, w=r.nb_trips)
    pos = {s: (vert.longitude[s], vert.latitude[s]) for s in G.nodes}
    fig, ax = plt.subplots(figsize=(11, 8.5))
    wmax = ec.nb_trips.max()
    nx.draw_networkx_edges(G, pos, ax=ax, width=[0.4 + 5.5 * G[u][v]["w"] / wmax for u, v in G.edges], alpha=.45, edge_color="#444",
                           arrows=True, arrowsize=9, connectionstyle="arc3,rad=0.08", node_size=0)
    sizes = [60 + 160 * pr_c.get(s, 0.15) for s in G.nodes]
    nx.draw_networkx_nodes(G, pos, ax=ax, node_size=sizes, node_color=[ZCOL.get(vert.zone_type[s], "#999") for s in G.nodes],
                           edgecolors="white", linewidths=.6)
    top = pr_c.sort_values(ascending=False).head(6).index
    special = {}
    if scen.get("drain_station") in G.nodes: special[scen["drain_station"]] = "se vide"
    for s in scen.get("tourist_loop", []):
        if s in G.nodes: special[s] = "boucle touristique"
    for s in set(top) | set(special):
        ax.annotate(s[2:] + (f"\n({special[s]})" if s in special else ""), pos[s], fontsize=7.5, xytext=(5, 5),
                    textcoords="offset points", color="#b00020" if s in special else "#111")
    handles = [plt.Line2D([], [], marker="o", ls="", color=col, label=z) for z, col in ZCOL.items()]
    ax.legend(handles=handles, title="Type de zone", loc="lower left", fontsize=8)
    ax.set_title(f"Réseau Pedali - {c} : sommets ~ PageRank (GraphX), arêtes ~ nombre de trajets ({len(ec)} arêtes les plus fréquentes)")
    ax.set_xlabel("longitude"); ax.set_ylabel("latitude"); fig.tight_layout()
    path = os.path.join(OUT, f"graph_{c}.png"); fig.savefig(path, dpi=140); plt.close(fig)
    images[c] = base64.b64encode(open(path, "rb").read()).decode()
    print("Image écrite :", path)


for c in [x.strip() for x in args.draw_cities.split(",") if x.strip()]: draw(c)

# %% [markdown]
# ## 4. Tableau de bord d'exploitation (HTML statique)

# %%
def table(df, n=15): return df.head(n).to_html(index=False, border=0, classes="t", float_format=lambda x: f"{x:,.3f}")


kpi_html = "<p>Table Gold non lue (exécuter la Partie 5).</p>"
try:
    kdf = spark.read.format("delta" if GOLD_FORMAT == "delta" else "parquet").load(GOLD_KPI)
    kp = kdf.orderBy(F.desc("window_start"), "city").limit(12).toPandas()
    kpi_html = table(kp, 12)
except Exception as ex:
    print("KPI Gold non lus :", str(ex)[:120])
pr_top = res[(res.result_type == "pagerank_gx") & (res["rank"] <= 3)].sort_values(["city", "rank"])[["city", "rank", "station_id", "value"]].rename(columns={"value": "pagerank"})
trucks = res[res.result_type == "rebalancing_trucks"].copy()
trucks["motif"] = trucks.details.map(lambda d: json.loads(d).get("motif", "") if d else "")
trucks = trucks[trucks.period == "all"][["city", "station_id", "related_station_id", "value", "motif"]].rename(columns={"station_id": "source", "related_station_id": "cible", "value": "véhicules/jour"})
sc = res[res.result_type == "scenario_check"][["station_id", "metric", "value", "details"]]
sc["verdict"] = sc.value.map(lambda v: "OK" if v else "KO"); sc["detail"] = sc.details.map(lambda d: json.loads(d).get("detail", "") if d else "")
sc = sc[["metric", "station_id", "verdict", "detail"]].rename(columns={"metric": "scénario", "station_id": "cible"})
html = f"""<!doctype html><html lang="fr"><meta charset="utf-8"><title>Pedali.ma - tableau de bord</title>
<style>body{{font-family:system-ui,sans-serif;margin:24px;color:#1b2430;background:#f6f8fb}}h1{{margin:0 0 4px}}h2{{margin-top:28px;border-bottom:2px solid #1f3a5f;padding-bottom:4px;color:#1f3a5f}}
.t{{border-collapse:collapse;font-size:13px;background:#fff}}.t th{{background:#1f3a5f;color:#fff;padding:5px 9px;text-align:left}}.t td{{padding:4px 9px;border-bottom:1px solid #e2e6ec}}
img{{max-width:100%;border:1px solid #d6dbe3;background:#fff;margin:8px 0}}.g{{display:grid;grid-template-columns:1fr 1fr;gap:18px}}small{{color:#667}}</style>
<h1>Pedali.ma - tableau de bord d'exploitation</h1><small>Rim BRIDILA &amp; Abdellah ELOUALI - données : couches Gold du lake</small>
<h2>KPI par ville (fenêtres de 10 min, Delta Gold)</h2>{kpi_html}
<h2>Stations les plus centrales (PageRank GraphX, top 3 par ville)</h2>{table(pr_top, 12)}
<h2>Rééquilibrage recommandé (déséquilibre structurel)</h2>{table(trucks, 20)}
<h2>Scénarios du générateur retrouvés</h2>{table(sc, 10)}
<h2>Réseau</h2><div class="g">{''.join(f'<div><img src="data:image/png;base64,{b}" alt="{c}"></div>' for c, b in images.items())}</div></html>"""
open(os.path.join(OUT, "dashboard.html"), "w", encoding="utf-8").write(html)
print("Tableau de bord :", os.path.join(OUT, "dashboard.html"))
save_results("partie6_comparaison", report)
