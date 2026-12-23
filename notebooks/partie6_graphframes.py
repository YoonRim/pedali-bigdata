# %% [markdown]
# # Pedali.ma - Partie 6 (1/3) : graphe stations-trajets avec GraphFrames (PySpark)
# Rim BRIDILA & Abdellah ELOUALI.
# Étapes : préparation Silver -> sommets/arêtes (+ export Parquet pour GraphX) -> contrôles -> motifs find() ->
# degrés pondérés et soldes nets -> PageRank / composantes -> recommandations de rééquilibrage -> vérification des
# scénarios du producer -> écriture Parquet dans lake/gold/graph_analysis/.
# Lancement : docker exec -it jupyter python3 /workspace/notebooks/partie6_graphframes.py

# %%
import argparse, json, math, os, time
import pandas as pd
from pyspark.sql import functions as F, Window
from common import (get_spark, read_stations, period_expr, SILVER_HISTORY, SILVER_CLEAN, GRAPH_INPUT, GRAPH_OUT, CKPT,
                    SCENARIOS_FILE, save_results, pagerank_reference)

ap = argparse.ArgumentParser()
ap.add_argument("--source", choices=["history", "clean"], default="history", help="couche Silver : trips_history (batch) ou trips_clean (streaming)")
ap.add_argument("--min-motif-trips", type=int, default=5, help="arêtes retenues pour les motifs (aller-retour, boucle de 3)")
ap.add_argument("--corridor-min", type=int, default=20, help="seuil de fréquence d'un corridor (trajets sur la période)")
ap.add_argument("--theta-day", type=float, default=0.15, help="seuil de déséquilibre structurel : |solde net/jour| / capacité")
ap.add_argument("--theta-period", type=float, default=0.30, help="seuil de déséquilibre de pointe (matin/soir), même rapport")
args = ap.parse_known_args()[0]

spark = get_spark("Pedali-Partie6-GraphFrames")
sc = spark.sparkContext
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
sc.setCheckpointDir(f"{CKPT}/part6_graphframes")           # requis par connectedComponents

try:
    from graphframes import GraphFrame
    from graphframes.lib import AggregateMessages as AM
    HAVE_GF = True
except Exception as ex:                                      # jar absent : on continue avec des équivalents DataFrame
    HAVE_GF = False
    print(f"*** ATTENTION : GraphFrames indisponible ({ex}). Équivalents DataFrame utilisés ; relancer dans le conteneur jupyter. ***")
SFX = "gf" if HAVE_GF else "df"
timings, out_rows = {}, []


def timed(label, fn):
    t0 = time.time(); r = fn(); timings[label] = round(time.time() - t0, 3)
    print(f"  [{label}] {timings[label]} s"); return r


def emit(city, rtype, station="", related="", period="", metric="", value=0.0, rank=0, details=None):
    out_rows.append((city, rtype, station, related, period, metric, float(value), int(rank), json.dumps(details, ensure_ascii=False) if details else ""))


# %% [markdown]
# ## 1. Préparation : sommets (stations) et arêtes TRIP agrégées par couple de stations et par période

# %%
silver = spark.read.parquet(SILVER_HISTORY if args.source == "history" else SILVER_CLEAN)
stations = read_stations(spark)
vertices = stations.select(F.col("station_id").alias("id"), "name", "city", "district", "zone_type", "capacity", "latitude", "longitude").cache()
n_vertices = vertices.count()

ended = (silver.filter((F.col("status") == "ENDED") & F.col("end_station").isNotNull())
         .select(F.col("start_station").alias("src"), F.col("end_station").alias("dst"), "duration_s", "distance_km", "event_time")
         .withColumn("period", period_expr("event_time")))
n_days = ended.select(F.countDistinct(F.to_date(F.from_utc_timestamp("event_time", "Africa/Casablanca")))).first()[0]

ids = vertices.select("id")
orphans = ended.join(ids.alias("a"), ended.src == F.col("a.id"), "left_anti").unionByName(
          ended.join(ids.alias("b"), ended.dst == F.col("b.id"), "left_anti"))
n_orphans = orphans.count()                                          # arêtes dont une extrémité est absente des sommets
valid = ended.join(ids.alias("a"), ended.src == F.col("a.id"), "left_semi").join(ids.alias("b"), ended.dst == F.col("b.id"), "left_semi")
loops = valid.filter("src = dst").groupBy(F.col("src").alias("id")).agg(F.count("*").alias("nb_boucles"), F.round(F.avg("duration_s"), 1).alias("duree_moy_s"))
n_loops = loops.agg(F.sum("nb_boucles")).first()[0] or 0

edges = (valid.filter("src <> dst").groupBy("src", "dst", "period")
         .agg(F.count("*").alias("nb_trips"), F.round(F.avg("duration_s"), 1).alias("avg_duration_s"),
              F.round(F.avg("distance_km"), 2).alias("avg_distance_km"))
         .join(vertices.select(F.col("id").alias("src"), "city"), "src").cache())
edges_pair = (edges.groupBy("src", "dst", "city")
              .agg(F.sum("nb_trips").alias("nb_trips"),
                   F.round(F.sum(F.col("avg_duration_s") * F.col("nb_trips")) / F.sum("nb_trips"), 1).alias("avg_duration_s"),
                   F.round(F.sum(F.col("avg_distance_km") * F.col("nb_trips")) / F.sum("nb_trips"), 2).alias("avg_distance_km")).cache())
print(f"Sommets : {n_vertices} | arêtes (src,dst,period) : {edges.count()} | arêtes (src,dst) : {edges_pair.count()} | "
      f"orphelines exclues : {n_orphans} | boucles traitées à part : {n_loops} | jours observés : {n_days}")

# Export Parquet des mêmes tables pour GraphX (Scala)
vertices.write.mode("overwrite").parquet(f"{GRAPH_INPUT}/vertices")
edges.write.mode("overwrite").parquet(f"{GRAPH_INPUT}/edges")
loops.write.mode("overwrite").parquet(f"{GRAPH_INPUT}/loops")
print("Export Parquet pour GraphX :", GRAPH_INPUT)

# %% [markdown]
# ## 2. GraphFrames : création du graphe et contrôles (sommets/arêtes par ville, aucune arête orpheline)

# %%
gp = GraphFrame(vertices, edges_pair) if HAVE_GF else None                    # graphe par couple de stations
gperiod = GraphFrame(vertices, edges) if HAVE_GF else None                    # graphe par couple et par période
vc = vertices.groupBy("city").count().withColumnRenamed("count", "sommets")
ec = edges_pair.groupBy("city").agg(F.count("*").alias("aretes"), F.sum("nb_trips").alias("trajets"))
check = vc.join(ec, "city").orderBy("city")
check.show()
orph_check = (gp.edges.join(gp.vertices, gp.edges.src == gp.vertices.id, "left_anti").count()
              + gp.edges.join(gp.vertices, gp.edges.dst == gp.vertices.id, "left_anti").count()) if HAVE_GF else n_orphans
print("Arêtes orphelines dans le GraphFrame :", orph_check)
for r in check.collect(): emit(r.city, f"graph_check", metric="sommets", value=r.sommets, details={"aretes": r.aretes, "trajets": r.trajets})
emit("ALL", "graph_check", metric="orphelines_exclues", value=n_orphans, details={"boucles": int(n_loops), "jours": n_days})

# %% [markdown]
# ## 3. Motifs avec find() : allers-retours, boucles de 3 stations, corridors fréquents

# %%
MIN = args.min_motif_trips
freq = edges_pair.filter(F.col("nb_trips") >= MIN)                           # arêtes assez fréquentes pour constituer un motif


def roundtrip_join(ep):
    x, y = ep.alias("x"), ep.alias("y")
    return x.join(y, (F.col("x.src") == F.col("y.dst")) & (F.col("x.dst") == F.col("y.src")) & (F.col("x.src") < F.col("x.dst"))) \
            .select(F.col("x.src").alias("a"), F.col("x.dst").alias("b"), F.col("x.city").alias("city"),
                    F.col("x.nb_trips").alias("trips_ab"), F.col("y.nb_trips").alias("trips_ba"))


def loop3_join(ep):
    x, y, z = ep.alias("x"), ep.alias("y"), ep.alias("z")
    return (x.join(y, F.col("x.dst") == F.col("y.src")).join(z, (F.col("y.dst") == F.col("z.src")) & (F.col("z.dst") == F.col("x.src")))
            .filter((F.col("x.src") < F.col("y.src")) & (F.col("x.src") < F.col("z.src")))
            .select(F.col("x.src").alias("a"), F.col("y.src").alias("b"), F.col("z.src").alias("c"), F.col("x.city").alias("city"),
                    F.col("x.nb_trips").alias("t1"), F.col("y.nb_trips").alias("t2"), F.col("z.nb_trips").alias("t3")))


if HAVE_GF:
    gf = GraphFrame(vertices, freq)
    rt = timed("gf_find_roundtrip", lambda: gf.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter("a.id < b.id")
               .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("a.city").alias("city"),
                       F.col("e1.nb_trips").alias("trips_ab"), F.col("e2.nb_trips").alias("trips_ba")).cache())
    lp = timed("gf_find_loop3", lambda: gf.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)").filter("a.id < b.id AND a.id < c.id")
               .select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"), F.col("a.city").alias("city"),
                       F.col("e1.nb_trips").alias("t1"), F.col("e2.nb_trips").alias("t2"), F.col("e3.nb_trips").alias("t3")).cache())
    # contrôle croisé : find() doit donner exactement les mêmes motifs qu'une jointure SQL
    same_rt = rt.count() == roundtrip_join(freq).count(); same_lp = lp.count() == loop3_join(freq).count()
    print(f"Contrôle find() == jointures SQL : allers-retours {same_rt}, boucles de 3 {same_lp}")
else:
    rt = roundtrip_join(freq).cache(); lp = loop3_join(freq).cache()
print(f"Allers-retours (>= {MIN} trajets dans chaque sens) : {rt.count()} | boucles de 3 stations : {lp.count()}")
print("Exemples d'aller-retour :"); rt.orderBy((F.col("trips_ab") + F.col("trips_ba")).desc()).show(5, truncate=False)
print("Boucles de 3 stations les plus fréquentes :"); lp.withColumn("min_trips", F.least("t1", "t2", "t3")).orderBy(F.desc("min_trips")).show(8, truncate=False)

# aller-retour pendulaire : a -> b le matin ET b -> a le soir (graphe par période)
pend = (edges.filter((F.col("period") == "matin") & (F.col("nb_trips") >= MIN)).alias("m")
        .join(edges.filter((F.col("period") == "soir") & (F.col("nb_trips") >= MIN)).alias("s"),
              (F.col("m.src") == F.col("s.dst")) & (F.col("m.dst") == F.col("s.src")))
        .select(F.col("m.src").alias("residence"), F.col("m.dst").alias("travail"), F.col("m.city").alias("city"),
                F.col("m.nb_trips").alias("trips_matin"), F.col("s.nb_trips").alias("trips_soir")).cache())
print("Allers-retours pendulaires (matin a->b, soir b->a) :", pend.count())
pend.orderBy((F.col("trips_matin") + F.col("trips_soir")).desc()).show(6, truncate=False)

corr = edges_pair.filter(F.col("nb_trips") >= args.corridor_min).orderBy(F.desc("nb_trips")).cache()
print(f"Corridors très fréquentés (>= {args.corridor_min} trajets) : {corr.count()}"); corr.show(8, truncate=False)
corr_p = edges.filter(F.col("nb_trips") >= args.corridor_min).cache()

for r in rt.collect():
    emit(r.city, "motif_roundtrip", r.a, r.b, "all", "trips_total", r.trips_ab + r.trips_ba, details={"trips_ab": r.trips_ab, "trips_ba": r.trips_ba})
for r in pend.collect():
    emit(r.city, "motif_pendulaire", r.residence, r.travail, "matin-soir", "trips_total", r.trips_matin + r.trips_soir, details={"trips_matin": r.trips_matin, "trips_soir": r.trips_soir})
for r in lp.collect():
    emit(r.city, "motif_loop3", r.a, f"{r.b}>{r.c}", "all", "min_trips", min(r.t1, r.t2, r.t3), details={"stations": [r.a, r.b, r.c], "trips": [r.t1, r.t2, r.t3]})
for i, r in enumerate(corr.collect()):
    emit(r.city, "corridor", r.src, r.dst, "all", "nb_trips", r.nb_trips, i + 1, {"avg_duration_s": r.avg_duration_s, "avg_distance_km": r.avg_distance_km})

# %% [markdown]
# ## 4. Degrés (non pondérés et pondérés par le nombre de trajets) et solde net par station et par période

# %%
if HAVE_GF:
    in_deg, out_deg = gp.inDegrees, gp.outDegrees
    w_out = gp.aggregateMessages(F.sum(AM.msg).alias("trips_out"), sendToSrc=AM.edge["nb_trips"])
    w_in = gp.aggregateMessages(F.sum(AM.msg).alias("trips_in"), sendToDst=AM.edge["nb_trips"])
else:
    in_deg = edges_pair.groupBy(F.col("dst").alias("id")).agg(F.count("*").alias("inDegree"))
    out_deg = edges_pair.groupBy(F.col("src").alias("id")).agg(F.count("*").alias("outDegree"))
    w_out = edges_pair.groupBy(F.col("src").alias("id")).agg(F.sum("nb_trips").alias("trips_out"))
    w_in = edges_pair.groupBy(F.col("dst").alias("id")).agg(F.sum("nb_trips").alias("trips_in"))
deg = (vertices.select("id", "city", "zone_type", "capacity").join(in_deg, "id", "left").join(out_deg, "id", "left")
       .join(w_in, "id", "left").join(w_out, "id", "left").fillna(0))
timed("gf_degrees", lambda: deg.cache().count())
deg_pd = deg.toPandas()
for r in deg_pd.itertuples():
    for m, v in (("in_degree", r.inDegree), ("out_degree", r.outDegree), ("trips_in", r.trips_in), ("trips_out", r.trips_out)):
        emit(r.city, f"degrees_{SFX}", r.id, "", "all", m, v)

# solde net = arrivées - départs, par période, rapporté par jour et à la capacité
dep = edges.groupBy(F.col("src").alias("id"), "period").agg(F.sum("nb_trips").alias("dep"))
arr = edges.groupBy(F.col("dst").alias("id"), "period").agg(F.sum("nb_trips").alias("arr"))
bal = dep.join(arr, ["id", "period"], "full_outer").fillna(0)
tot = bal.groupBy("id").agg(F.sum("dep").alias("dep"), F.sum("arr").alias("arr")).withColumn("period", F.lit("all"))
bal = bal.unionByName(tot.select("id", "period", "dep", "arr")) \
         .join(vertices.select("id", "city", "capacity", "zone_type"), "id") \
         .withColumn("net", F.col("arr") - F.col("dep")) \
         .withColumn("net_jour", F.round(F.col("net") / F.lit(max(n_days, 1)), 3)) \
         .withColumn("ratio", F.round(F.col("net_jour") / F.col("capacity"), 4))
bal_pd = bal.toPandas()
for r in bal_pd.itertuples():
    emit(r.city, "balance", r.id, "", r.period, "solde_net_par_jour_sur_capacite", r.ratio, details={"arrivees": int(r.arr), "departs": int(r.dep), "net_jour": r.net_jour, "capacite": int(r.capacity)})
print("Stations 'sources' (se vident) : solde net/jour/capacité le plus négatif, toutes périodes :")
print(bal_pd[bal_pd.period == "all"].sort_values("ratio").head(5)[["id", "city", "capacity", "dep", "arr", "net_jour", "ratio"]].to_string(index=False))
print("Stations 'puits' (saturent) :")
print(bal_pd[bal_pd.period == "all"].sort_values("ratio", ascending=False).head(5)[["id", "city", "capacity", "dep", "arr", "net_jour", "ratio"]].to_string(index=False))

# %% [markdown]
# ## 5. PageRank, composantes connexes

# %%
if HAVE_GF:
    pr = timed("gf_pagerank", lambda: gp.pageRank(resetProbability=0.15, maxIter=10).vertices.select("id", "city", "pagerank").cache())
    _ = pr.count()
    cc = timed("gf_connected_components", lambda: gp.connectedComponents().select("id", "city", "component").cache())
    _ = cc.count()
    pr_pd, cc_pd = pr.toPandas(), cc.toPandas()
    pr_pd["rank"] = pr_pd.groupby("city")["pagerank"].rank(ascending=False, method="first").astype(int)
    for r in pr_pd.itertuples(): emit(r.city, "pagerank_gf", r.id, "", "all", "pagerank", r.pagerank, r.rank)
    size = cc_pd.groupby("component").id.transform("count")
    for r, s in zip(cc_pd.itertuples(), size): emit(r.city, "components_gf", r.id, "", "all", "taille_composante", s, details={"component": int(r.component)})
    summ = cc_pd.assign(size=size).groupby(["city", "component"]).size().reset_index(name="n").groupby("city").agg(composantes=("n", "count"), plus_grande=("n", "max"))
    print("Composantes connexes par ville (les sommets isolés sont des stations sans trajet) :"); print(summ.to_string())
    print("Top 5 PageRank par ville :"); print(pr_pd.sort_values(["city", "rank"]).groupby("city").head(5)[["city", "id", "pagerank", "rank"]].to_string(index=False))
else:                                                        # repli sans GraphFrames : PageRank NumPy équivalent
    ep = [(r.src, r.dst) for r in edges_pair.select("src", "dst").collect()]
    pr_ref = pagerank_reference([r.id for r in vertices.select("id").collect()], ep)
    pr_pd = vertices.select("id", "city").toPandas().assign(pagerank=lambda d: d.id.map(pr_ref))
    pr_pd["rank"] = pr_pd.groupby("city")["pagerank"].rank(ascending=False, method="first").astype(int)
    for r in pr_pd.itertuples(): emit(r.city, "pagerank_df", r.id, "", "all", "pagerank", r.pagerank, r.rank)

# %% [markdown]
# ## 6. Recommandation de rééquilibrage (seuils explicites)
# Règles (paramétrables en tête de script) :
#  - déséquilibre **structurel** : |solde net par jour| / capacité >= THETA_DAY (toutes périodes confondues) ;
#  - déséquilibre de **pointe** : même rapport >= THETA_PERIOD sur le matin ou sur le soir ;
#  - priorité **haute** si PageRank de la station >= 75e centile de sa ville (station centrale) ou si le ratio dépasse 2 x le seuil ;
#  - couple source -> cible : le camion déplace des véhicules d'une station en SURPLUS vers une station en DÉFICIT ;
#    on retient d'abord la station dont un corridor (>= CORRIDOR_MIN trajets) alimente le déficit (les véhicules partis du déficit s'y accumulent),
#    sinon la plus proche (distance de Haversine), sinon un dépôt.

# %%
def haversine(a, b):
    p1, p2 = math.radians(a[0]), math.radians(b[0]); dl = math.radians(b[1] - a[1]); dp = p2 - p1
    h = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 6371 * 2 * math.asin(math.sqrt(h))


vmeta = vertices.toPandas().set_index("id")
pr_by_id = pr_pd.set_index("id")["pagerank"].to_dict() if pr_pd is not None else {}
pr_q75 = pr_pd.groupby("city")["pagerank"].quantile(.75).to_dict() if pr_pd is not None else {}
cp = corr_p.toPandas()
corr_trips = {(r.src, r.dst, r.period): r.nb_trips for r in cp.itertuples()}
corr_trips.update({(r.src, r.dst, "all"): r.nb_trips for r in corr.toPandas().itertuples()})
print(f"Station la plus centrale par ville (PageRank) : " + ", ".join(f"{c} {g.sort_values('pagerank').iloc[-1].id}" for c, g in pr_pd.groupby("city")))


def plan(scope, theta):
    d = bal_pd[bal_pd.period == scope]
    reco, trucks = [], []
    for city, g in d.groupby("city"):
        deficits = {r.id: [math.ceil(-r.net_jour), r.ratio] for r in g.itertuples() if r.ratio <= -theta and math.ceil(-r.net_jour) > 0}
        flagged = {r.id for r in g.itertuples() if r.ratio >= theta and math.ceil(r.net_jour) > 0}
        pool = {r.id: [math.floor(r.net_jour)] for r in g.itertuples() if r.net_jour >= 1}      # véhicules disponibles par jour
        for r in g.itertuples():
            if r.id in flagged: reco.append((city, scope, r.id, "delester", r.ratio, math.ceil(r.net_jour)))
        for did, (need, ratio) in sorted(deficits.items(), key=lambda kv: kv[1][1]):
            reco.append((city, scope, did, "reapprovisionner", ratio, need))
            while need > 0:
                cands = [s for s, v in pool.items() if v[0] > 0]
                via = {s: corr_trips.get((did, s, scope), 0) for s in cands}
                best = max(cands, key=lambda s: via[s]) if cands else None
                if best is not None and via[best] >= args.corridor_min:
                    motif = f"corridor {did}->{best} : {via[best]} trajets ({scope}) ; les véhicules partis du déficit s'accumulent au surplus"
                else:
                    near = [s for s in cands if s in flagged]
                    best = min(near, key=lambda s: haversine((vmeta.latitude[did], vmeta.longitude[did]), (vmeta.latitude[s], vmeta.longitude[s]))) if near else None
                    motif = (f"station en surplus la plus proche ({haversine((vmeta.latitude[did], vmeta.longitude[did]), (vmeta.latitude[best], vmeta.longitude[best])):.1f} km)"
                             if best else "")
                if best is None:
                    trucks.append((city, scope, "DEPOT", did, need, "aucune station en surplus exploitable dans la ville : approvisionnement depuis le dépôt")); need = 0
                else:
                    q = min(need, pool[best][0]); pool[best][0] -= q; need -= q
                    trucks.append((city, scope, best, did, q, motif))
    return reco, trucks


reco_all, trucks_all = [], []
for scope, theta in (("all", args.theta_day), ("matin", args.theta_period), ("soir", args.theta_period)):
    r, t = plan(scope, theta); reco_all += r; trucks_all += t
reco_df = pd.DataFrame(reco_all, columns=["city", "scope", "station", "action", "ratio", "quantite"])
trucks_df = pd.DataFrame(trucks_all, columns=["city", "scope", "source", "cible", "quantite", "motif"])
reco_df["pagerank"] = reco_df.station.map(pr_by_id)
reco_df["priorite"] = reco_df.apply(lambda r: "haute" if (r.pagerank is not None and not pd.isna(r.pagerank) and r.pagerank >= pr_q75.get(r.city, 9e9))
                                    or abs(r.ratio) >= 2 * (args.theta_day if r.scope == "all" else args.theta_period) else "normale", axis=1)
print(f"Seuils : structurel |ratio| >= {args.theta_day} ; pointe |ratio| >= {args.theta_period} ; corridor >= {args.corridor_min} trajets")
print(f"Stations à rééquilibrer : {len(reco_df)} lignes ({(reco_df.scope == 'all').sum()} structurelles) | camions proposés : {len(trucks_df)}")
print(reco_df[reco_df.scope == "all"].sort_values("ratio").head(8).to_string(index=False))
print(trucks_df.head(10).to_string(index=False))
prio = reco_df.set_index(["city", "scope", "station"]).priorite.to_dict()
for r in reco_df.itertuples():
    emit(r.city, "rebalancing_station", r.station, "", r.scope, r.action, r.ratio, details={"quantite_par_jour": int(r.quantite), "priorite": r.priorite, "pagerank": None if pd.isna(r.pagerank) else round(r.pagerank, 4)})
for r in trucks_df.itertuples():
    emit(r.city, "rebalancing_trucks", r.source, r.cible, r.scope, "quantite_par_jour", r.quantite, details={"motif": r.motif, "priorite_cible": prio.get((r.city, r.scope, r.cible), "normale")})

# %% [markdown]
# ## 7. Les scénarios injectés par producer.py sont-ils retrouvés ?

# %%
checks = []
scen_path = SCENARIOS_FILE if os.path.exists(SCENARIOS_FILE) else os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "scenarios.json")
if os.path.exists(scen_path):
    sc_ = json.load(open(scen_path, encoding="utf-8"))
    d = sc_["drain_station"]; row = bal_pd[(bal_pd.id == d) & (bal_pd.period == "all")].iloc[0]
    flagged = ((reco_df.station == d) & (reco_df.action == "reapprovisionner") & (reco_df.scope == "all")).any()
    checks.append(("station qui se vide", d, bool(flagged), f"solde net/jour = {row.net_jour}, ratio capacité = {row.ratio} (seuil -{args.theta_day})"))
    loop = set(sc_["tourist_loop"]); found = [tuple(json.loads(r.details)["stations"]) for r in lp.collect() if set(json.loads(r.details)["stations"]) == loop] if False else \
        [(r.a, r.b, r.c) for r in lp.collect() if {r.a, r.b, r.c} == loop]
    checks.append(("boucle touristique Marrakech", " -> ".join(sc_["tourist_loop"]), bool(found), f"boucle de 3 trouvée : {found[0] if found else 'non'}"))
    cr = [(c, x["residential"], x["business"]) for c, lst in sc_["commuter_corridors"].items() for x in lst]
    ok_m = sum(corr_trips.get((a, b, "matin"), 0) >= args.corridor_min for _, a, b in cr)
    ok_s = sum(corr_trips.get((b, a, "soir"), 0) >= args.corridor_min for _, a, b in cr)
    checks.append(("flux pendulaires (matin)", f"{len(cr)} corridors", ok_m == len(cr), f"{ok_m}/{len(cr)} corridors résidentiel->affaires retrouvés (>= {args.corridor_min} trajets)"))
    checks.append(("flux pendulaires (soir)", f"{len(cr)} corridors", ok_s == len(cr), f"{ok_s}/{len(cr)} corridors affaires->résidentiel retrouvés"))
    ft = silver.filter("status = 'FAULT_REPORTED'").groupBy("vehicle_id").count().orderBy(F.desc("count")).limit(2).collect()
    checks.append(("véhicule à pannes répétées", sc_["faulty_vehicle"], bool(ft) and ft[0].vehicle_id == sc_["faulty_vehicle"], f"top pannes : {[(r.vehicle_id, r['count']) for r in ft]}"))
else:
    print("data/scenarios.json absent (producer du professeur ?) : vérification automatique des scénarios ignorée.")
for name, target, ok, info in checks:
    print(f"  [{'OK' if ok else 'KO'}] {name} ({target}) : {info}")
    emit("ALL", "scenario_check", target, "", "", name, 1.0 if ok else 0.0, details={"detail": info})

# %%
for k, v in timings.items(): emit("ALL", "timing", "", "", "", f"graphframes:{k}", v)
schema = "city string, result_type string, station_id string, related_station_id string, period string, metric string, value double, rank int, details string"
res = spark.createDataFrame(out_rows, schema)
res.write.mode("overwrite").option("partitionOverwriteMode", "dynamic").partitionBy("city", "result_type").parquet(GRAPH_OUT)
print("Résultats GraphFrames écrits dans", GRAPH_OUT)
res.groupBy("result_type").count().orderBy("result_type").show(30, truncate=False)
gcheck = [{"ville": r.city, "sommets": r.sommets, "aretes": r.aretes, "trajets": r.trajets} for r in check.collect()]
top_rt = [r.asDict() for r in rt.orderBy((F.col("trips_ab") + F.col("trips_ba")).desc()).limit(3).collect()]
top_lp = [r.asDict() for r in lp.withColumn("min_trips", F.least("t1", "t2", "t3")).orderBy(F.desc("min_trips")).limit(3).collect()]
top_pd = [r.asDict() for r in pend.orderBy((F.col("trips_matin") + F.col("trips_soir")).desc()).limit(3).collect()]
top_co = [r.asDict() for r in corr.limit(5).collect()]
save_results("partie6_graphframes", {"graph_check": gcheck, "exemples": {"aller_retour": top_rt, "boucle3": top_lp, "pendulaire": top_pd, "corridors": top_co},
                                     "reco_structurelle": reco_df[reco_df.scope == "all"].sort_values("ratio").head(10).round(3).to_dict("records"),
                                     "camions_structurels": trucks_df[trucks_df.scope == "all"].head(10).to_dict("records"),
                                     "reco_pointe": {s: int(((reco_df.scope == s)).sum()) for s in ("matin", "soir")},"graphframes": HAVE_GF, "sommets": n_vertices, "orphelines": n_orphans, "boucles": int(n_loops), "jours": n_days,
                                     "allers_retours": rt.count(), "boucles_3": lp.count(), "pendulaires": pend.count(), "corridors": corr.count(),
                                     "stations_a_reequilibrer": int(len(reco_df)), "camions": int(len(trucks_df)), "timings": timings,
                                     "scenarios": [{"scenario": c[0], "cible": c[1], "ok": c[2], "detail": c[3]} for c in checks],
                                     "seuils": {"theta_day": args.theta_day, "theta_period": args.theta_period, "corridor_min": args.corridor_min, "min_motif_trips": MIN}})
