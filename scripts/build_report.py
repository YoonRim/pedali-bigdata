#!/usr/bin/env python3
"""Génère Rapport_Pedali_Complet.pdf (Parties 1 à 6). Les tableaux et temps sont lus dans
notebooks/results_partie2.json et results_partie3.json (créés par l'exécution des notebooks).
Usage :  python3 scripts/build_report.py     (pip install reportlab)"""
import json, os
from reportlab.lib.pagesizes import A4
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, PageBreak
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib import colors
from reportlab.lib.units import cm
from reportlab.lib.enums import TA_JUSTIFY

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
def load(n):
    p = os.path.join(ROOT, "notebooks", f"results_{n}.json")
    return json.load(open(p, encoding="utf-8")) if os.path.exists(p) else {}
R2, R3 = load("partie2"), load("partie3")
R4, R5a, R5b = load("partie4"), load("partie5_run1"), load("partie5_run2")
V1, V2 = load("partie5_verify_avant"), load("partie5_verify_apres")
R6, R6c = load("partie6_graphframes"), load("partie6_comparaison")
TODO = "à relever"

out = os.path.join(ROOT, "Rapport_Pedali_Complet.pdf")
doc = SimpleDocTemplate(out, pagesize=A4, leftMargin=1.8*cm, rightMargin=1.8*cm, topMargin=1.4*cm,
    bottomMargin=1.2*cm, title="Pedali.ma - Jalon 1", author="Rim BRIDILA, Abdellah ELOUALI")
B=ParagraphStyle('b',fontName='Helvetica',fontSize=9,leading=11.6,alignment=TA_JUSTIFY,spaceAfter=3)
T=ParagraphStyle('t',fontName='Helvetica-Bold',fontSize=14.5,leading=17,textColor=colors.HexColor('#1F3A5F'),spaceAfter=1)
S=ParagraphStyle('s',fontName='Helvetica',fontSize=9,leading=11,textColor=colors.HexColor('#555555'),spaceAfter=5)
H=ParagraphStyle('h',fontName='Helvetica-Bold',fontSize=10.5,leading=13,textColor=colors.HexColor('#1F3A5F'),spaceBefore=5,spaceAfter=2)
C=ParagraphStyle('c',parent=B,fontSize=8.3,leading=10,alignment=0,spaceAfter=0)
CB=ParagraphStyle('cb',parent=C,fontName='Helvetica-Bold',textColor=colors.white)

s=[]
s.append(Paragraph("Pedali.ma - Partie 1 : Mise en place du cluster et positionnement",T))
s.append(Paragraph("Projet Écosystème Big Data 2 - 5ème année EMSI - 2026-2027 - Rim BRIDILA et Abdellah ELOUALI",S))

s.append(Paragraph("1. Déploiement réalisé",H))
s.append(Paragraph("Toute la plateforme est décrite dans un seul <font name='Courier'>docker-compose.yml</font> : Kafka 3.7 en mode KRaft (un broker, sans ZooKeeper), Spark 3.5.3 en mode standalone (1 Master et 2 Workers de 2 cœurs et 2 Go), MinIO (stockage S3) et un conteneur JupyterLab/PySpark. Deux conteneurs d'initialisation créent le topic <font name='Courier'>trips</font> (3 partitions) et le bucket <font name='Courier'>lake</font> avec l'arborescence bronze / silver / gold / checkpoints. Une même image Docker (Spark + Python + PySpark) sert au Master, aux Workers et à Jupyter, ce qui garantit la même version de Python côté Driver et Executors. La SparkSession est créée avec <font name='Courier'>master = spark://spark-master:7077</font> et l'<i>appName</i> <font name='Courier'>Pedali-Partie1</font>. Elle affiche la version 3.5.3 et <font name='Courier'>sc.defaultParallelism = 4</font> (2 Workers x 2 cœurs). L'interface du Master (port 8080) montre 2 Workers actifs et la console MinIO (port 9001) le bucket <font name='Courier'>lake</font>.",B))

data=[[Paragraph(x,CB) for x in ["Service","Rôle dans Pedali","Port"]]]
rows=[("kafka / kafka-init","Bus d'événements ; topic trips (3 partitions = parallélisme de lecture)","29092 (hôte)"),
("spark-master","Cluster Manager standalone : alloue les cœurs aux applications","7077 / 8080"),
("spark-worker-1, -2","Lancent les Executors qui traitent les partitions","8081 / 8082"),
("jupyter","Héberge le Driver PySpark (notebooks)","8888 / 4040"),
("minio / minio-init","Data lake S3 : couches Bronze, Silver, Gold et checkpoints","9000 / 9001")]
for r in rows: data.append([Paragraph(x,C) for x in r])
t=Table(data,colWidths=[3.4*cm,10.6*cm,3.4*cm])
t.setStyle(TableStyle([('BACKGROUND',(0,0),(-1,0),colors.HexColor('#1F3A5F')),('GRID',(0,0),(-1,-1),0.4,colors.HexColor('#AAAAAA')),
 ('ROWBACKGROUNDS',(0,1),(-1,-1),[colors.white,colors.HexColor('#F1F4F8')]),('VALIGN',(0,0),(-1,-1),'MIDDLE'),
 ('TOPPADDING',(0,0),(-1,-1),2),('BOTTOMPADDING',(0,0),(-1,-1),2)]))
s.append(t)

s.append(Paragraph("2. Rôle des composants Spark dans notre déploiement",H))
s.append(Paragraph("<b>Driver.</b> C'est le processus du notebook Jupyter : il exécute notre code PySpark, construit le plan logique (DAG) à partir des transformations, le découpe en stages et en tâches, puis planifie ces tâches et collecte les résultats des actions. Il héberge la Spark UI (port 4040) et doit rester joignable par les Executors, d'où les paramètres <font name='Courier'>spark.driver.host=jupyter</font> et les ports fixes 7078/7079.",B))
s.append(Paragraph("<b>Executors.</b> Ce sont des JVM lancées sur chaque Worker. Elles exécutent les tâches sur les partitions (par exemple, lire une partition du topic <font name='Courier'>trips</font>, filtrer, agréger), conservent les données en cache et envoient les résultats au Driver. Chaque Executor dispose de 1 Go et de 2 cœurs, soit 4 tâches en parallèle sur le cluster.",B))
s.append(Paragraph("<b>Cluster Manager.</b> Ici, le Master standalone (<font name='Courier'>spark://spark-master:7077</font>). Il ne traite aucune donnée : il suit les Workers disponibles et leur demande de démarrer les Executors de chaque application. En production, YARN ou Kubernetes pourraient jouer ce rôle sans changer le code.",B))
s.append(Paragraph("<b>SparkContext.</b> Point d'entrée du Driver vers le cluster, créé par la SparkSession. Il se connecte au Master, négocie les ressources, crée les RDD et diffuse les tâches aux Executors. Il fournit aussi <font name='Courier'>defaultParallelism</font> (4 ici) ; la SparkSession ajoute au-dessus l'API DataFrame/SQL et Structured Streaming.",B))

s.append(Paragraph("3. Deux limites de MapReduce/Hadoop corrigées par Spark",H))
s.append(Paragraph("<b>(a) Écritures disque entre chaque étape.</b> Un enchaînement MapReduce écrit sur HDFS le résultat de chaque job puis le relit. Or notre analyse enchaîne beaucoup d'étapes sur le même historique de trajets : filtre des trajets ENDED, chiffre d'affaires par ville, durée moyenne par ville et type de véhicule, top des stations. Surtout, les algorithmes itératifs de la Partie 6 (PageRank, composantes connexes) relisent le graphe à chaque itération. Spark garde les données en mémoire (<font name='Courier'>cache()</font>, RDD résilients avec lineage) et fusionne les transformations en un seul DAG, ce qui supprime ces allers-retours disque.",B))
s.append(Paragraph("<b>(b) Absence de traitement en temps réel et API limitée au batch.</b> MapReduce ne sait traiter que des lots finis. Pedali doit suivre les trajets presque en direct (taux de pannes par fenêtre de 10 minutes, détection d'une station qui se vide, événements en retard et doublons). Spark Structured Streaming lit Kafka en micro-batchs avec le même moteur et les mêmes API DataFrame/SQL que le batch, et gère watermark, fenêtres et reprise par checkpoint. Un seul code et une seule plateforme couvrent donc le batch historique, le streaming et les graphes (GraphX, GraphFrames).",B))

s.append(PageBreak())
M = lambda x: Paragraph(x, C)
MB = lambda x: Paragraph(x, CB)
def grid(rows, widths, head=True):
    data = [[(MB if (head and i == 0) else M)(str(c)) for c in r] for i, r in enumerate(rows)]
    t = Table(data, colWidths=widths)
    st = [('GRID',(0,0),(-1,-1),0.4,colors.HexColor('#AAAAAA')),('VALIGN',(0,0),(-1,-1),'MIDDLE'),
          ('TOPPADDING',(0,0),(-1,-1),1.5),('BOTTOMPADDING',(0,0),(-1,-1),1.5),
          ('ROWBACKGROUNDS',(0,1),(-1,-1),[colors.white,colors.HexColor('#F1F4F8')])]
    if head: st.append(('BACKGROUND',(0,0),(-1,0),colors.HexColor('#1F3A5F')))
    t.setStyle(TableStyle(st)); return t
def t_(v, suffix=" s"): return f"{v}{suffix}" if v is not None else TODO
fmt = lambda x: f"{x:,.2f}".replace(",", " ")

# ------------------------------------------------------------------ PARTIE 2
s.append(Paragraph("Partie 2 - Traitement batch avec SparkCore (RDD)", T))
s.append(Paragraph("Historique de 50 000 événements (trips_history.jsonl dans lake/bronze/history/)", S))
s.append(Paragraph("<b>Démarche.</b> Le fichier est lu avec <font name='Courier'>sc.textFile()</font> et chaque ligne parsée par <font name='Courier'>json.loads</font> (les lignes invalides sont ignorées). Un <font name='Courier'>filter</font> garde les trajets ENDED. Le chiffre d'affaires par ville utilise <font name='Courier'>map</font> puis <font name='Courier'>reduceByKey</font>. La durée moyenne par (ville, type de véhicule) utilise <font name='Courier'>aggregateByKey</font> avec un accumulateur (somme, nombre), donc un seul passage. Le top 5 des stations de départ utilise <font name='Courier'>reduceByKey</font> puis <font name='Courier'>takeOrdered</font>.", B))

rev = [["Ville", "CA (MAD)"]] + [[c, fmt(v)] for c, v in R2.get("revenue_by_city", [])] if R2 else [["Ville", "CA (MAD)"], [TODO, ""]]
dur = [["Ville", "Type", "Durée moy. (s)"]] + [[c, v, d] for c, v, d in R2.get("avg_duration", [])] if R2 else [["Ville", "Type", "Durée moy. (s)"], [TODO, "", ""]]
top = [["Station de départ", "Trajets"]] + [[a, b] for a, b in R2.get("top5_start_stations", [])] if R2 else [["Station de départ", "Trajets"], [TODO, ""]]
outer = Table([[grid(rev, [2.4*cm, 2.8*cm]), grid(dur, [2.0*cm, 1.7*cm, 2.2*cm]), grid(top, [3.0*cm, 1.6*cm])]],
              colWidths=[5.8*cm, 6.2*cm, 5.4*cm])
outer.setStyle(TableStyle([('VALIGN',(0,0),(-1,-1),'TOP'),('LEFTPADDING',(0,0),(-1,-1),0),('RIGHTPADDING',(0,0),(-1,-1),4)]))
s.append(Spacer(1, 3)); s.append(outer); s.append(Spacer(1, 4))

st_rev = R2.get("stages_revenue"); nst = len(st_rev) if st_rev else "2"
s.append(Paragraph("<b>Lineage, transformations et actions.</b> <font name='Courier'>toDebugString()</font> affiche la chaîne de RDD : lecture du fichier, pipeline Python (parsing, filter, map), ShuffledRDD issu de aggregateByKey, puis mapValues. Les opérations <i>map, filter, reduceByKey, aggregateByKey, mapValues</i> sont des transformations lazy : elles ne font que construire le DAG. Les opérations <i>collect, count, takeOrdered</i> sont des actions : elles déclenchent un job.", B))
s.append(Paragraph(f"<b>DAG, stages et shuffle.</b> Le job du chiffre d'affaires par ville comporte {nst} stages (voir la Spark UI, onglet Stages et DAG Visualization). Le premier lit, parse, filtre et pré-agrège chaque partition (map-side combine de <font name='Courier'>reduceByKey</font>). Le second agrège après le shuffle. Ce shuffle est la frontière de stage : les valeurs de même clé (la ville) doivent se retrouver dans la même partition, donc les Executors écrivent leurs résultats partiels sur disque, puis les récupèrent par le réseau. Grâce à la pré-agrégation locale, seul un petit nombre de couples (ville, somme) circule, au lieu des 50 000 lignes.", B))
s.append(Paragraph("<b>Tolérance aux pannes.</b> Un RDD mémorise son lineage, c'est-à-dire la suite de transformations qui l'a produit à partir du fichier source. Si un Worker tombe et qu'une partition est perdue, Spark ne relance que les tâches de cette partition en rejouant la chaîne (relecture du bloc source, parsing, filtre), sans réplication des données intermédiaires. Pour les dépendances larges, les fichiers de shuffle perdus entraînent le recalcul du stage amont concerné. Remarque : l'historique contient environ 2 % de doublons, que la Partie 2 conserve conformément à l'énoncé (" + (f"{R2['ended_events']} événements ENDED pour {R2['ended_distinct_trips']} trajets distincts" if R2.get("ended_events") else "comptage à relever") + "). Ils sont supprimés dès la couche Silver.", B))

# ------------------------------------------------------------------ PARTIE 3
s.append(PageBreak())
s.append(Paragraph("Partie 3 - Spark SQL et DataFrames", T))
s.append(Paragraph("Schéma explicite, jointure avec le référentiel stations, UDF, couche Silver, plans Catalyst", S))
s.append(Paragraph("<b>Lecture et calculs.</b> Les trajets et le référentiel stations (400 stations) sont lus avec un schéma explicite (<font name='Courier'>StructType</font>), sans inférence : pas de passe supplémentaire sur les données et des types garantis (event_time en timestamp, montants en double). Le chiffre d'affaires par ville est recalculé avec l'API DataFrame (<font name='Courier'>groupBy/agg</font>) et en SQL (<font name='Courier'>createOrReplaceTempView</font> + <font name='Courier'>spark.sql</font>) : les deux donnent les mêmes valeurs que le RDD, et les deux requêtes sont compilées dans le même plan physique par Catalyst.", B))

zk = R3.get("zone_kpi")
if zk:
    top_z = sorted(zk, key=lambda r: -r[3])[:6]
    rows = [["Ville", "Type de zone", "Trajets", "CA (MAD)"]] + [[a, b, c, fmt(d)] for a, b, c, d in top_z]
    s.append(Paragraph("<b>Jointure trajets terminés x stations</b> (sur la station de départ), trajets et chiffre d'affaires par type de zone et par ville (6 premières lignes par CA, tableau complet dans le notebook) :", B))
    s.append(grid(rows, [3.2*cm, 4.2*cm, 2.4*cm, 3.2*cm]))
else:
    s.append(Paragraph("<b>Jointure trajets terminés x stations</b> : tableau par type de zone et par ville " + f"({TODO}).", B))
s.append(Spacer(1, 4))

s.append(Paragraph("<b>UDF vs fonctions natives.</b> L'UDF <font name='Courier'>trip_band(duration_s)</font> classe un trajet en court (< 10 min), moyen (10 à 30 min) ou long (> 30 min). La version <font name='Courier'>when/otherwise</font> est généralement plus performante : l'UDF Python est une boîte noire pour Catalyst (pas de pushdown ni de simplification d'expression), elle impose de sérialiser chaque ligne de la JVM vers un processus Python puis de renvoyer le résultat, et elle empêche la génération de code (<i>whole-stage codegen</i>). L'expression native reste dans la JVM, est optimisée par Catalyst et compilée avec le reste du stage.", B))

tim = [["Mesure (médiane de 3 exécutions)", "Temps"],
       ["CA par ville - RDD (Partie 2)", t_(R3.get("revenue_rdd_s", R2.get("revenue_rdd_s")))],
       ["CA par ville - DataFrame", t_(R3.get("revenue_df_s"))],
       ["CA par ville - Spark SQL", t_(R3.get("revenue_sql_s"))],
       ["Classement par durée - UDF Python", t_(R3.get("udf_s"))],
       ["Classement par durée - when/otherwise", t_(R3.get("when_s"))],
       [f"UDF Python, données x40 ({R3.get('big_rows', '?')} lignes)", t_(R3.get("udf_big_s"))],
       [f"when/otherwise, données x40", t_(R3.get("when_big_s"))]]
s.append(grid(tim, [8.5*cm, 3.0*cm])); s.append(Spacer(1, 4))

sil = (f"{R3['silver_rows']} lignes (brut : {R3['raw_rows']})" if R3.get("silver_rows") else TODO)
s.append(Paragraph(f"<b>Couche Silver.</b> Les événements sont nettoyés (clés non nulles), dédoublonnés sur (trip_id, status), enrichis (quartier et type de zone de la station de départ, trip_band, event_date) puis écrits en Parquet partitionné par <font name='Courier'>city</font> dans <font name='Courier'>lake/silver/trips_history/</font> : {sil}. Le partitionnement par ville permet de ne lire que les dossiers <font name='Courier'>city=...</font> utiles à une requête filtrée (partition pruning).", B))

s.append(Paragraph("<b>Plans avec explain(True).</b> <u>Plan logique</u> : l'arbre issu de la requête (Aggregate sur un Join entre le Filter status = 'ENDED' sur la lecture JSON des trajets et la lecture JSON des stations), puis le plan analysé où les colonnes et types sont résolus. <u>Plan optimisé par Catalyst</u> : le filtre est poussé au plus près de la source (le <i>PushedFilters</i> et le <i>ReadSchema</i> montrent aussi l'élagage des colonnes inutiles) et les valeurs nulles de la clé de jointure sont filtrées. <u>Plan physique</u> : la table stations (400 lignes, bien en dessous du seuil <font name='Courier'>spark.sql.autoBroadcastJoinThreshold</font> de 10 Mo) est diffusée, d'où un <b>BroadcastHashJoin</b> sans shuffle des trajets. En désactivant le broadcast, le plan devient un <b>SortMergeJoin</b> avec deux <i>Exchange hashpartitioning</i> et deux <i>Sort</i>, nettement plus coûteux. Les deux sorties sont dans le notebook ; en Spark 3.5 le plan affiché avant exécution commence par AdaptiveSparkPlan (AQE).", B))

cmp = [["Critère", "RDD", "DataFrame", "Dataset (Scala/Java)"],
       ["Typage", "Objets Python/JVM quelconques, aucun schéma", "Lignes avec schéma, erreurs de colonnes détectées à l'exécution", "Typé à la compilation (case class + Encoder)"],
       ["Optimisation", "Aucune : les lambdas sont opaques", "Catalyst (logique + physique) et Tungsten (format binaire hors tas, codegen)", "Idem DataFrame, avec lambdas typées moins optimisables"],
       ["Dans ce projet", f"CA par ville : {t_(R3.get('revenue_rdd_s', R2.get('revenue_rdd_s')))}", f"CA par ville : {t_(R3.get('revenue_df_s'))} (SQL : {t_(R3.get('revenue_sql_s'))})", "Non utilisé en PySpark (API Scala uniquement)"]]
s.append(Paragraph("<b>RDD, DataFrame et Dataset.</b> Pour les calculs structurés de Pedali (agrégations, jointures avec le référentiel, fenêtres plus tard), l'API DataFrame est celle à privilégier : Catalyst réordonne et simplifie le plan, Tungsten réduit l'empreinte mémoire et le coût de sérialisation, et en PySpark les opérations restent dans la JVM, alors que les lambdas d'un RDD s'exécutent dans des processus Python. <b>Lecture des mesures :</b> sur 50 000 lignes le temps est dominé par le démarrage des jobs, donc l'écart RDD/DataFrame n'est pas significatif (le RDD peut même être plus rapide car il évite la planification Catalyst et la lecture JSON typée). Le bénéfice de Catalyst/Tungsten se voit à grande échelle : sur les mêmes données multipliées par 40, l'UDF Python est nettement plus lente que l'expression native. Le RDD reste utile pour du parsing très spécifique ou un contrôle fin du partitionnement.", B))
s.append(grid(cmp, [2.6*cm, 4.2*cm, 5.6*cm, 5.0*cm]))
s.append(Spacer(1, 4))
s.append(Paragraph("<font size=8 color='#555555'>Captures jointes en annexe : Spark UI (DAG et stages des Parties 2 et 3), sortie de explain(True), arborescence Parquet de lake/silver/trips_history/ dans MinIO.</font>", B))

# ------------------------------------------------------------------ helpers Parties 4-6
def mv(R, q, k, suffix=""):
    v = R.get(q, {}).get(k) if isinstance(R.get(q), dict) else None
    return f"{v}{suffix}" if v is not None else TODO


def perf_table(R, queries):
    rows = [["Requête", "Micro-batchs", "Lignes lues", "Débit entrée (l/s)", "Débit traitement (l/s)", "Latence micro-batch méd. / p95 (ms)"]]
    for q in queries:
        d = R.get(q, {})
        rows.append([q, d.get("batches", TODO), d.get("lignes_lues", TODO), d.get("debit_entree_moy_lignes_s", TODO), d.get("debit_traitement_moy_lignes_s", TODO),
                     f"{d.get('latence_microbatch_ms_mediane', TODO)} / {d.get('latence_microbatch_ms_p95', TODO)}" if d else TODO])
    return grid(rows, [3.2*cm, 2.0*cm, 2.2*cm, 2.8*cm, 3.2*cm, 4.0*cm])


def origin_note(*Rs):
    modes = {R.get("_mode", "") for R in Rs if R}
    if any(m.startswith("local") for m in modes):
        return Paragraph("<font size=7.5 color='#8a4b00'>Mesures issues de l'exécution de référence en mode local[2] ; à remplacer par celles du cluster Docker "
                         "(relancer les notebooks puis <font name='Courier'>python3 scripts/build_report.py</font>).</font>", B)
    return Spacer(1, 1)


# ------------------------------------------------------------------ PARTIE 4
s.append(PageBreak())
s.append(Paragraph("Partie 4 - Structured Streaming depuis Kafka", T))
s.append(Paragraph("producer.py --mode kafka --rate 20 -> topic trips (3 partitions, clé = trip_id) -> Spark Structured Streaming", S))
s.append(Paragraph("<b>Réalisation.</b> Une seule application Spark (<font name='Courier'>partie4_streaming.py</font>) lit le topic avec <font name='Courier'>readStream.format(\"kafka\")</font>, convertit <font name='Courier'>value</font> en colonnes typées avec <font name='Courier'>from_json</font> et le schéma <font name='Courier'>StructType</font> de la Partie 3, et lance cinq requêtes en parallèle : (1) sink console en <i>append</i> ; (2) JSON brut dans <font name='Courier'>lake/bronze/trips_raw/</font> avec checkpoint dédié (charge utile <font name='Courier'>value</font> inchangée et métadonnées Kafka partition/offset/timestamp, pour pouvoir rejouer ou auditer) ; (3) comptage par ville et statut en <i>complete</i> ; (4) fenêtre de 10 minutes avec <i>watermark</i> de 10 minutes en <i>update</i> ; (5) un moniteur <font name='Courier'>foreachBatch</font> qui rejoue la règle du watermark et journalise le sort des événements en retard. " + f"Fichiers JSON écrits dans le Bronze : {R4.get('bronze_fichiers_json', TODO)}.", B))
s.append(perf_table(R4, ["console_raw", "bronze_raw", "counts_city_status", "window_watermark", "late_monitor"]))
s.append(Spacer(1, 3))
s.append(Paragraph("<b>Modèle source -> transformation -> sink.</b> Structured Streaming traite le flux comme une <b>table infinie</b> : chaque événement Kafka est une ligne ajoutée à une table sans fin, sur laquelle on écrit la même requête DataFrame/SQL qu'en batch. Spark exécute cette requête de façon incrémentale : à chaque déclenchement il lit les nouveaux offsets (source), applique les transformations en conservant l'état nécessaire (agrégats, déduplication) puis envoie le résultat au sink. Les offsets lus et l'état sont enregistrés dans le <i>checkpoint</i>, ce qui permet la reprise.", B))
s.append(Paragraph("<b>Micro-batch ou continu.</b> En mode <b>micro-batch</b> (<font name='Courier'>trigger(processingTime=\"10 seconds\")</font>, utilisé ici) Spark découpe le flux en petits lots traités comme des jobs batch : latence de quelques centaines de millisecondes à quelques secondes, garantie <i>exactly-once</i>, toutes les opérations disponibles (agrégations, fenêtres, jointures, déduplication, foreachBatch). Le mode <b>continu</b> (<font name='Courier'>trigger(continuous=\"1 second\")</font>, expérimental) lance des tâches longues qui traitent chaque événement dès son arrivée : latence d'environ 1 ms mais garantie <i>at-least-once</i> seulement, sources et sinks limités (Kafka, rate, console) et seulement des opérations de type map/filter, sans agrégation ni fenêtre. Nos besoins (fenêtres, déduplication, écritures transactionnelles) imposent le micro-batch ; une latence de 10 s est acceptable pour un tableau de bord d'exploitation.", B))
s.append(Paragraph("<b>Modes de sortie.</b> <i>append</i> : seules les nouvelles lignes, définitives, sont émises (requêtes sans agrégation, ou agrégations avec watermark une fois la fenêtre close) - utilisé pour la console brute et le Bronze. <i>update</i> : seules les lignes dont la valeur a changé depuis le dernier batch - utilisé pour les fenêtres et les KPI. <i>complete</i> : tout le résultat est réémis à chaque batch, réservé aux agrégations et à un état de taille bornée - utilisé pour le tableau par ville et statut (20 groupes).", B))
s.append(Paragraph("<b>Watermark de 10 minutes.</b> Le watermark vaut <i>max(event_time vu aux batchs précédents) - 10 min</i>. Une fenêtre est finalisée et son état purgé dès que le watermark atteint sa fin ; un événement n'est <b>ignoré</b> que si sa fenêtre est déjà fermée, sinon il met la fenêtre à jour même s'il est en retard. Exemple pour un événement arrivant avec 15 minutes de retard quand le plus récent event_time vu est 10:47:00 (watermark 10:37:00) : l'événement daté 10:32:00 appartient à la fenêtre [10:30, 10:40), qui finit à 10:40 &gt; 10:37 : elle est encore ouverte, il est <b>compté</b> ; un événement à 10:22:00 (25 min de retard) appartient à [10:20, 10:30), fermée depuis que le watermark a dépassé 10:30 : il est <b>ignoré</b> par l'agrégation (mais reste dans le Bronze). Le producer émet exprès des événements <font name='Courier'>T-LATE-*</font> (retards de 15, 5 puis 25 min) et le moniteur journalise le verdict de chacun.", B))
ex = (R4.get("watermark_evenements_en_retard") or {}).get("exemples") or []
if ex:
    s.append(Paragraph("<font name='Courier' size=7>" + "<br/>".join(x.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")[:230] for x in ex[:3]) + "</font>", B))
else:
    s.append(Paragraph("<font size=8 color='#555555'>Extrait réel des logs du moniteur ([WATERMARK] ... IGNORE / ACCEPTE) : " + TODO + ".</font>", B))

# ------------------------------------------------------------------ PARTIE 5
s.append(PageBreak())
s.append(Paragraph("Partie 5 - Pipeline de production Spark-Kafka (Bronze, Silver, Gold)", T))
s.append(Paragraph("Dédoublonnage, enrichissement, fenêtres, Delta Lake, reprise après arrêt, exactly-once", S))
lay = [["Sortie", "Format / mode", "Contenu"],
       ["silver/trips_clean/", "Parquet, append, partitionné par city et event_date", "Événements dédoublonnés, enrichis (district, zone_type, trip_band)"],
       ["gold/kpi_city_10min/", "Delta Lake, MERGE par (city, window_start)", "Fenêtre tumbling 10 min : trajets terminés, CA, durée moyenne"],
       ["gold/rates_city_sliding/", "Delta Lake, MERGE", "Fenêtre 10 min glissant de 5 min : taux de pannes et d'annulation"],
       ["gold/sessions_user/", "Parquet, append", "session_window (inactivité 5 min) par user_id : durée, trajets enchaînés"],
       ["checkpoints/part5_*", "Offsets, commits, état", "Un checkpoint par requête"]]
s.append(grid(lay, [4.0*cm, 6.0*cm, 7.4*cm]))
s.append(Spacer(1, 3))
s.append(Paragraph("<b>Nettoyage et déduplication.</b> Le flux est typé, puis <font name='Courier'>withWatermark(\"event_time\",\"10 minutes\")</font> et <font name='Courier'>dropDuplicatesWithinWatermark([\"trip_id\",\"status\"])</font> (Spark 3.5). Un <font name='Courier'>dropDuplicates([\"trip_id\",\"status\"])</font> classique garderait en état toutes les clés vues pour toujours, car le watermark ne purge l'état que si la colonne d'événement fait partie de la clé ; la variante <i>WithinWatermark</i> applique la même clé métier et utilise le watermark pour borner l'état (les doublons arrivent à quelques secondes d'écart). <b>Enrichissement :</b> jointure stream-static avec le référentiel stations (diffusé, 400 lignes) sur la station de départ pour ajouter district et type de zone, puis <font name='Courier'>trip_band</font> en expression native.", B))
s.append(Paragraph("<b>Fenêtres.</b> <i>Tumbling</i> (10 min, sans chevauchement) pour le volume de trajets terminés, le CA et la durée moyenne. <i>Sliding</i> (10 min, pas de 5 min : chaque événement est compté dans deux fenêtres) pour le taux de pannes = FAULT_REPORTED / nombre d'événements de la fenêtre et le taux d'annulation = CANCELLED / événements, par ville. <i>Session</i> : <font name='Courier'>session_window(event_time, \"5 minutes\")</font> regroupe par utilisateur les événements séparés de moins de 5 min ; on en tire durée de session et nombre de trajets enchaînés (comptage des RESERVED). Spark interdit le mode <i>update</i> pour les sessions : on écrit en <i>append</i> les sessions closes (délai d'environ 15 min = watermark + inactivité) et on affiche en console, en <i>complete</i>, une vue immédiate des sessions en cours.", B))
s.append(Paragraph("<b>Sink Gold Delta.</b> Un sink Delta natif n'accepte que append/complete, donc les fenêtres n'apparaîtraient qu'après fermeture (au moins 10 min). Nous utilisons <font name='Courier'>foreachBatch</font> avec un <b>MERGE</b> sur (city, window_start) en mode <i>update</i> : les KPI sont visibles dès le premier batch et rejouer un micro-batch redonne le même état, donc le sink est idempotent. La table est relue en batch et <font name='Courier'>DESCRIBE HISTORY</font> liste une version par MERGE" + (f" ({V2.get('gold_versions', TODO)} versions après le second run)." if V2 else f" ({TODO})."), B))
s.append(perf_table(R5a, ["silver", "kpi", "rates", "sessions", "sessions_live"]))
s.append(Spacer(1, 4))
s.append(Paragraph("<b>Reprise après arrêt, offsets et consumer groups.</b> Protocole : run 1, arrêt, comptage ; le producer continue 2 minutes ; run 2, comptage. Spark ne valide pas ses offsets dans Kafka : la source de vérité est le <b>checkpoint</b> (dossier <font name='Courier'>offsets/</font> = plan du batch, <font name='Courier'>commits/</font> = batch terminé). Un consumer group affiché par <font name='Courier'>kafka-consumer-groups.sh --describe</font> ne reflète donc rien sans action de notre part ; nous avons ajouté un <i>listener</i> de supervision qui reporte les endOffsets traités dans le groupe <font name='Courier'>pedali-silver</font>, ce qui donne CURRENT-OFFSET et LAG par partition, à comparer avec le checkpoint (les deux doivent coïncider).", B))
rs = V2.get("checkpoint_offsets") or TODO
rep = [["Mesure", "Après run 1 (avant)", "Après run 2 (après)"],
       ["Lignes Silver", V1.get("silver_lignes", TODO), V2.get("silver_lignes", TODO)],
       ["Doublons (trip_id, status) dans Silver", V1.get("silver_doublons_trip_id_status", TODO), V2.get("silver_doublons_trip_id_status", TODO)],
       ["Dernier batch commité / offsets du checkpoint", f"{V1.get('checkpoint_dernier_batch_commite', TODO)} / {V1.get('checkpoint_offsets', TODO)}", f"{V2.get('checkpoint_dernier_batch_commite', TODO)} / {rs}"],
       ["startOffset du 1er batch du run 2 = endOffset final du run 1 ?", "-", str((R5b.get("reprise") or {}).get("reprise_exacte", TODO))],
       ["Kafka : messages / distincts jusqu'au checkpoint", f"{V1.get('kafka_messages_lus', TODO)} / {V1.get('kafka_evenements_distincts', TODO)}", f"{V2.get('kafka_messages_lus', TODO)} / {V2.get('kafka_evenements_distincts', TODO)}"],
       ["Absents du Silver : trop en retard / inexpliqués", f"{V1.get('absents_car_trop_en_retard', TODO)} / {V1.get('absents_inexpliques', TODO)}", f"{V2.get('absents_car_trop_en_retard', TODO)} / {V2.get('absents_inexpliques', TODO)}"]]
s.append(grid(rep, [6.8*cm, 5.3*cm, 5.3*cm]))
s.append(Spacer(1, 3))
s.append(Paragraph("<b>Exactly-once.</b> Trois conditions : (1) <b>source rejouable</b> : Kafka conserve les messages et Spark sait relire exactement l'intervalle d'offsets [début, fin) d'un batch ; (2) <b>checkpoint</b> : avant de traiter, Spark écrit dans <font name='Courier'>offsets/</font> le plan du batch (write-ahead log) et, une fois le batch écrit, dans <font name='Courier'>commits/</font> ; au redémarrage il rejoue un batch planifié non commité avec les mêmes offsets et restaure l'état d'agrégation ; (3) <b>sink idempotent ou transactionnel</b> : le sink fichier (Parquet) enregistre les fichiers de chaque batch dans un journal <font name='Courier'>_spark_metadata</font>, donc un batch rejoué n'ajoute pas de doublon ; Delta est transactionnel et notre MERGE est idempotent. Le <b>sink console</b> n'offre pas cette garantie : il n'écrit rien de durable, n'est pas transactionnel et ne peut pas dédoublonner un batch rejoué (il réaffiche simplement), il sert au débogage. Les événements trop en retard (au-delà du watermark) sont écartés volontairement : c'est une règle métier, pas une perte.", B))

# ------------------------------------------------------------------ PARTIE 6
s.append(PageBreak())
s.append(Paragraph("Partie 6 - Analyse de graphes : GraphFrames (PySpark) et GraphX (Scala)", T))
s.append(Paragraph("Réseau orienté stations - trajets, centralité, motifs, soldes nets et rééquilibrage", S))
gc = R6.get("graph_check") or []
s.append(Paragraph("<b>Modèle.</b> <u>Sommets</u> = stations : <font name='Courier'>id</font> (station_id), name, city, district, zone_type, capacity, latitude, longitude. <u>Arêtes</u> TRIP orientées : <font name='Courier'>src, dst</font>, <font name='Courier'>period</font> (matin 5h-10h, soir 17h-22h, journee sinon, heure du Maroc), nb_trips, avg_duration_s, avg_distance_km, agrégées par (src, dst, period) à partir de la couche Silver (trajets ENDED dédoublonnés). Un graphe « par couple » (somme des périodes) sert aux motifs, au PageRank et aux degrés ; le graphe « par période » sert aux soldes nets. Les arêtes orphelines (extrémité absente des sommets) sont exclues (" + f"{R6.get('orphelines', TODO)} trouvée(s)" + ") et les boucles départ = arrivée sont traitées à part (" + f"{R6.get('boucles', TODO)} trajets" + "). Les mêmes tables sont exportées en Parquet (<font name='Courier'>gold/graph_input/</font>) pour GraphX.", B))
if gc:
    s.append(grid([["Ville", "Sommets", "Arêtes (src, dst)", "Trajets"]] + [[g["ville"], g["sommets"], g["aretes"], g["trajets"]] for g in gc], [3.2*cm, 2.6*cm, 3.6*cm, 2.6*cm]))
s.append(Spacer(1, 3))
ex6 = R6.get("exemples", {})
lp0 = (ex6.get("boucle3") or [{}])[0]; rt0 = (ex6.get("aller_retour") or [{}])[0]
s.append(Paragraph(f"<b>Motifs GraphFrames (find).</b> Allers-retours <font name='Courier'>(a)-[e1]-&gt;(b); (b)-[e2]-&gt;(a)</font> : {R6.get('allers_retours', TODO)} (par ex. {rt0.get('a', '?')} / {rt0.get('b', '?')} : {rt0.get('trips_ab', '?')} et {rt0.get('trips_ba', '?')} trajets). Boucles de trois stations <font name='Courier'>(a)-[]-&gt;(b); (b)-[]-&gt;(c); (c)-[]-&gt;(a)</font> : {R6.get('boucles_3', TODO)} ; la plus fréquente est {lp0.get('a', '?')} -&gt; {lp0.get('b', '?')} -&gt; {lp0.get('c', '?')} ({lp0.get('min_trips', '?')} trajets sur chaque arête). Allers-retours pendulaires (matin a-&gt;b puis soir b-&gt;a) : {R6.get('pendulaires', TODO)}. Corridors &gt;= {(R6.get('seuils') or {}).get('corridor_min', 20)} trajets : {R6.get('corridors', TODO)}. Les arêtes retenues pour find() ont au moins {(R6.get('seuils') or {}).get('min_motif_trips', 5)} trajets (sinon l'espace des motifs explose). Le script contrôle que find() donne exactement le même nombre de motifs qu'une auto-jointure SQL. Les degrés sont calculés sans poids (<font name='Courier'>inDegrees/outDegrees</font>) et pondérés par le nombre de trajets avec <font name='Courier'>aggregateMessages</font>. Le <b>solde net</b> (arrivées - départs) est calculé par station et par période puis rapporté au jour et à la capacité.", B))
s.append(Paragraph("<b>Seuils de rééquilibrage (explicites).</b> Déséquilibre <i>structurel</i> : |solde net par jour| / capacité &gt;= " + f"{(R6.get('seuils') or {}).get('theta_day', 0.15)}" + " (toutes périodes) ; déséquilibre de <i>pointe</i> : même rapport &gt;= " + f"{(R6.get('seuils') or {}).get('theta_period', 0.30)}" + " sur le matin ou le soir ; priorité <i>haute</i> si PageRank &gt;= 75e centile de la ville ou ratio &gt;= 2 x seuil. Un camion déplace des véhicules d'une station en <b>surplus</b> vers une station en <b>déficit</b> ; on choisit d'abord la station qu'alimente un corridor fréquent au départ du déficit (les véhicules partis s'y accumulent), sinon la plus proche (Haversine), sinon le dépôt.", B))
rc = R6.get("reco_structurelle") or []
tk = R6.get("camions_structurels") or []
if rc:
    s.append(grid([["Ville", "Station", "Action", "Solde net/jour / capacité", "Qté / jour", "Priorité"]] +
                  [[r["city"], r["station"], r["action"], r["ratio"], r["quantite"], r["priorite"]] for r in rc[:6]], [2.6*cm, 2.6*cm, 3.2*cm, 4.0*cm, 2.0*cm, 2.2*cm]))
    s.append(Spacer(1, 3))
    s.append(grid([["Source (prélever)", "Cible (livrer)", "Qté / jour", "Motif"]] + [[r["source"], r["cible"], r["quantite"], r["motif"]] for r in tk[:5]], [2.8*cm, 2.8*cm, 1.8*cm, 10.0*cm]))
    s.append(Paragraph(f"Déséquilibres de pointe détectés : {(R6.get('reco_pointe') or {}).get('matin', TODO)} stations le matin, {(R6.get('reco_pointe') or {}).get('soir', TODO)} le soir (liste complète : <font name='Courier'>gold/graph_analysis/result_type=rebalancing_*</font>).", B))
sc6 = R6.get("scenarios") or []
if sc6:
    s.append(Paragraph("<b>Scénarios injectés par producer.py retrouvés.</b>", B))
    s.append(grid([["Scénario", "Cible", "Verdict", "Preuve"]] + [[c["scenario"], c["cible"], "OK" if c["ok"] else "KO", c["detail"]] for c in sc6], [3.6*cm, 3.2*cm, 1.7*cm, 8.9*cm]))
s.append(Spacer(1, 4))
t3 = R6c.get("top3_pagerank_graphx") or []
cc6 = R6c.get("composantes_par_ville") or {}
sp6 = R6c.get("plus_courts_chemins") or []
s.append(Paragraph("<b>GraphX (Scala, API RDD).</b> <font name='Courier'>PedaliGraphX.scala</font> relit les Parquet, attribue à chaque station un <font name='Courier'>VertexId</font> (Long) unique (indice dans la liste triée des identifiants), construit <font name='Courier'>Graph(verticesRDD, edgesRDD)</font> avec un attribut de trajets sur les arêtes, puis calcule <font name='Courier'>degrees</font>, <font name='Courier'>staticPageRank(10, 0.15)</font> (et <font name='Courier'>pageRank(tol)</font> en version convergente), <font name='Courier'>connectedComponents</font> et <font name='Courier'>ShortestPaths</font> vers deux gares de référence (gares principales de Casablanca et Rabat). " + f"Composantes connexes par ville : {(', '.join(f'{k} {v}' for k, v in cc6.items())) if cc6 else TODO} (chaque ville forme un sous-réseau isolé, aucun trajet ne relie deux villes). " + ("Plus courts chemins (en trajets, dans le sens des trajets) : " + " ; ".join(f"vers {x['gare']} : {x['stations_atteignant']} stations, distance moyenne {x['distance_moyenne']}, max {x['distance_max']}" for x in sp6) + "." if sp6 else ""), B))
if t3:
    s.append(grid([["Ville", "Rang", "Station", "Zone", "PageRank"]] + [[x["ville"], x["rang"], x["station"], x["zone"], x["pagerank"]] for x in t3[:8]], [3.0*cm, 1.4*cm, 3.0*cm, 4.2*cm, 2.4*cm]))
s.append(Spacer(1, 3))
c1 = R6c.get("pagerank_graphx_vs_oracle") or R6c.get("pagerank_graphx_vs_gf") or R6c.get("pagerank_graphx_vs_df") or {}
dg = R6c.get("degres_in_degree_identiques_pct", None)
s.append(Paragraph(f"<b>Comparaison sur un même sous-graphe ({R6c.get('ville', TODO)}).</b> Degrés (entrants, sortants, pondérés) : identiques pour {dg if dg is not None else TODO} % des stations entre GraphX et GraphFrames. PageRank (10 itérations, reset 0,15) : écart absolu maximal {('%.1e' % c1['ecart_max']) if c1 else TODO}, corrélation de Spearman {c1.get('spearman', TODO)}, {c1.get('top10_communs', TODO)}/10 stations communes dans le top 10 ; un PageRank NumPy écrit indépendamment (qui reproduit la normalisation finale de GraphX) donne les mêmes valeurs. Ce n'est pas un hasard : <font name='Courier'>GraphFrame.pageRank</font> appelle l'implémentation GraphX. <b>API :</b> GraphX manipule des RDD de <font name='Courier'>(VertexId, attribut)</font> et d'<font name='Courier'>Edge</font> en Scala (typage fort, algorithmes Pregel) mais exige des identifiants numériques ; GraphFrames travaille sur des DataFrames à identifiants texte, avec motifs <font name='Courier'>find()</font> en langage déclaratif et jointures SQL, mais convertit vers GraphX pour PageRank et composantes (surcoût de conversion). <b>Temps</b> : GraphX " + ", ".join(f"{t['etape'].replace('gx_', '')} {t['value']} s" for t in (R6c.get('timings') or []) if t['moteur'] == 'graphx' and 'convergence' not in t['etape']) + f" ; GraphFrames : {TODO} (cluster).", B))
low = (R6c.get("pagerank_le_plus_bas") or [{}])[0]
s.append(Paragraph(f"<b>Ce que mesure la centralité, et ses limites.</b> Le PageRank mesure l'<i>attractivité</i> d'une station (elle reçoit des trajets de stations elles-mêmes attractives) et, par la pondération 1/degré sortant, un rôle de correspondance (hub vers lequel convergent des flux). Il ne dit rien du déséquilibre : la station la moins bien classée de la ville, {low.get('station', '?')} (PageRank {low.get('pagerank', '?')}, le minimum théorique 0,15), est justement celle qui se vide, car elle ne reçoit aucun trajet ; c'est la plus urgente à réapprovisionner. D'où l'usage conjoint du solde net. Autres limites : le PageRank ignore le poids des arêtes (nombre de trajets) et le temps (un corridor du matin pèse comme un corridor de nuit), il suppose un graphe stable alors que l'offre de véhicules change, les données sont synthétiques sur 14 jours, les boucles (départ = arrivée) sortent du graphe, et un seuil de fréquence fixe favorise les grandes villes.", B))
s.append(Paragraph("<b>Versions et lancement.</b> Spark 3.5.3, Scala 2.12.18 (celui de Spark 3.5.3), Java 17, GraphFrames <font name='Courier'>0.8.3-spark3.5-s_2.12</font> (compatible Spark 3.5 / Scala 2.12). Package : le jar est téléchargé dans l'image Docker (<font name='Courier'>Dockerfile.spark</font>) et son module Python est ajouté au PYTHONPATH ; équivalent en ligne de commande : <font name='Courier'>--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 --repositories https://repos.spark-packages.org</font>. GraphX est inclus dans Spark (pas de dépendance). Lancement Scala : <font name='Courier'>./scripts/run_graphx.sh</font> (= <font name='Courier'>spark-shell --master spark://spark-master:7077 -i graphx/PedaliGraphX.scala</font>). Exports : <font name='Courier'>gold/graph_analysis/</font> partitionné par city et result_type ; visualisation et tableau de bord : <font name='Courier'>outputs/</font>.", B))
s.append(origin_note(R2, R3, R6, R6c))
doc.build(s)
print("Rapport écrit :", out)
