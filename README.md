# Pedali.ma - Plateforme Big Data (Projet Écosystème Big Data 2, EMSI 2026-2027)

Binôme : **Rim BRIDILA** et **Abdellah ELOUALI**

Chaîne : `producer.py -> Kafka (topic trips) -> Spark Structured Streaming -> MinIO (Bronze, Silver, Gold) -> GraphX / GraphFrames -> Parquet + tableau de bord`

| Partie | Contenu | Fichier |
|---|---|---|
| 1 | Cluster Docker, SparkSession, positionnement | `docker-compose.yml`, `notebooks/partie1_cluster.py` |
| 2 | Batch RDD | `notebooks/partie2_rdd.py` |
| 3 | DataFrames, Spark SQL, UDF, Catalyst | `notebooks/partie3_dataframes.py` |
| 4 | Structured Streaming depuis Kafka | `notebooks/partie4_streaming.py` |
| 5 | Pipeline Silver/Gold, fenêtres, Delta, reprise | `notebooks/partie5_pipeline.py` |
| 6 | Graphe : GraphFrames (PySpark), GraphX (Scala), comparaison, visualisation | `notebooks/partie6_graphframes.py`, `graphx/PedaliGraphX.scala`, `notebooks/partie6_compare_viz.py` |
| Bonus | Tableau de bord React local (lecture des résultats, sans toucher à Docker) | `frontend/` (voir §9) |

Chaque `.py` existe aussi en `.ipynb` (même code, ouvrable dans JupyterLab). Rapport, présentation et préparation de la soutenance : dossier `livrables/` (voir §6).

## Versions
| Composant | Version |
|---|---|
| Spark / PySpark | 3.5.3 (Scala 2.12.18, Java 17) |
| Kafka | 3.7.0 (KRaft, 1 broker, topic `trips` : 3 partitions) |
| Delta Lake | 3.2.0 (`delta-spark_2.12`) |
| GraphFrames | 0.8.3-spark3.5-s_2.12 |
| GraphX | inclus dans Spark 3.5.3 |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12` 3.5.3 + `kafka-clients` 3.4.1 |
| S3A / MinIO | `hadoop-aws` 3.3.4 + `aws-java-sdk-bundle` 1.12.262 |
| kafka-python (producer, supervision) | 2.0.2 |

Tous les jars sont téléchargés **dans l'image Docker** (`Dockerfile.spark`) : rien à ajouter au lancement. Équivalent en ligne de commande pour GraphFrames : `--packages graphframes:graphframes:0.8.3-spark3.5-s_2.12 --repositories https://repos.spark-packages.org`.

## 1. Prérequis
Docker Desktop (ou Docker Engine + Compose v2), **8 Go de RAM** et 15 Go de disque libres, accès Internet pour le premier build. Python 3 sur la machine hôte (uniquement pour générer les données).

## 2. Démarrage de la plateforme
```bash
docker compose up -d --build        # 1er build : plusieurs minutes
docker compose ps                   # kafka, minio, spark-master, 2 workers, jupyter "running" ; kafka-init et minio-init terminent seuls
```
| Interface | URL |
|---|---|
| Spark Master (2 Workers ALIVE attendus) | http://localhost:8080 |
| Spark UI du Driver (pendant qu'une application tourne) | http://localhost:4040 (onglets Jobs, Stages, Structured Streaming) |
| MinIO Console | http://localhost:9001 (`minioadmin` / `minioadmin123`) |
| JupyterLab | http://localhost:8888 |

`./scripts/start.sh` fait la même chose et affiche les vérifications de la Partie 1. Sous Windows, utiliser PowerShell avec les commandes `docker ...` de ce README, ou Git Bash pour les scripts `.sh`.

**Règle importante** : une application Spark prend tous les cœurs des Workers. Ne lancez qu'**une partie à la fois** (laissez finir ou `Ctrl-C` la précédente).

## 3. Données (Parties 2, 3 et 6)
```bash
python3 producer/producer.py --mode file --n 50000     # -> data/trips_history.jsonl, data/stations.json, data/scenarios.json
./scripts/upload_data.sh                               # -> MinIO : lake/bronze/history/ et lake/reference/
```
Si vous avez le `producer.py` du professeur, utilisez-le à la place : `data/stations.json` doit alors exister. **Si ses champs de `stations.json` diffèrent** de `station_id, name, city, district, zone_type, capacity, latitude, longitude`, adaptez `STATIONS_SCHEMA` dans `notebooks/common.py`. Sans `data/scenarios.json` (spécifique à notre producer), la Partie 6 saute simplement la vérification automatique des scénarios.

Alternative sans script : console MinIO -> bucket `lake` -> envoyer `trips_history.jsonl` dans `bronze/history/` et `stations.json` dans un dossier `reference/`.

## 4. Exécution partie par partie
```bash
docker exec -it jupyter python3 /workspace/notebooks/partie1_cluster.py        # Partie 1
docker exec -it jupyter python3 /workspace/notebooks/partie2_rdd.py            # Partie 2
docker exec -it jupyter python3 /workspace/notebooks/partie3_dataframes.py     # Partie 3 (écrit aussi silver/trips_history)
```
### Partie 4 - streaming
```bash
./scripts/start_producer.sh 20                    # 20 événements/s dans Kafka (arrêt : docker exec jupyter pkill -f producer.py)
docker exec -it jupyter python3 /workspace/notebooks/partie4_streaming.py --duration 180 --reset
```
Console : micro-batchs successifs, tableau par ville/statut (complete), fenêtres, lignes `[WATERMARK]` (verdict ACCEPTE/IGNORE des événements `T-LATE-*`). Bronze : `mc ls` ou console MinIO sur `lake/bronze/trips_raw/`. Les traces `InterruptedException` à l'arrêt sont normales.

### Partie 5 - pipeline, Delta, reprise
Démonstration complète (environ 12 min, producteur déjà lancé) :
```bash
./scripts/demo_part5.sh
```
Elle enchaîne : run 1 (3 min), arrêt, comptage, `kafka-consumer-groups.sh --describe`, 2 minutes sans pipeline, run 2 sur le même checkpoint (`REPRISE : startOffset ... IDENTIQUES`), comptage, vérification perte/doublon contre Kafka, `DESCRIBE HISTORY` du Gold Delta. À la main :
```bash
docker exec -it jupyter python3 /workspace/notebooks/partie5_pipeline.py --phase run --duration 180 --label run1 --reset
docker exec -it jupyter python3 /workspace/notebooks/partie5_pipeline.py --phase verify --label avant
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group pedali-silver
# contenu des offsets du checkpoint
docker run --rm --network pedali_default --entrypoint /bin/sh scnd/mc-mirror:RELEASE.2025-02-04T04-57-50Z -c "mc alias set l http://minio:9000 minioadmin minioadmin123 >/dev/null && mc cat l/lake/checkpoints/part5_silver/offsets/\$(mc ls l/lake/checkpoints/part5_silver/offsets | awk '{print \$NF}' | grep -E '^[0-9]+\$' | sort -n | tail -1)"
```
Les sessions closes n'apparaissent dans `gold/sessions_user/` qu'après environ 15 minutes de flux (watermark + inactivité) ; la console affiche une vue immédiate (`sessions_live`). Options : `--queries silver,kpi` pour alléger la machine.

### Partie 6 - graphes
```bash
docker exec -it jupyter python3 /workspace/notebooks/partie6_graphframes.py    # prépare, exporte les Parquet, GraphFrames, rééquilibrage
./scripts/run_graphx.sh                                                        # GraphX en Scala (spark-shell -i)
docker exec -it jupyter python3 /workspace/notebooks/partie6_compare_viz.py --city Marrakech   # comparaison, images, dashboard
```
Sorties : `lake/gold/graph_analysis/` (partitionné `city=.../result_type=...`, schéma unique `city, result_type, station_id, related_station_id, period, metric, value, rank, details`), `outputs/graph_<ville>.png`, `outputs/dashboard.html`. Le script GraphFrames accepte `--theta-day`, `--theta-period`, `--corridor-min`, `--min-motif-trips` (seuils du rééquilibrage). Source alternative : `--source clean` pour construire le graphe depuis le streaming (`silver/trips_clean`).

## 5. Captures et preuves à produire (liste de l'énoncé)
1. Spark Master UI, 2 Workers ALIVE - 2. DAG et stages (Spark UI, Parties 2 et 3) - 3. `explain(True)` (Partie 3) - 4. console avec plusieurs micro-batchs (Partie 4) - 5. `mc ls --recursive local/lake/` (Bronze, Silver, Gold) - 6. `DESCRIBE HISTORY` (sortie de `--phase verify`) - 7. `kafka-consumer-groups.sh --describe` - 8. Partie 6 : modèle du graphe, motif GraphFrames (aller-retour / boucle de 3), PageRank GraphX, liste de rééquilibrage, comparaison des degrés, exports Parquet (console MinIO sur `gold/graph_analysis`). Déposez-les dans `captures/` et ajoutez-les au rapport.

## 6. Rapport et livrables
Le dossier `livrables/` contient les documents rendus :

| Dossier | Contenu |
|---|---|
| `livrables/rapport/` | `Rapport_Pedali_Style_EMSI.pdf` (rapport complet), `Rapport_Pedali_10_pages.pdf` (version condensée), `sources_latex/` (`main.tex`, `rapport10.tex`, `assets/`) |
| `livrables/presentation/` | `Pedali_Soutenance.pptx` (15 diapositives) |
| `livrables/preparation/` | `Script_presentation.md` (texte à dire, 10 minutes), `Preparation_soutenance.md` (questions probables et réponses) |

Recompiler un rapport (XeLaTeX, deux passes) :
```bash
cd livrables/rapport/sources_latex
xelatex main.tex && xelatex main.tex          # ou rapport10.tex
```
Les notebooks écrivent `notebooks/results_*.json` ; les valeurs du rapport viennent d'une exécution sur le cluster. `scripts/build_report.py` (reportlab) est le générateur de rapport fourni au départ, conservé pour mémoire.

## 7. Dépannage
- `docker compose ps` : un service « exited » -> `docker compose logs <service>`. Workers absents sur :8080 -> attendre 20 s.
- « path does not exist » : fichier absent de MinIO (voir §3, chemins exacts).
- Streaming bloqué / « Initial job has not accepted any resources » : une autre application Spark tourne encore (http://localhost:8080 -> Running Applications).
- Panneau « KPI Gold » du tableau de bord vide (« Table Gold non lue ») : exécuter la Partie 5 avant, puis relancer `partie6_compare_viz.py`. Ce dépôt contient la correction : le script ouvre sa session Spark avec `get_spark(..., delta=True)`, sinon Delta n'est pas configuré et l'erreur `DELTA_CONFIGURE_SPARK_SESSION_WITH_EXTENSION_AND_CATALOG` apparaît.
- Repartir de zéro : `docker compose down -v` (supprime Kafka et MinIO), puis §2 et §3.
- Test sans Docker (développement) : variables `PEDALI_LOCAL`, `PEDALI_STREAM_DIR`, `PEDALI_GOLD_FORMAT=parquet` décrites en tête de `notebooks/common.py` ; `producer.py --mode drip` écrit un flux de fichiers à la place de Kafka.

## 8. Arborescence
```
docker-compose.yml  Dockerfile.spark  SOUTENANCE.md
producer/producer.py      générateur (file | kafka | drip), scénarios injectés
notebooks/                parties 1 à 6 (.py et .ipynb), common.py, results_*.json, export_frontend_kpi.py
graphx/PedaliGraphX.scala analyse GraphX
scripts/                  start.sh, upload_data.sh, start_producer.sh, demo_part5.sh, run_graphx.sh, build_report.py, py2ipynb.py
data/                     stations.json, scenarios.json (trips_history.jsonl généré, non versionné)
outputs/                  graph_*.png, dashboard.html     captures/  à remplir
frontend/                 tableau de bord React (Vite), seed-data/ = résultats mesurés
livrables/                rapport (PDF + sources LaTeX), présentation, préparation
```

## 9. Tableau de bord React (local)
Une page unique : indicateurs par fenêtre de 10 minutes, activité par ville, chiffre d'affaires par ville et par zone, stations les plus sollicitées, rééquilibrage à prévoir, santé du pipeline. Il lit des fichiers JSON : **aucun conteneur ni fichier Docker n'est modifié**.

Prérequis : Node.js 18 ou plus (`node -v`).
```powershell
cd frontend
npm install
npm run dev          # http://localhost:5173  (ou /?ville=Rabat)
```
- `npm run dev` lance d'abord `npm run sync`, qui assemble `frontend/public/data/pedali.json` à partir de `notebooks/results_partie*.json`, et à défaut de `frontend/seed-data/` (résultats mesurés sur le cluster). Le pied de page indique la source utilisée.
- Après avoir relancé une partie : `npm run sync` puis F5.
- KPI Gold à jour (facultatif, la Partie 5 doit avoir tourné) :
```powershell
docker exec -it jupyter python3 /workspace/notebooks/export_frontend_kpi.py --rows 48
cd frontend; npm run sync
```
- Version statique : `npm run build` (dossier `dist/`), puis `npm run preview`.
