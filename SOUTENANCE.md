# Soutenance (10 minutes) - plan et réponses aux questions probables

## Déroulé conseillé
1. **(1 min)** Architecture : `producer -> Kafka -> Spark Streaming -> MinIO Bronze/Silver/Gold -> GraphX/GraphFrames`. Montrer http://localhost:8080 (2 Workers) et la console MinIO.
2. **(4 min)** Démo streaming : producteur lancé (`./scripts/start_producer.sh`), Partie 4 en console (micro-batchs, ligne `[WATERMARK]` d'un `T-LATE`), puis Partie 5 : Silver partitionné, Gold Delta, `DESCRIBE HISTORY`, et la preuve de reprise (`REPRISE : ... IDENTIQUES`, 0 doublon, offsets du checkpoint comparés à `kafka-consumer-groups`).
3. **(4 min)** Graphes : `outputs/graph_Casablanca.png` (station qui se vide, paires pendulaires), motif GraphFrames (boucle touristique de Marrakech), PageRank GraphX, liste de rééquilibrage, tableau de scénarios retrouvés.
4. **(1 min)** Limites et ouverture.

**À préparer avant** : tout est déjà démarré, données chargées, Partie 3 exécutée (le graphe lit `silver/trips_history`), producteur arrêté puis relancé en direct. Ne lancer qu'une application Spark à la fois.

## Questions probables
- **Pourquoi Spark plutôt que MapReduce ?** Données gardées en mémoire entre étapes (PageRank itératif), un seul moteur pour batch, streaming et graphes.
- **Que devient un événement en retard de 15 min avec un watermark de 10 min ?** Il est ignoré seulement si sa fenêtre est déjà fermée (fin de fenêtre <= watermark) ; sinon il met la fenêtre à jour. Le moniteur de la Partie 4 le montre cas par cas.
- **Pourquoi `dropDuplicatesWithinWatermark` ?** Avec `dropDuplicates(["trip_id","status"])` seul, l'état de déduplication ne serait jamais purgé car `event_time` n'est pas dans la clé ; la variante Spark 3.5 utilise le watermark pour borner l'état.
- **Comment garantissez-vous l'exactly-once ?** Source rejouable (offsets Kafka), checkpoint (offsets planifiés puis commités), sink idempotent (journal `_spark_metadata` pour Parquet, MERGE pour Delta). La console n'est pas idempotente.
- **Spark commit-il les offsets dans Kafka ?** Non : la vérité est dans le checkpoint. Un listener reporte les endOffsets dans le groupe `pedali-silver` pour la supervision du lag.
- **Pourquoi MERGE et pas le sink Delta direct ?** Un sink Delta natif refuse le mode update : les fenêtres n'apparaîtraient qu'après fermeture. Le MERGE par (city, window_start) montre les KPI tout de suite et reste idempotent.
- **Pourquoi pas le mode continu ?** Pas d'agrégation, ni fenêtre, ni déduplication ; at-least-once seulement.
- **PageRank GraphX et GraphFrames sont-ils identiques ?** Accord attendu : GraphFrames appelle GraphX (écart ~1e-15). Le contrôle indépendant est un PageRank NumPy, qui reproduit la normalisation finale de GraphX.
- **La station la plus critique est-elle la plus centrale ?** Non : la station qui se vide a le PageRank minimal (elle ne reçoit rien) ; le PageRank mesure l'attractivité, le solde net mesure le besoin de rééquilibrage.
- **Limites ?** Données synthétiques sur 14 jours, PageRank non pondéré et sans dimension temporelle, seuils fixes, petits fichiers Parquet à cause des micro-batchs de 10 s (compaction nécessaire en production), un seul broker Kafka.
