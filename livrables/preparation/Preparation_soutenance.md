# Pedali - Préparation de la soutenance


Ce guide couvre ce que vous avez mesuré sur votre cluster et ce que vous devez savoir dire, y compris ce qui n’a pas marché. Un professeur strict teste surtout trois choses : que vous comprenez ce que vous montrez, que vous connaissez les limites de vos résultats, et que vous ne prétendez pas plus que ce que vous avez mesuré.

## 1. Comment aborder la soutenance

- **Dites « nous avons mesuré » seulement pour ce que vous avez mesuré.** Pour le reste, dites « vraisemblablement » ou « nous n’avons pas isolé la cause ». Exemple : RDD plus rapide que DataFrame sur 50 000 lignes. Le chiffre est mesuré, l’explication ne l’est pas.
- **Annoncez vos limites avant qu’on vous les reproche.** Panneau KPI Gold vide, latences de 28 s, données synthétiques : le dire vous-mêmes montre de la maîtrise.
- **Répondez en trois temps** : la réponse en une phrase, le pourquoi, puis le chiffre qui le prouve.
- **Si vous ne savez pas, dites-le** et proposez comment vous le vérifieriez. Inventer est la pire option.
- **Répartissez-vous les parties** avec Abdellah : chacun doit pouvoir répondre sur toutes les parties, car le professeur interroge librement.

## 2. Plan des 10 minutes

| Minutes | Diapositives | Message à faire passer |
| --- | --- | --- |
| 0 à 1 | 1 à 2 | Le problème : un flux d’événements à traiter en continu |
| 1 à 2 | 3 | L’architecture : Kafka, Spark, MinIO en trois couches, graphes |
| 2 à 4 | 4 et 5 | Batch : trois APIs, un plan Catalyst, ce qui coûte cher |
| 4 à 6 | 6 à 8 | Streaming et exactly-once, avec la preuve de la reprise |
| 6 à 8 | 9 à 11 | Graphes : motifs, rééquilibrage, GraphX contre GraphFrames |
| 8 à 10 | 12 à 14 | Limites assumées, conclusion, questions |

**Astuce :** la diapositive 8 (reprise sans doublon) et la diapositive 11 (deux moteurs concordent) sont vos meilleures preuves. Insistez dessus.

## 3. Contexte et architecture

**Pourquoi Kafka entre le générateur et Spark ?**\
Kafka découple la production de la consommation et conserve les messages avec leurs offsets. C’est ce qui rend la reprise possible : après un arrêt, Spark relit depuis le dernier offset validé. Votre preuve : les offsets de reprise {2 : 8304, 1 : 8551, 0 : 8555} sont identiques à ceux du dernier batch du run 1.

**Pourquoi 3 partitions ?**\
Elles permettent de lire en parallèle (une tâche Spark par partition). Vos offsets montrent bien les partitions 0, 1 et 2. Avec 4 cœurs, 3 partitions suffisent pour ce volume. Attention : l’ordre n’est garanti qu’à l’intérieur d’une partition, pas entre partitions.

**Que veut dire KRaft ?**\
Kafka sans ZooKeeper : les métadonnées du cluster sont gérées par Kafka lui-même (protocole Raft). Un service de moins à lancer dans le docker-compose.

**Pourquoi MinIO et pas HDFS ?**\
MinIO est compatible avec l’API S3, ce qui reproduit en local ce qu’on ferait sur AWS S3. Spark y accède par le connecteur s3a. HDFS aurait exigé un NameNode et des DataNodes en plus. Limite à reconnaître : le stockage est un seul nœud, sans réplication réelle.

**Expliquez Bronze, Silver, Gold.**

| Couche | Contenu | Pourquoi |
| --- | --- | --- |
| Bronze | JSON brut avec topic, partition, offset | On garde la donnée d’origine pour pouvoir tout rejouer |
| Silver | Événements typés, dédupliqués, Parquet par ville et date | Donnée propre, rapide à lire grâce au partitionnement |
| Gold | KPI en tables Delta, résultats de graphe | Prêt pour la consommation (tableau de bord, analyses) |

**Pourquoi Parquet pour le Silver et Delta pour le Gold ?** Parquet est colonnaire et compressé : idéal pour des lectures analytiques. Delta ajoute un journal de transactions, donc des MERGE (mises à jour sans doublon) et un historique de versions. Vous avez mesuré les versions Delta passer de 5 à 8 entre les deux runs.

**Pourquoi un cluster Spark standalone et pas YARN ou Kubernetes ?** Pour la simplicité d’un projet pédagogique tenant dans un docker-compose : 1 Master et 2 Workers de 2 cœurs et 2 Gio chacun. En production, on utiliserait Kubernetes ou un service géré. C’est dans vos perspectives.

**Vos données sont-elles réelles ?**\
Non, elles sont synthétiques, générées par un script. Il injecte volontairement 5 % d’événements en retard (jusqu’à 15 minutes) et 2 % de doublons pour tester le watermark et la déduplication, plus quatre scénarios de contrôle. Conséquence à dire clairement : les seuils de rééquilibrage ne sont pas calibrés sur du réel.

**Pourquoi Docker ?**\
Reproductibilité : huit services lancés par une seule commande, identiques sur n’importe quel poste. Limite à mentionner si on vous le demande : les images MinIO officielles ayant été retirées, vous avez utilisé des miroirs communautaires non vérifiés ; en production il faudrait une image contrôlée.

## 4. Batch : RDD, DataFrame, SQL, plans

**Résultats à connaître :** même calcul du chiffre d’affaires par ville sur 50 000 événements. RDD 0,18 s, Spark SQL 0,99 s, DataFrame 2,21 s. Résultat : Casablanca 249 893,09 MAD, Rabat 137 485,02, Marrakech 111 443,12, Tanger 55 257,21.

**Pourquoi le RDD est-il le plus rapide chez vous ? Est-ce toujours vrai ?** Non, ce n’est pas généralisable. Sur 50 000 lignes, le coût fixe de Catalyst (analyse, optimisation, génération de code) et de la lecture du JSON depuis MinIO ont pesé plus que le calcul lui-même. Ce sont des explications vraisemblables, **non isolées** : vos mesures sont une exécution chacune, et un effet d’ordre (la première exécution paie le démarrage) est possible. Sur de gros volumes, DataFrame et SQL gagnent généralement, car Catalyst optimise le plan et Tungsten gère la mémoire. Phrase à retenir : « Nous avons mesuré cet ordre sur ce volume ; nous ne prétendons pas qu’il tient à grande échelle. »

**Différence RDD, DataFrame, Spark SQL ?**

| API | Schéma | Optimisé par Catalyst | Usage |
| --- | --- | --- | --- |
| RDD | Aucun | Non (fonctions opaques) | Contrôle fin, données non structurées |
| DataFrame | Oui | Oui | Analyses structurées en code |
| Spark SQL | Oui | Oui | Même moteur que DataFrame, en SQL |

DataFrame et SQL compilent vers le même plan : l’écart entre eux (2,21 s contre 0,99 s) n’est donc pas dû à l’optimiseur mais plutôt à l’ordre ou au démarrage ; ne l’expliquez pas plus loin que cela.

**Pourquoi reduceByKey et non groupByKey ?**\
reduceByKey agrège d’abord localement sur chaque partition (combiner côté map) puis échange les résultats partiels. groupByKey envoie toutes les valeurs au réseau avant d’agréger : plus de shuffle, plus de mémoire.

**Qu’est-ce qu’un shuffle, un stage, un job ?**\
Un **job** est déclenché par une action (count, collect, write). Spark le découpe en **stages** aux frontières de shuffle. Un **shuffle** redistribue les données entre partitions (join, groupBy, reduceByKey) : c’est l’opération la plus coûteuse, car elle passe par disque et réseau. Les transformations étroites (map, filter) n’en créent pas.

**Que montre votre capture du Job 2 avec un stage ignoré (skipped) ?** Spark a réutilisé les fichiers de shuffle déjà produits par un job précédent, donc il n’a pas recalculé ce stage. C’est la preuve que les résultats intermédiaires de shuffle sont conservés.

**Pourquoi un BroadcastHashJoin ?**\
La table des 400 stations pèse environ 2,0 Mio : assez petite pour être envoyée entière à chaque exécuteur (sous le seuil par défaut de 10 Mio). Chaque exécuteur joint alors localement la grande table, **sans shuffler** celle-ci. Vos temps : 91 ms de collecte, 9 ms de construction, 2 ms de diffusion.

**Et le SortMergeJoin ?**\
Quand la diffusion est désactivée, Spark trie et redistribue les deux tables par clé (deux Exchange hashpartitioning), puis fusionne. C’est le plan de repli pour deux grandes tables, plus coûteux ici. Vous l’avez obtenu avec explain(True), visible sur la diapositive 5.

**Que fait AQE (Adaptive Query Execution) dans votre plan ?**\
Il ajuste le plan à l’exécution à partir des statistiques réelles : chez vous, il a fusionné 8 partitions de shuffle en une, car elles étaient petites. Rappel : pour GraphFrames vous l’avez désactivé volontairement (voir la partie 6).

**UDF Python contre when/otherwise ?**\
1,371 s contre 0,435 s sur 624 720 lignes. L’UDF est une boîte noire pour Catalyst (pas d’optimisation) et chaque ligne fait l’aller-retour JVM vers Python avec sérialisation. when/otherwise reste une expression native, optimisée et exécutée dans la JVM. Règle : préférer les fonctions natives, n’utiliser une UDF que si rien d’équivalent n’existe.

**D’où viennent les 310 doublons ?**\
Le générateur en injecte 2 %. Vous comptez 15 618 événements ENDED pour 15 308 trajets distincts : 15 618 − 15 308 = 310. La déduplication se fait sur la clé (trip\_id, status).

## 5. Streaming (Partie 4)

**Expliquez Structured Streaming en une phrase.** Spark traite le flux comme une table infinie : à chaque micro-batch, de nouvelles lignes s’ajoutent et la requête est réévaluée de façon incrémentale.

**Quelles sont vos cinq requêtes ?**

| Requête | Rôle |
| --- | --- |
| console\_raw | Affiche les événements parsés : preuve de micro-batches successifs |
| bronze\_raw | Écrit l’enveloppe brute (topic, partition, offset) dans la couche Bronze |
| comptage par ville et statut | Comptage en mode complete |
| window\_watermark | Fenêtres de 10 minutes, watermark de 10 minutes, mode update |
| late\_monitor | foreachBatch qui qualifie chaque événement tardif |

**Quelle est la règle exacte du watermark ?**\
Watermark = max(event\_time) − 10 minutes. Une fenêtre est finalisée, et son état purgé, dès que le watermark dépasse sa fin. Un événement n’est ignoré **que si sa fenêtre est déjà fermée**, pas simplement parce qu’il est en retard de plus de 10 minutes. C’est le point que le professeur peut piéger : beaucoup croient « retard supérieur à 10 min = ignoré », ce qui est faux.

**Donnez un exemple tiré de vos résultats.**

- T-LATE-0003 : 24,9 minutes de retard, ignoré, car sa fenêtre \[23:50, 00:00) est déjà fermée (fin ≤ watermark 00:11:37).
- T-LATE-0005 : 4,9 minutes de retard, accepté, fenêtre \[00:10, 00:20) encore ouverte.
- T-LATE-0025 (batch 4) : 14,9 minutes de retard, donc plus de 10 minutes, mais **accepté**, car sa fenêtre est encore ouverte.

Bilan : 141 événements tardifs acceptés, 30 ignorés.

**Pourquoi un watermark ?**\
Sans lui, Spark garderait l’état de toutes les fenêtres pour toujours (mémoire infinie) car un événement tardif pourrait toujours arriver. Le watermark fixe un compromis : jusqu’à quel retard on tolère, et quand on libère l’état.

**Différence event time et processing time ?**\
L’event time est l’heure à laquelle le trajet a eu lieu (dans le message) ; le processing time est l’heure à laquelle Spark le traite. Vos fenêtres utilisent l’event time, sinon les retards fausseraient les agrégats.

**Modes de sortie : complete, update, append ?**

- complete : réécrit tout le résultat à chaque batch (utilisé pour le comptage par ville et statut, petit résultat).
- update : émet seulement les lignes modifiées (fenêtres avec watermark).
- append : n’émet une ligne qu’une fois définitive (utilisé pour les sessions fermées et le Bronze).

**Fenêtres tumbling, sliding, session ?**\
Tumbling : fenêtres fixes sans chevauchement (10 min). Sliding : fenêtres qui se chevauchent (10 min toutes les 5 min). Session : délimitée par une période d’inactivité, de durée variable.

**Lisez-moi votre tableau de latences.** Les cinq requêtes reçoivent environ 19,3 lignes par seconde et traitent entre 72 et 254 lignes par seconde. Le débit de traitement dépasse toujours l’entrée, donc aucun retard ne s’accumule. Latences médianes de 0,7 à 2,8 s ; le p95 monte à 22,9 s pour le comptage, la requête la plus lourde. Ne sur-interprétez pas le p95 : les cinq requêtes se partagent 4 cœurs.

**Combien de données avez-vous traitées ?**\
Le producteur émet environ 20 événements par seconde pendant 180 s. Les offsets finaux (1 725, 1 612 et 1 613 sur les trois partitions) font 4 950 lignes, et la couche Bronze contient 57 fichiers JSON. Si on vous fait remarquer que 20 × 180 = 3 600 : l’écart n’a pas été isolé pour la Partie 4 : le débit réel du producteur est approximatif (« environ 20 par seconde »). Pour la Partie 5, en revanche, la cause est documentée : le topic contenait déjà des événements des essais précédents.

## 6. Production et exactly-once (Partie 5)

**Que signifie exactly-once, et qu’est-ce que at-least-once et at-most-once ?**

- at-most-once : un message n’est jamais rejoué, mais peut être perdu.
- at-least-once : jamais perdu, mais peut être traité deux fois (doublons).
- exactly-once : l’effet final est comme si chaque message avait été traité une seule fois.

Précision à donner si on vous la demande : Spark ne relit pas un message une seule fois, il le **rejoue** si besoin, mais l’écriture est idempotente, donc le résultat est le même. L’exactly-once est une propriété du résultat de bout en bout, pas de la lecture.

**Sur quoi repose votre garantie ?** Trois éléments réunis :

1. **Source rejouable** : Kafka conserve les messages et leurs offsets.
2. **Point de contrôle** : Spark note dans un journal WAL, sur MinIO, les offsets lus et l’état des agrégations, avant de traiter chaque batch.
3. **Sink idempotent** : le MERGE Delta dans foreachBatch réécrit le même résultat si un batch est rejoué, sans créer de doublon.

Si l’un des trois manque, la garantie tombe : un sink append-only plain donnerait des doublons à la reprise.

**Pourquoi Spark ne valide-t-il pas ses offsets dans Kafka ?** La vérité est le point de contrôle, pas Kafka. Vous avez ajouté un listener qui rapporte les offsets au groupe pedali-silver uniquement pour pouvoir mesurer le retard (lag) avec les outils Kafka.

**Que se passe-t-il si on supprime le répertoire de checkpoint ?** Spark perd sa position et son état : il repart selon startingOffsets (relecture depuis le début ou nouveaux messages seulement), et les agrégations en cours sont perdues. C’est pourquoi le checkpoint doit être sur un stockage durable (ici MinIO).

**Décrivez votre expérience de reprise.** Un premier run de 3 minutes, arrêt du pipeline pendant 2 minutes alors que le producteur continue d’émettre, puis un second run sur le même point de contrôle, avec une vérification après chaque run. La preuve centrale : l’offset de départ du premier batch du run 2 est **identique** à la fin du dernier batch validé du run 1, soit {2 : 8304, 1 : 8551, 0 : 8555}. Aucun message sauté, aucun relu.

**Lisez-moi le tableau avant/après.**

| Mesure | Après run 1 | Après run 2 |
| --- | --- | --- |
| Messages dans Kafka | 25 410 | 37 873 |
| Messages distincts | 24 892 | 37 123 |
| Lignes dans le Silver | 24 845 | 36 990 |
| Absents du Silver | 47 | 133 |
| Dont inexpliqués | 0 | 0 |
| Doublons | 0 | 0 |
| Versions Delta (Gold) | 5 | 8 |
| Fichiers Parquet | 440 | 754 |

**Pourquoi y a-t-il des absents dans le Silver ?**\
Les événements absents (47 puis 133) sont tous des événements arrivés trop tard, au-delà du watermark. Ce n’est pas une perte : c’est la règle de tolérance au retard appliquée. Votre vérification montre 0 absent inexpliqué et 0 doublon. Distinguez bien **perte** (message disparu sans raison) de **rejet volontaire** (trop tard).

**Pourquoi 25 410 messages alors que 3 minutes à 20 par seconde font 3 600 ?** Le producteur n’avait pas été arrêté depuis la Partie 4 : le topic contenait déjà des événements antérieurs. Le débit d’entrée mesuré en est gonflé d’autant. C’est dans votre rapport, dites-le spontanément.

**Pourquoi le run 2 ne lit-il que 12 463 lignes ?**\
37 873 − 25 410 = 12 463 : exactement les messages arrivés depuis le premier run. C’est la preuve qu’il n’a pas relu les anciens.

**Pourquoi des latences de 28 s pour kpi et rates alors que silver est à environ 9 s ?** Les deux requêtes avec fenêtres et MERGE Delta sont plus lourdes, et les cinq requêtes se partagent les 4 cœurs du cluster, qui sont saturés. Le déclenchement est toutes les 10 secondes. Pour réduire : plus de cœurs, moins de requêtes simultanées, ou un déclencheur plus espacé.

**Qu’est-ce que le lag Kafka ?**\
La différence entre le dernier offset écrit et le dernier offset lu par le groupe. Vos mesures par partition : 1 783, 1 866 et 1 858 après le run 1, puis 1 510, 1 440 et 1 480 après le run 2. Un lag non nul s’explique ici par le producteur toujours actif et par le délai des batches ; ne dites pas qu’il est nul.

## 7. Graphes (Partie 6)

**Comment avez-vous modélisé le réseau ?**\
Graphe orienté et pondéré. Sommet = station (400, avec ville, zone, capacité, coordonnées). Arête (a, b) = agrégat des trajets terminés de a vers b, avec leur nombre, la durée et la distance moyennes, et la période (matin, journée, soir). Orienté car un trajet a un sens ; pondéré par le nombre de trajets.

| Ville | Sommets | Arêtes | Trajets |
| --- | --- | --- | --- |
| Casablanca | 160 | 4 338 | 6 682 |
| Rabat | 100 | 2 189 | 3 743 |
| Marrakech | 90 | 1 741 | 3 197 |
| Tanger | 50 | 768 | 1 500 |
| Total | 400 | 9 036 | 15 122 |

Le contrôle d’intégrité ne trouve aucune arête orpheline. Vous avez repéré 186 boucles (trajets d’une station vers elle-même), exclues des motifs.

**Pourquoi GraphFrames et GraphX ?**\
GraphFrames s’intègre aux DataFrames et exprime les motifs de façon déclarative avec g.find(), mais dépend d’un package externe (jar graphframes-0.8.3-spark3.5). GraphX est plus proche du moteur, mais impose Scala et des identifiants numériques (vous avez utilisé zipWithIndex).

**Expliquez les motifs.**

- Aller-retour : (a)-\[e1\]->(b); (b)-\[e2\]->(a). Résultat : 29.
- Boucle de 3 stations : a vers b vers c vers a. Résultat : 8. Exemple : S-MAR-002, S-MAR-055, S-MAR-023, 111 trajets par arête.
- Flux pendulaire (domicile-travail) : 20. Exemple : S-RAB-073 (résidence) vers S-RAB-044 (travail), 81 le matin et 97 le soir.
- Corridors : 43.

Les motifs sont filtrés par un **seuil minimal de 5 trajets par arête**, pour écarter le bruit. Le professeur peut demander pourquoi 5 : c’est un choix de projet, pas une valeur imposée ; dites que le résultat dépend de ce seuil.

**Comment savez-vous que vos motifs sont justes ?**\
Deux preuves : la boucle de Marrakech détectée correspond exactement au circuit touristique injecté dans les données, et les résultats de find() sont identiques à un calcul par jointures SQL (vérification résultat True). Temps : 0,53 s pour les allers-retours et 0,48 s pour les boucles de 3.

**Comment décidez-vous qu’une station doit être rééquilibrée ?** Solde net = arrivées − départs, divisé par la capacité, soit le ratio ρ. Une station est signalée si ρ dépasse ±0,15 par jour ou ±0,30 par période. Deux analyses : structurelle (tous trajets) donnant 5 recommandations, et de pointe donnant 15 stations le matin et 16 le soir. Au total 36 stations et 41 mouvements de camion.

**Racontez le cas S-CAS-042.** 340 départs, aucune arrivée, capacité 20, donc un solde de −24,3 véhicules par jour et ρ = −1,214. Plan : 3 véhicules depuis la gare voisine S-CAS-012 (2,5 km, station en surplus) puis 22 depuis le dépôt, soit les 25 recommandés. Pourquoi le dépôt ? Il n’y avait pas d’autre station en surplus exploitable.

**Piège : le PageRank de S-CAS-042 est le plus bas du réseau (0,151), alors que c’est la station la plus urgente. Contradiction ?** Non. Le PageRank mesure l’importance d’une station comme **destination** (centralité). Une station qui ne reçoit jamais de trajet a un PageRank minimal, et pourtant elle se vide. Centralité et déséquilibre sont deux notions différentes ; c’est pour cela que le rapport utilise les soldes nets pour décider du rééquilibrage et le PageRank pour décrire la structure.

**Paramètres du PageRank ?**\
10 itérations, probabilité de téléportation 0,15 (facteur d’amortissement 0,85). Vous avez aussi calculé une version avec tolérance de convergence.

**Composantes connexes et plus courts chemins ?**\
Chaque ville forme une composante connexe unique : le réseau est cohérent. Depuis la gare principale S-CAS-001, les 160 stations de Casablanca sont atteignables en 3 trajets au plus (1,79 en moyenne). Depuis S-RAB-001, les 100 stations de Rabat le sont en 2 au plus (1,41 en moyenne).

**Piège majeur : vos deux moteurs donnent le même résultat, est-ce une validation indépendante ?** Non, et le rapport le dit : l’accord n’est pas surprenant, car le PageRank de GraphFrames encapsule celui de GraphX. Le recoupement sert surtout à contrôler que les deux chaînes de lecture et d’export traitent les mêmes données. Le vrai contrôle indépendant est la référence NumPy, qui reproduit l’algorithme (y compris la normalisation finale de la somme à N). Résultats sur Marrakech : écart de PageRank de l’ordre de 10⁻¹⁵, corrélation de Spearman 1,0, 10 stations sur 10 en commun dans le top 10.

**Pourquoi GraphX est-il plus rapide dans votre tableau ?**

| Étape (secondes) | GraphFrames | GraphX |
| --- | --- | --- |
| Degrés | 2,773 | 0,403 |
| PageRank (10 itérations) | 9,719 | 3,179 |
| Composantes connexes | 12,872 | 0,620 |
| Plus courts chemins | non mesuré | 1,149 |

Ne tirez pas de conclusion générale : le rapport précise que ces temps sont **indicatifs**, car le graphe est petit et les deux moteurs n’exécutent pas exactement les mêmes étapes (par exemple, GraphFrames passe par des DataFrames et des jointures). Ne dites pas « GraphX est toujours plus rapide ».

## 8. Questions pièges et limites à assumer

Un professeur exigeant cherche les failles. Mieux vaut les nommer vous-mêmes, calmement, avec ce que vous feriez pour les corriger.

**Vos données sont synthétiques : que prouvent vos résultats ?** Ils prouvent que le pipeline fonctionne de bout en bout et que les algorithmes retrouvent ce qu’on y a injecté (boucle touristique, station qui se vide, véhicule défaillant). Ils ne prouvent rien sur le comportement réel des usagers, et les seuils de rééquilibrage sont à recalibrer sur des données réelles.

**Vos mesures de temps sont-elles fiables ?**\
Elles sont indicatives : une exécution par mesure, 50 000 événements, un cluster de 4 cœurs sur un seul poste. Elles montrent un ordre de grandeur et des tendances (UDF plus lente que when/otherwise : écart de 3 fois), pas des performances généralisables. Pour être rigoureux, il faudrait plusieurs répétitions, une médiane, et un volume croissant.

**Pourquoi le panneau KPI Gold de votre tableau de bord était-il vide au début ?** Ce problème est résolu : c’était un défaut de notre script, pas des données : il lit la table Delta sans que la session Spark soit configurée avec l’extension et le catalogue Delta (erreur DELTA\_CONFIGURE\_SPARK\_SESSION\_WITH\_EXTENSION\_AND\_CATALOG). Les tables Gold existent (versions Delta de 5 à 8). La correction : get\_spark avec delta=True, qui configure spark.sql.extensions et spark.sql.catalog.spark\_catalog pour Delta. Le tableau de bord affiche maintenant les KPI par ville. Le dire franchement vaut mieux que de le cacher.

**Pourquoi l’erreur OutOfMemoryError sur les composantes connexes de GraphFrames ?** Le Driver avait par défaut 1 Gio de mémoire et l’algorithme est itératif. Vous l’avez résolu avec 3 Gio et l’exécution adaptative désactivée. Avec 3 Gio seuls, l’erreur persistait : n’affirmez pas que la mémoire seule explique tout, dites ce que vous avez essayé et ce qui a marché.

**Votre architecture est-elle prête pour la production ?** Non, c’est un prototype. Points faibles à citer :

- un seul poste, pas de haute disponibilité (stockage et broker sans réplication réelle) ;
- identifiants MinIO par défaut (minioadmin) dans la configuration : à remplacer par des secrets ;
- images MinIO officielles retirées, miroirs communautaires non vérifiés ;
- reprise testée sur un arrêt contrôlé du pipeline, pas sur un crash brutal ni une panne de broker ;
- pas de supervision ni d’alertes, pas de Schema Registry, pas d’intégration continue.

**Comment passeriez-vous à l’échelle ?**\
Plus de partitions Kafka (un parallélisme maximal égal au nombre de partitions), un broker par nœud avec réplication, plus d’exécuteurs Spark, un déploiement sur Kubernetes, et surveillance du retard Kafka. Les 4 cœurs saturés montrent déjà la limite actuelle : latences de 28 s pour kpi et rates.

**Pourquoi pas Flink ?**\
Flink est un vrai moteur de streaming événement par événement, avec une latence plus faible. Le sujet impose l’écosystème Spark, et Spark permet de réunir batch, streaming et graphes dans un même moteur. Le micro-batch de Spark a une latence plus élevée : vos médianes sont de l’ordre de la seconde à quelques secondes.

**Pourquoi Delta Lake plutôt que Parquet simple partout ?**\
Sans journal de transactions, un MERGE (mise à jour idempotente) et l’historique de versions ne sont pas possibles. Parquet simple suffit pour le Silver en append, où chaque ligne est écrite une fois.

**Qu’est-ce que le data skew, et vous concerne-t-il ?**\
Un déséquilibre où une clé concentre beaucoup plus de données qu’une autre (ici, Casablanca a 160 stations contre 50 pour Tanger), ce qui surcharge une partition. Chez vous le volume est trop faible pour que cela se voie ; vous ne l’avez pas mesuré.

**Qu’est-ce qui est vraiment de vous ?**\
Préparez une réponse claire avec Abdellah sur qui a fait quoi. Soyez prêts à expliquer n’importe quelle ligne de code de vos notebooks : le professeur peut ouvrir un fichier et demander d’expliquer une cellule.

## 9. Chiffres clés à connaître

Savoir ces chiffres sans regarder vos notes montre que vous avez mené le projet.

| Sujet | Chiffre | Ce qu’il prouve |
| --- | --- | --- |
| Cluster | 1 Master, 2 Workers de 2 cœurs et 2 Gio, soit 4 cœurs | La capacité de traitement disponible |
| Données batch | 50 000 événements, 400 stations, 4 villes | La taille du jeu d’analyse |
| Anomalies injectées | 5 % de retards (jusqu’à 15 min), 2 % de doublons | Ce que le pipeline doit gérer |
| Chiffre d’affaires | Casablanca 249 893,09 ; Rabat 137 485,02 ; Marrakech 111 443,12 ; Tanger 55 257,21 MAD | Résultat du batch |
| Doublons | 15 618 ENDED, 15 308 distincts, donc 310 doublons | Déduplication nécessaire |
| Temps batch | RDD 0,18 s ; SQL 0,99 s ; DataFrame 2,21 s | Comparaison des trois APIs |
| UDF | 1,371 s contre 0,435 s (624 720 lignes) | Coût d’une UDF Python |
| Streaming | 5 requêtes, 180 s, environ 20 év./s, 57 fichiers Bronze | Pipeline Partie 4 |
| Watermark | 10 min ; 141 acceptés, 30 ignorés | Règle des événements tardifs |
| Reprise | Offsets {2 : 8304, 1 : 8551, 0 : 8555} identiques | Exactly-once |
| Kafka | 25 410 puis 37 873 messages ; 12 463 lus au run 2 | Pas de relecture |
| Silver | 24 845 puis 36 990 lignes ; 0 doublon ; 0 perte inexpliquée | Qualité des données |
| Delta Gold | versions 5 puis 8 | MERGE idempotent |
| Latences | silver environ 9 s ; kpi et rates environ 28 s | Effet des 4 cœurs saturés |
| Graphe | 400 sommets, 9 036 arêtes, 15 122 trajets, 186 boucles exclues | Taille du graphe |
| Motifs | 29 allers-retours, 8 boucles de 3, 20 pendulaires, 43 corridors | Résultats GraphFrames |
| Rééquilibrage | 5 recommandations structurelles, 15 pointes matin, 16 soir, 36 stations, 41 mouvements de camion | Plan d’action |
| S-CAS-042 | ρ = −1,214 ; 340 départs, 0 arrivée ; 25 véhicules (3 + 22) | Cas phare |
| Scénarios | 5 sur 5 vérifiés ; V-SC-0666 : 142 signalements | Validation des injections |
| PageRank | 10 itérations, téléportation 0,15 ; Spearman 1,0 ; top 10 identique | Cohérence avec la référence NumPy |

**Dernière recommandation :** ne devinez jamais un chiffre. Si le professeur vous en demande un que vous ne retrouvez pas, dites « il est dans le rapport, page X » et ouvrez le rapport ; c’est mieux qu’une approximation.
