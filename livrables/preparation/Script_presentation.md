# Pedali - Script de présentation (10 min)


Ce script tient en 10 minutes à un rythme d’environ 130 mots par minute, sur les 15 diapositives de la présentation. Les chiffres viennent des résultats mesurés sur votre cluster.

## Répartition du temps

| Partie | Diapositives | Durée |
| --- | --- | --- |
| Ouverture, contexte, architecture | 1 à 3 | 1 min 30 |
| Batch et plans d’exécution | 4 et 5 | 1 min 30 |
| Streaming, production, reprise | 6 à 8 | 3 min |
| Graphes, rééquilibrage, tableau de bord | 9 à 12 | 3 min |
| Limites, conclusion, questions | 13 à 15 | 1 min |

## Conseils d’oral

- Dites les chiffres à voix haute sans les lire en entier : donnez-en un ou deux par diapositive, l’écran porte le reste.
- Pour tenir le temps, la diapositive 5 (plans) et la diapositive 11 (GraphX) se résument en 30 secondes chacune.
- À deux, découpez par parties plutôt que par diapositives : une personne pour 1 à 8, l’autre pour 9 à 15, avec la transition écrite à la fin de chaque section.
- Entraînez-vous une fois chronomètre en main : les durées ci-dessus sont des estimations.

## 1. Ouverture, contexte, architecture (1 min 30)

**Diapositive 1, titre (10 s)**

« Bonjour. Nous sommes Rim Bridila et Abdellah Elouali, et nous vous présentons Pedali : une plateforme Big Data temps réel pour une société de vélos et de trottinettes partagés. »

**Diapositive 2, contexte (35 s)**

« Une flotte connectée produit un flux continu d’événements : réservation, déverrouillage, fin de trajet, annulation, panne. Une base transactionnelle ne peut pas analyser ce flux sans se surcharger, donc Pedali le traite en continu. Notre réseau compte 400 stations à Casablanca, Rabat, Marrakech et Tanger. Nous avons généré 50 000 événements pour l’analyse batch, avec volontairement 5 % d’événements en retard, jusqu’à 15 minutes, et 2 % de doublons. Ce sont des données synthétiques, et notre générateur injecte quatre scénarios de contrôle que nous retrouverons à la fin : des flux pendulaires, une boucle touristique, une station qui se vide et un véhicule défaillant. »

**Diapositive 3, architecture (45 s)**

« Voici la chaîne complète. Le générateur envoie des événements JSON dans Kafka, sur le topic trips, à 3 partitions. Spark Structured Streaming les lit, sur un cluster d’un Master et de deux Workers, et les écrit dans le lac MinIO, en trois couches. Bronze garde l’enveloppe JSON brute avec le topic, la partition et l’offset. Silver contient les événements typés et dédupliqués, en Parquet par ville et par date. Gold contient les KPI en tables Delta et les résultats de graphe. Enfin, GraphFrames et GraphX analysent le réseau de stations. Les 8 services démarrent avec un seul docker-compose. »

*Transition : « Commençons par le traitement batch, sur l’historique. »*

## 2. Batch et plans d’exécution (1 min 30)

**Diapositive 4, batch (50 s)**

« Pour les parties 1 à 3, nous avons calculé le chiffre d’affaires par ville de trois façons : en RDD, en Spark SQL et en DataFrame. Sur ce petit volume, c’est le RDD le plus rapide : 0,18 seconde, contre 0,99 en SQL et 2,21 en DataFrame. Nous n’avons pas isolé la cause de l’écart. Le coût de Catalyst et la lecture du JSON depuis MinIO sont vraisemblables. Les trois méthodes donnent le même résultat : Casablanca arrive en tête avec environ 250 000 dirhams. Le batch a aussi révélé 310 doublons : 15 618 événements de fin de trajet pour 15 308 trajets distincts. »

**Diapositive 5, Catalyst (40 s)**

« Le plan d’exécution montre l’effet de l’optimiseur. Avec la table des 400 stations, qui pèse 2 Mio, Spark choisit un BroadcastHashJoin : la table est diffusée aux Workers, ce qui évite deux shuffles. Si nous désactivons la diffusion, on obtient un SortMergeJoin avec deux Exchange supplémentaires. Dernier point : une UDF Python prend 1,37 seconde contre 0,44 pour des fonctions natives when et otherwise, sur 624 720 lignes, parce que l’UDF est opaque pour Catalyst. »

*Transition : « Passons maintenant au flux en temps réel. »*

## 3. Streaming, production, reprise (3 min)

**Diapositive 6, Structured Streaming (1 min)**

« En partie 4, cinq requêtes lisent en parallèle le même topic Kafka. Pendant 180 secondes, elles ont lu 4 950 lignes, soit environ 20 événements par seconde. Le point important est dans ce tableau : chaque requête traite plus vite qu’elle ne reçoit. La plus lente traite 72 lignes par seconde pour 19 reçues, donc aucun retard ne s’accumule. Le watermark de 10 minutes a accepté 141 événements tardifs et en a ignoré 30, ceux dont la fenêtre était déjà fermée. Et 57 fichiers JSON sont arrivés dans la couche Bronze. »

**Diapositive 7, production (1 min)**

« En partie 5, nous voulons une garantie exactly-once, qui repose sur trois conditions. Une source rejouable : Kafka conserve les messages et leurs offsets. Un point de contrôle : les offsets et l’état sont sauvés sur MinIO après chaque batch. Et un sink idempotent : un MERGE dans foreachBatch pour les tables Delta. Cinq requêtes alimentent le lac : silver nettoie et déduplique, kpi calcule des fenêtres de 10 minutes dans Delta, rates des fenêtres glissantes, et deux requêtes suivent les sessions. »

**Diapositive 8, reprise (1 min)**

« Voici la preuve. Nous arrêtons le pipeline, le producteur continue pendant 2 minutes, puis nous relançons sur le même point de contrôle. Les offsets de reprise sont identiques à ceux du dernier batch validé : 8 555, 8 551 et 8 304. Le second run lit 12 463 lignes, exactement 37 873 moins 25 410 messages. Il n’y a aucune absence inexpliquée et aucun doublon sur le couple trip\_id et statut. Les lignes absentes de Silver (47 après le run 1, 133 après le run 2) sont des événements trop tardifs, écartés par le watermark : ce ne sont pas des pertes. La table Gold est passée de 5 à 8 versions Delta. »

*Transition : « Une fois les données propres dans le lac, nous les analysons comme un réseau. »*

## 4. Graphes, rééquilibrage, tableau de bord (3 min)

**Diapositive 9, GraphFrames (50 s)**

« En partie 6, nous modélisons le réseau comme un graphe orienté : un sommet par station, une arête par couple de stations, pondérée par le nombre de trajets. Cela donne 400 sommets et 9 036 arêtes, issues de 15 122 trajets. Avec la recherche de motifs de GraphFrames, nous trouvons 29 allers-retours, 8 boucles de 3 stations, 20 flux pendulaires et 43 corridors de 20 trajets ou plus. Exemple à Rabat : de S-RAB-073 vers S-RAB-044, 81 trajets le matin et 97 le soir, donc des trajets domicile-travail. À Marrakech, la boucle touristique en rouge sur l’image est bien retrouvée. »

**Diapositive 10, rééquilibrage (1 min)**

« De ce graphe, nous déduisons une liste de rééquilibrage. Un signalement se déclenche au-delà de plus ou moins 0,15 par jour. La station S-CAS-042, à Casablanca, est la plus urgente : 340 départs, aucune arrivée, pour une capacité de 20, soit un solde de moins 24 véhicules par jour. Notre plan propose 3 véhicules depuis la gare voisine, à 2,5 km, et 22 depuis le dépôt. Au total, 41 mouvements de camion sont proposés. Et les 5 scénarios injectés au départ sont tous retrouvés : par exemple, le véhicule V-SC-0666 avec 142 pannes. »

**Diapositive 11, GraphX (50 s)**

« Nous avons refait l’analyse avec GraphX en Scala. Les temps sont indicatifs, car le graphe est petit et les deux moteurs n’exécutent pas exactement les mêmes étapes : par exemple, le PageRank prend 9,7 secondes avec GraphFrames et 3,2 avec GraphX. Sur Marrakech, les deux PageRank coïncident à 10 puissance moins 15 près. Cet accord est attendu, parce que GraphFrames s’appuie sur GraphX. Le contrôle vraiment indépendant est notre calcul de référence en NumPy, qui donne le même classement. »

**Diapositive 12, tableau de bord (20 s)**

« Enfin, le tableau de bord lit les KPI directement dans la table Delta de la couche Gold, par ville et par fenêtre de 10 minutes. Par exemple, Casablanca entre 00 h 30 et 00 h 40 : 1 587 trajets terminés et 56 034 dirhams. »

*Transition : « Voyons maintenant ce que le projet ne couvre pas encore. »*

## 5. Limites, conclusion, questions (1 min)

**Diapositive 13, limites (25 s)**

« Trois limites. D’abord, nos données sont synthétiques : les scénarios sont injectés par le générateur et les seuils de rééquilibrage ne sont pas calibrés sur des données réelles. Ensuite, le cluster est petit : 4 cœurs pour cinq requêtes en continu, donc kpi et rates avoisinent 28 secondes de latence, et les composantes connexes de GraphFrames exigent 3 Gio pour le Driver. Enfin, nos mesures sont indicatives, car les temps dépendent de la machine. Une remarque : nos images MinIO sont des miroirs communautaires, utilisés après le retrait des images officielles. »

**Diapositive 14, conclusion (25 s)**

« En résumé, nous allons de la collecte jusqu’au plan de rééquilibrage, avec des mesures de bout en bout : 0 doublon et aucune perte inexpliquée après reprise, 8 services lancés par une seule commande Docker Compose, et 2 moteurs de graphe qui concordent. En perspectives : un déploiement sur Kubernetes avec Schema Registry, la prévision de la demande par station et par heure, et un graphe dynamique sur fenêtres glissantes. »

**Diapositive 15, questions (10 s)**

« Merci de votre attention. Nous sommes à votre disposition pour vos questions. »
