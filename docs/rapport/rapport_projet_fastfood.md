# Rapport de projet — Pipeline temps réel FastFood.ma

**Module :** Écosystème Big Data 2 — EMSI, 5e année génie informatique (2026-2027)  
**Binôme :** Ahmed Harrak & Zakariae Baya  
**Encadrante :** Samiya Qanoune  
**Sujet :** Pipeline temps réel avec Spark et Kafka — Analyse des commandes FastFood.ma  
**Date :** 19/12/2026  
**Dépôt :** projet Git local (procédure de publication GitHub : `docs/GITHUB.md`)

---

## 1. Introduction

### 1.1 Contexte
FastFood.ma est une plateforme fictive de livraison de repas opérant à Casablanca, Rabat, Marrakech et Tanger. La direction souhaite suivre en continu le volume de commandes, le chiffre d'affaires et les retards de livraison par ville, afin de réaffecter les livreurs vers les zones en tension.

Pour répondre à ce besoin, nous avons conçu un pipeline de données capable d'ingérer des événements de commande en temps réel, de les traiter avec Apache Spark et de stocker les résultats dans un Data Lake MinIO. Le projet couvre à la fois le traitement **batch** (historique) et le traitement **streaming** (flux Kafka), ce qui correspond au cycle complet d'un pipeline Big Data moderne.

### 1.2 Objectifs pédagogiques
Le projet couvre l'ensemble des notions du module :
- architecture distribuée Spark (Driver, Executors, Cluster Manager) ;
- traitement batch bas niveau avec RDD ;
- traitement structuré avec DataFrames/Spark SQL et optimisation Catalyst ;
- analyse de graphes avec GraphFrames ;
- ingestion streaming depuis Kafka avec Structured Streaming ;
- pipeline de production avec fenêtres temporelles, Delta Lake et reprise par checkpoint.

### 1.3 Organisation du travail
Le travail a été réalisé en binôme. Le dépôt contient un script PySpark par partie (`src/part1_*.py` à `src/part6_*.py`), des modules communs (`src/common/`), le générateur de données (`producer/`), les tests (`tests/`), la configuration Docker (`docker-compose.yml`, `docker/`) et la documentation (`docs/`).

---

## 2. Données et environnement technique

### 2.1 Données utilisées
Deux sources de données sont utilisées, conformément au sujet.

**Flux `orders` (Kafka / JSONL historique)** : un événement JSON par changement d'état de commande. Schéma exact :

| Champ | Type | Description |
|---|---|---|
| `order_id` | string | Identifiant commande (ex. `ORD-0000123`) |
| `restaurant_id` | string | Identifiant restaurant (ex. `R-045`) |
| `customer_id` | string | Identifiant client |
| `city` | string | Casablanca, Rabat, Marrakech, Tanger |
| `status` | string | `CREATED`, `PICKED_UP`, `DELIVERED`, `CANCELLED` |
| `amount_mad` | double | Montant en MAD |
| `items_count` | integer | Nombre d'articles |
| `distance_km` | double | Distance de livraison |
| `courier_id` | string | Identifiant livreur |
| `event_time` | timestamp ISO-8601 | Horodatage UTC (suffixe `Z`) |

**Référentiel `restaurants.json`** : 200 restaurants (50 par ville), champs `restaurant_id, name, city, category, latitude, longitude` (8 catégories : pizza, tacos, sushi, marocain, burger, grillade, pates, dessert).

### 2.2 Générateur de données
Le script `producer/producer.py` (développé par le binôme, en l'absence de générateur fourni) respecte strictement le schéma du sujet. Il propose deux modes :
- `--mode file --n 50000` : génère un historique `orders_history.jsonl` ;
- `--mode kafka --rate 20` : publie des événements en continu dans Kafka (clé = `order_id`).

Le générateur injecte volontairement des cas réels :
- **~5 % d'événements en retard** (jusqu'à 15 minutes), pour tester le watermark ;
- **~2 % de doublons** (copie exacte : même `order_id` et même `status`), pour tester la déduplication.

**Vérification locale :** génération de 51 037 événements (50 000 + doublons) dont 2 527 retards (4,95 %) et 1 037 doublons (2,03 %). Les 6 tests unitaires de conformité (`tests/test_producer.py`) passent (schéma, cohérence ville/restaurant, taux/borne des retards, nature exacte des doublons).

### 2.3 Stack technique
| Composant | Version / configuration | Rôle |
|---|---|---|
| Apache Spark | 3.5.9 (`apache/spark:3.5.9-python3`) | Calcul batch et streaming |
| Spark Master/Workers | standalone, 1 Master + 2 Workers (2 coeurs, 2 Go) | Exécution distribuée |
| Apache Kafka | 3.7.1, mode KRaft (sans ZooKeeper) | Bus de messages, topic `orders` (3 partitions) |
| MinIO | S3 compatible (`:9000` API, `:9001` console) | Data Lake `lake` |
| JupyterLab | PySpark 3.5.9, token configuré | Exécution des scripts (Driver) |
| Delta Lake | `delta-spark_2.12:3.2.0` | Table Gold transactionnelle |
| GraphFrames | `graphframes:0.8.3-spark3.5-s_2.12` | Analyse de graphes en PySpark |

Les JARs (Kafka, Delta, GraphFrames, S3A) sont pré-installés dans les images Docker : aucun téléchargement `--packages` au lancement, ce qui garantit la reproductibilité.

### 2.4 Organisation du Data Lake
```text
lake/
  bronze/orders_raw/        JSON bruts lus depuis Kafka (streaming)
  bronze/history/           historique batch orders_history.jsonl
  silver/orders_clean/      Parquet nettoyé/enrichi (streaming)
  silver/orders_history/    Parquet partitionné par city (batch)
  gold/kpi_city_10min/      table Delta Lake (KPI fenêtrés)
  checkpoints/              checkpoints Structured Streaming
```

Cette séparation suit le principe Bronze/Silver/Gold : brut, nettoyé, métier.

---

## 3. Partie 1 — Mise en place du cluster et positionnement

### 3.1 Déploiement et vérifications
L'environnement est décrit dans `docker-compose.yml`. Au démarrage, `kafka-init` crée le topic `orders` avec 3 partitions et `minio-init` crée le bucket `lake`. Le script `src/part1_cluster_check.py` instancie une `SparkSession` connectée au Master et affiche la version Spark, le master, l'appName et `sc.defaultParallelism`. Le script `src/smoke_test.py` valide la pile de bout en bout.

**Résultats vérifiés sur le cluster (04/11/2026) :**

| Vérification | Résultat observé |
|---|---|
| UI Spark Master (:8080) | 2 Workers actifs (ALIVE) |
| Topic `orders` | 3 partitions, leaders/ISR présents |
| Bucket MinIO | `lake` créé et listé |
| SparkSession | Spark 3.5.9, `defaultParallelism = 4` |
| Smoke test | 5/5 : cluster, S3A/Parquet, Delta + `DESCRIBE HISTORY`, Kafka, GraphFrames |

### 3.2 Rôle des composants Spark dans notre déploiement
- **Driver** : processus qui exécute le `main()` PySpark, construit le plan logique (DAG), le découpe en jobs/stages/tâches et collecte les résultats. Dans notre architecture, le Driver s'exécute dans le conteneur **Jupyter**.
- **Cluster Manager** : le **Spark Master** standalone (`spark://spark-master:7077`) reçoit l'application du Driver et alloue des ressources sur les Workers.
- **Executors** : processus JVM lancés sur **`spark-worker-1`** et **`spark-worker-2`**. Ils exécutent les tâches, conservent les partitions cachées en mémoire et renvoient les sorties au Driver.
- **SparkContext** : point d'entrée bas niveau de l'API RDD ; il représente la connexion au cluster et porte le suivi du lineage RDD. La **SparkSession** l'encapsule et ajoute les API DataFrame/SQL.

L'allocation des Executors étant asynchrone en standalone, notre `common/spark.py` attend leur enregistrement (`wait_for_executors`) avant de lire le parallélisme réel.

### 3.3 Deux limites de MapReduce corrigées par Spark
1. **Écritures disque intermédiaires** : MapReduce écrit chaque résultat intermédiaire sur HDFS entre les phases map et reduce. Pour notre calcul de CA par ville, cela multiplierait les I/O disque. Spark conserve les données en mémoire entre transformations et ne matérialise sur disque que les shuffles nécessaires, ce qui réduit fortement la latence.
2. **Modèle rigide et absence d'optimiseur global** : MapReduce impose une chaîne map/reduce fixe et n'optimise pas les requêtes. Spark propose plusieurs API (RDD, SQL, streaming, graphes) et un optimiseur (**Catalyst**) qui réécrit les plans. Dans le projet, cela permet d'optimiser la jointure commandes-restaurants (broadcast de la petite table) et d'exécuter le streaming par micro-batches fenêtrés.

---

## 4. Partie 2 — Traitement batch avec SparkCore (RDD)

**Script :** `src/part2_rdd_batch.py` — source : `lake/bronze/history/` (repli local).

### 4.1 Traitements
1. Chargement : `sc.textFile()` puis `json.loads` ; lignes invalides comptées et écartées.
2. Filtrage : `filter(status == "DELIVERED")` puis `cache()` du RDD filtré.
3. CA total par ville : `map(city, amount_mad)` + `reduceByKey(add)`.
4. Panier moyen par ville : `map(city, (amount, 1))` + `reduceByKey(add_pairs)` puis calcul de la moyenne. La somme et le nombre sont calculés en **un seul passage** (une seule lecture du RDD et un seul shuffle), ce qui évite deux agrégations séparées.
5. Top 5 restaurants : `reduceByKey` sur les identifiants puis `takeOrdered(5, key=(-count, id))`.
6. Lineage : `toDebugString()` affiché ; distinction explicite entre transformations lazy et actions eager.

### 4.2 Transformations et actions
- **Transformations (lazy)** : `textFile`, `map`, `filter`, `reduceByKey`, `mapValues` — elles construisent le DAG sans exécuter le calcul.
- **Actions (eager)** : `count`, `collect`, `takeOrdered` — elles déclenchent l'exécution des jobs Spark.

Le `cache()` sur les RDD intermédiaires évite de relire/reparser le JSON à chaque action.

### 4.3 Shuffle, stages et tolérance aux pannes
`reduceByKey` provoque un **shuffle** : Spark effectue d'abord un combine local côté map, puis échange les paires (clé, valeur) sur le réseau afin que toutes les valeurs d'une même clé (ville/restaurant) arrivent sur le même Executor. Ce shuffle crée une frontière de **stage** visible dans le DAG Spark UI.

La **tolérance aux pannes** repose sur le **lineage** : chaque RDD sait comment il a été calculé à partir de son parent. Si une partition est perdue (panne Executor), Spark la reconstruit en rejouant uniquement les transformations nécessaires, sans réplication complète des données.

### 4.4 Validation locale
Exécution locale (29/11/2026, PySpark 3.5.9, mode `local[2]`, 5 000 commandes) : 5 000 lignes lues, 0 rejetée, CA/panier moyen/top 5 calculés, temps 17,95 s. L'exécution cluster sur 50 000 commandes et la capture DAG/stages restent à effectuer.

---

## 5. Partie 3 — Spark SQL et DataFrames

**Script :** `src/part3_spark_sql.py`.

### 5.1 Traitements
1. Lecture des JSON avec **schémas explicites** (`StructType` dans `common/schemas.py`), sans inférence de schéma.
2. CA par ville calculé deux fois : API DataFrame (`groupBy/agg`) et SQL (`createOrReplaceTempView` + `spark.sql`), avec vérification d'égalité.
3. Jointure commandes ↔ référentiel restaurants (indice `broadcast` sur les 200 restaurants) pour calculer le **CA par catégorie et par ville**.
4. UDF `distance_band` (`court < 2 km`, `moyen 2-5 km`, `long > 5 km`) comparée à l'expression native `when/otherwise`, avec mesure des temps et contrôle d'égalité.
5. Écriture du résultat en **Parquet partitionné par `city`** dans `lake/silver/orders_history/`.
6. `explain(True)` sur la jointure : affichage des plans logique, optimisé (Catalyst) et physique, avec identification de la stratégie de jointure.

### 5.2 UDF Python vs expression native
La version UDF Python est plus lente car chaque ligne est sérialisée de la JVM vers un processus Python puis renvoyée (surcoût de sérialisation/pont). À l'inverse, `when/otherwise` est une expression native Spark : Catalyst peut l'optimiser et Tungsten la compile en code Java (whole-stage codegen), avec exécution vectorisée/colonnaire. Les deux donnent le même résultat fonctionnel.

### 5.3 RDD vs DataFrame vs Dataset
| Critère | RDD | DataFrame | Dataset |
|---|---|---|---|
| Typage | dynamique (objets Python/Scala) | schéma connu à l'exécution | typage statique (Scala/Java) |
| Optimisation | aucune, DAG écrit par le développeur | Catalyst + Tungsten | Catalyst + Tungsten |
| API | bas niveau (`map`, `filter`, ...) | déclarative (colonnes, SQL) | déclarative + objets typés |
| PySpark | oui | oui (API principale) | non (équivalent DataFrame) |
| Usage projet | Partie 2 | Parties 3 à 6 | non utilisé |

### 5.4 Validation locale
Exécution locale (29/11/2026) : CA DataFrame == SQL OK ; UDF 1,98 s contre 0,33 s pour `when/otherwise` ; Parquet Silver 3 496 lignes en 4 partitions ville ; stratégie physique **BroadcastHashJoin** confirmée par `explain(True)` ; temps 10,72 s.

---

## 6. Partie 4 — Analyse de graphes avec GraphFrames

**Script :** `src/part4_graphframes.py`.

### 6.1 Modèle de graphe
Le graphe est construit à partir des commandes `DELIVERED` (couche Silver, repli Bronze) :
- **Sommets** (`id`) : clients (`type=client`) et restaurants (`type=restaurant`, avec `city`, `category`) ;
- **Arêtes** (`src`, `dst`) : relation client -> restaurant, avec `order_count` et `total_amount` (agrégées par couple).

### 6.2 Traitements
1. Construction des DataFrames `vertices` et `edges`, puis du `GraphFrame` ; affichage des volumes.
2. `inDegrees` : top 10 restaurants ayant le plus de clients distincts. `outDegrees` : top 10 clients commandant dans le plus de restaurants différents.
3. `pageRank(resetProbability=0.15, maxIter=10)` : top 10 restaurants influents, comparé au top 5 volume de la Partie 2.
4. `connectedComponents()` (après `sc.setCheckpointDir`) : nombre de composantes et taille de la plus grande.
5. Motif `find("(c)-[e1]->(r1); (c)-[e2]->(r2)")` avec filtre sur même catégorie : clients ayant commandé dans deux restaurants de la même catégorie, puis recommandation simple d'un restaurant populaire non encore visité.
6. `aggregateMessages` : CA total reçu par restaurant (message `total_amount` vers `dst`), vérifié par un `groupBy`.

### 6.3 Interprétation des résultats
Le classement **PageRank** diffère du top 5 par volume (Partie 2) car il mesure une influence structurelle : un restaurant relié à des clients eux-mêmes très actifs reçoit un score plus élevé. Le volume brut compte seulement le nombre de commandes ; PageRank tient compte de la structure du réseau.

Les composantes connexes donnent une vue de la connectivité globale : une grande composante indique un réseau dense reliant la majorité des clients/restaurants.

### 6.4 GraphX, GraphFrames et modèle Pregel
- **GraphX** : API RDD en Scala, type `Graph[VD, ED]`, algorithmes distribués basés sur Pregel ; pas d'optimisation SQL.
- **GraphFrames** : API DataFrame, utilisable en **PySpark**, supporte les requêtes de motifs (`find`) et bénéficie de l'optimiseur **Catalyst**. C'est le choix adapté à notre stack PySpark.
- **Pregel** : modèle de calcul par super-étapes. À chaque itération, un sommet envoie des messages à ses voisins, agrège les messages reçus, met à jour son état, puis se resynchronise. PageRank (10 itérations) et `aggregateMessages` (échange de messages) reposent sur ce principe.

### 6.5 Point technique
Avec GraphFrames 0.8.3 + Spark 3.5, AQE peut produire des composantes connexes erronées (issue GraphFrames #453 / SPARK-50992) et provoquer un OOM de plan. Le script désactive donc `spark.sql.adaptive.enabled` et met `vertices/edges` en cache avant les algorithmes (décisions D18-D19).

### 6.6 Validation locale
Exécution locale (29/11/2026) : 3 159 sommets / 3 434 arêtes ; 6 composantes connexes (plus grande : 3 079 sommets) ; `aggregateMessages` == `groupBy` (écart 0) ; recommandation générée ; temps 19,75 s.

---

## 7. Partie 5 — Structured Streaming depuis Kafka

**Script :** `src/part5_structured_streaming.py`.

### 7.1 Traitements
1. Lecture du flux : `spark.readStream.format("kafka")` sur le topic `orders`.
2. Parsing : conversion de `value` (binaire) en colonnes typées via `from_json` avec le schéma explicite de la Partie 3.
3. Affichage console du flux brut parsé en `outputMode("append")` avec trigger de micro-batch.
4. Écriture du flux brut JSON dans `lake/bronze/orders_raw/` (partitionné par date d'ingestion) avec un **checkpoint dédié**.
5. Agrégation du nombre de commandes par ville et par statut, affichée en console en `outputMode("complete")`.
6. Ajout d'un **watermark de 10 minutes** sur `event_time`.

### 7.2 Watermark et événements tardifs
Le watermark définit la tolérance de retard pour les calculs basés sur le temps d'événement. Avec un watermark de 10 minutes, si l'événement le plus récent observé est à 12:30, la borne d'eau est à 12:20. Un événement dont `event_time` est 12:05 (retard de 15 minutes) est inférieur à cette borne : il est considéré comme **trop tard** pour les agrégations fenêtrées et les déduplications watermarkées, donc ignoré dans ces calculs (son état n'est plus maintenu). Ce comportement correspond aux ~5 % d'événements retardés injectés par le producteur.

Le sink Bronze en mode append, qui écrit les données brutes sans agrégation fenêtrée, conserve néanmoins les événements reçus ; c'est au niveau Silver/Gold (déduplication/fenêtres) que le retard est traité.

### 7.3 Modèle Structured Streaming
Structured Streaming modélise le flux comme une **table infinie** : la source ajoute des lignes en continu, les transformations définissent une requête logique, et le sink écrit le résultat.

- **Micro-batch** (`trigger(processingTime=...)`) : Spark traite périodiquement les nouvelles données par petits lots ; latence de quelques secondes, mode par défaut, stable.
- **Continu** (`trigger(continuous=...)`) : traitement quasi instantané (latence ms) mais expérimental et avec opérateurs/support limités.

Modes de sortie :
- **append** : seules les nouvelles lignes finales sont écrites (utile pour flux brut) ;
- **update** : seules les lignes modifiées depuis le dernier trigger sont écrites ;
- **complete** : toute la table de résultat est réécrite à chaque trigger (adapté aux agrégations à cardinalité bornée).

---

## 8. Partie 6 — Pipeline de production Spark-Kafka

**Script :** `src/part6_production_pipeline.py`.

### 8.1 Nettoyage et enrichissement
- **Dédoublonnage** : `dropDuplicates(["order_id", "status"])` combiné au watermark de 10 minutes. Le watermark borne l'état conservé pour la déduplication (évite une croissance mémoire infinie) tout en absorbant les retards normaux.
- **Jointure stream-static** : le flux est joint au référentiel restaurants (DataFrame statique broadcasté). La colonne `city` du référentiel est écartée pour éviter l'ambiguïté, la ville de la commande étant la référence.
- **Enrichissement** : ajout de `distance_band` via `when/otherwise` (natif), puis de `event_date` pour le partitionnement.

### 8.2 Couche Silver
Le flux enrichi est écrit en **Parquet** dans `lake/silver/orders_clean/`, partitionné par `city` et `event_date`, avec checkpoint dédié. Ce format colonnaire est efficace pour les relectures analytiques.

### 8.3 Fenêtres temporelles
Toutes les agrégations sont calculées par ville/livreur sur le flux watermarké :

| Fenêtre | Paramètres | Indicateur |
|---|---|---|
| Tumbling | 10 minutes | nombre de commandes et CA par ville |
| Sliding | 10 minutes, glissement 5 minutes | taux d'annulation par ville |
| Session | inactivité 5 minutes (`session_window`) | durée de session de travail par `courier_id` |

La fenêtre **tumbling** découpe le temps en intervalles fixes disjoints. La fenêtre **sliding** autorise le chevauchement (un même événement peut appartenir à plusieurs fenêtres). La fenêtre **session** regroupe les événements proches dans le temps et se ferme après une période d'inactivité.

### 8.4 Couche Gold et Delta Lake
Les KPI de la fenêtre tumbling sont écrits en **Delta Lake** dans `lake/gold/kpi_city_10min/` avec checkpoint. Après arrêt du flux, le script relit la table en batch et affiche `DESCRIBE HISTORY`, ce qui prouve la traçabilité des versions Delta (journal de transactions `_delta_log`).

### 8.5 Offsets, reprise et exactly-once
La procédure de preuve demandée est : arrêter la requête, laisser le producteur tourner 2 minutes, relancer la requête. La reprise s'effectue au bon offset grâce au **checkpoint** (dossier `checkpoints/.../offsets`) qui stocke les offsets source et l'état des agrégations.

Comparaison avec Kafka : `kafka-consumer-groups.sh --describe` montre les offsets côté groupe Kafka ; côté Spark Structured Streaming, la référence fiable de reprise est le checkpoint Spark.

**Garantie exactly-once (pratique)** :
- **Source rejouable** : Kafka conserve les messages et permet la relecture par offset.
- **Checkpoint** : Spark persiste offsets + état, donc sait exactement ce qui a déjà été traité.
- **Sink idempotent/transactionnel** : Delta Lake valide les écritures par commit atomique dans le journal `_delta_log`.

La combinaison de ces trois éléments garantit qu'un micro-batch rejoué après incident ne crée ni perte ni doublon. À l'inverse, un **sink console** n'offre pas l'exactly-once : il n'y a pas de commit atomique entre l'avancement d'offset et l'affichage, et la sortie n'est pas idempotente.

---

## 9. Validation, livrables et limites

### 9.1 Validation réalisée
| Élément | Résultat |
|---|---|
| Cluster Docker (Partie 1) | Vérifié le 04/11/2026 : 2 Workers ALIVE, topic 3 partitions, bucket `lake`, smoke test 5/5 |
| Générateur | 51 037 événements, 4,95 % retards, 2,03 % doublons ; 6 tests unitaires OK |
| Partie 2 (local, 5 000 cmd) | CA/panier moyen/top 5 OK, 17,95 s |
| Partie 3 (local, 5 000 cmd) | DF==SQL, UDF 1,98 s vs when 0,33 s, BroadcastHashJoin, Silver Parquet OK, 10,72 s |
| Partie 4 (local, 5 000 cmd) | 3 159 sommets / 3 434 arêtes, 6 composantes, AM==groupBy (0 écart), 19,75 s |
| Parties 5-6 | Scripts implémentés et compilés (`py_compile`), checkpoints/sinks/fenêtres conformes au sujet |

### 9.2 Commandes de reproduction
```bash
docker compose build && docker compose up -d
docker compose exec jupyter python3 /home/jovyan/src/smoke_test.py
docker compose exec jupyter python3 /home/jovyan/producer/producer.py --mode file --n 50000
docker compose exec jupyter python3 /home/jovyan/src/copy_to_lake.py
docker compose exec jupyter python3 /home/jovyan/src/part2_rdd_batch.py
docker compose exec jupyter python3 /home/jovyan/src/part3_spark_sql.py
docker compose exec jupyter python3 /home/jovyan/src/part4_graphframes.py
docker compose --profile streaming up -d producer
docker compose exec jupyter python3 /home/jovyan/src/part5_structured_streaming.py
docker compose exec jupyter python3 /home/jovyan/src/part6_production_pipeline.py
```

### 9.3 Livrables
- Code source : `docker-compose.yml`, `docker/`, `src/`, `producer/`, `tests/`, `README.md`.
- Documentation : `docs/manuel_projet.md`, `docs/synthese_parts_1_4.md`, `docs/suivi_decisions.md`.
- Rapport PDF : ce document.
- Captures : à compléter dans `docs/screenshots/` lors de l'exécution cluster.

### 9.4 Limites
L'exécution complète sur cluster Docker (Parties 2-6 sur 50 000 commandes) et la prise des captures obligatoires n'ont pas pu être finalisées dans cet environnement (Docker Desktop arrêté lors des dernières sessions). Les scripts sont néanmoins prêts et les résultats locaux valident la logique métier.

---

## 10. Conclusion

Ce projet a permis de construire un pipeline Big Data de bout en bout, depuis l'ingestion d'événements Kafka jusqu'à la production d'indicateurs Gold en Delta Lake. La mise en œuvre progressive (cluster, RDD, DataFrame/SQL, graphes, streaming, production) montre la complémentarité des API Spark : les RDD pour comprendre les fondations distribuées, les DataFrames pour la performance et la lisibilité, GraphFrames pour l'analyse relationnelle, et Structured Streaming pour le temps réel.

Les choix techniques effectués — schémas explicites, expressions natives plutôt qu'UDF, watermark, checkpoints, Delta Lake — répondent directement aux contraintes de qualité, performance et fiabilité du sujet. Les prochaines étapes sont l'exécution cluster complète, la collecte des captures de preuve et la publication du dépôt GitHub pour la soutenance.