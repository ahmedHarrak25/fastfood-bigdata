# Synthèse des parties 1 à 4 — Pipeline FastFood.ma

> Projet Écosystème Big Data 2 — EMSI, 5ᵉ année génie informatique (2026-2027)
> Jalon 1 (Parties 1 à 4) — échéance du cahier des charges : **22/11/2026**
> Document de synthèse rédigé le **29/11/2026**. Cahier des charges : `../Projet_EcosystemeBigData2.pdf`.

---

## 1. État d'avancement réel

| Partie | Contenu | Fichiers produits | État |
|---|---|---|---|
| 1 | Mise en place du cluster et positionnement | `docker-compose.yml`, `docker/Dockerfile`, `src/part1_cluster_check.py`, `src/smoke_test.py`, `src/common/*` | ✅ Terminé et vérifié sur cluster (voir §2) |
| — | Générateur de données (prérequis des parties 2-4) | `producer/producer.py`, `producer/restaurants.json` (200 lignes), `tests/test_producer.py` | ✅ Terminé et testé en local (6 tests OK) |
| 2 | Traitement batch avec SparkCore (RDD) | `src/part2_rdd_batch.py`, `src/copy_to_lake.py` | ✅ Script livré et **exécuté en local** — ⚠️ exécution sur le cluster + capture DAG à faire |
| 3 | Spark SQL et DataFrames | `src/part3_spark_sql.py` | ✅ Script livré et **exécuté en local** — ⚠️ exécution sur le cluster + capture `explain(True)` à faire |
| 4 | Analyse de graphes avec GraphFrames | `src/part4_graphframes.py`, module vendored dans `libs/` | ✅ Script livré et **exécuté en local** — ⚠️ exécution sur le cluster + capture PageRank à faire |

**Important :** Docker Desktop était **arrêté** au moment de la rédaction. Les trois scripts ont donc été validés sur une installation PySpark locale (mode `local[2]`) avec un échantillon de 5 000 commandes — voir §7 pour les résultats. Les éléments déjà vérifiés en direct sur le cluster le 04/11/2026 sont détaillés en §2. Les commandes à lancer sur le cluster sont données en §8.

---

## 2. Partie 1 — Mise en place du cluster et positionnement

### 2.1 Ce qui a été fait

Un environnement Docker Compose complet a été écrit et déployé :

- **Kafka 3.7.1** en mode **KRaft** (broker + controller, sans ZooKeeper), avec création automatique du topic `orders` à **3 partitions** (`docker/kafka/init/create-topics.sh`) ;
- **Spark 3.5.9 standalone** : 1 Master (UI `:8080`) et **2 Workers** (2 cœurs / 2 Go chacun, UI `:8081` et `:8082`) ;
- **MinIO** compatible S3 (API `:9000`, console `:9001`) avec bucket **`lake`** créé au démarrage ;
- **JupyterLab** (`:8888`) montant `src/`, `producer/`, `data/` et `libs/`, avec PySpark 3.5.9, Delta Lake 3.2.0, GraphFrames 0.8.3 et tous les JARs pré-installés dans les images (aucun `--packages` au lancement) ;
- `src/part1_cluster_check.py` affiche version, master, `appName` et `sc.defaultParallelism` ;
- `src/smoke_test.py` valide en 5 points : cluster, S3A/Parquet, Delta + `DESCRIBE HISTORY`, connecteur Kafka, GraphFrames.

### 2.2 Résultats vérifiés sur le cluster vivant (04/11/2026)

| Exigence | Résultat |
|---|---|
| UI Spark Master avec 2 Workers | `Alive Workers: 2` ✅ |
| Topic `orders`, 3 partitions | `PartitionCount: 3` (leaders + ISR) ✅ |
| Bucket MinIO `lake` | créé et listé via `mc` ✅ |
| SparkSession `spark://spark-master:7077` | Spark 3.5.9, `defaultParallelism = 4` ✅ |
| Smoke test complet | 5/5 ✅ |

### 2.3 Positionnement théorique (question du jury)

- **Driver** : processus qui exécute le `main()` Python, construit le plan (DAG), le soumet au Cluster Manager et collecte les résultats. Ici c'est le conteneur `jupyter`.
- **Cluster Manager** : standalone Spark Master (`spark://spark-master:7077`) ; il alloue les Executors sur les Workers.
- **Executors** : JVM sur `spark-worker-1` et `spark-worker-2` ; ils exécutent les tâches, gardent les données en cache et rapportent au Driver. L'allocation étant **asynchrone**, `wait_for_executors()` dans `common/spark.py` attend leur enregistrement avant de lire `defaultParallelism`.
- **SparkContext** : point d'entrée historique de l'API bas niveau ; il gère le scheduling, la mémoire et le lineage des RDD. La `SparkSession` l'encapsule pour les API DataFrame/SQL.

**Deux limites de MapReduce corrigées par Spark, reliées au projet :**
1. MapReduce écrit chaque étape intermédiaire sur HDFS (disque) : ici, le calcul du CA par ville enchaîne `filter → map → reduceByKey` ; Spark garde ces étapes en mémoire et ne matérialise que les shuffle, ce qui accélère l'analyse des 50 000 commandes.
2. MapReduce impose un modèle rigide `map` puis `reduce` et ne possède pas d'optimiseur de requête : ici, la jointure commandes ↔ restaurants (Partie 3) est optimisée par Catalyst (broadcast de la petite table) et les fenêtres temporelles du streaming sont exécutées en micro-batches.

---

## 3. Données générées (prérequis des parties 2 à 4)

`producer/producer.py` respecte strictement le schéma JSON du PDF (10 champs : `order_id`, `restaurant_id`, `customer_id`, `city`, `status`, `amount_mad`, `items_count`, `distance_km`, `courier_id`, `event_time` au format ISO-8601 `...Z`).

Deux modes : `--mode file --n 50000` (historique `orders_history.jsonl`) et `--mode kafka --rate 20` (publication dans `orders`, clé = `order_id`). Le générateur injecte volontairement des cas réels :

- **~5 % d'événements en retard**, d'au plus **15 minutes** ;
- **~2 % de doublons** (copie exacte : même `order_id` **et** même `status`).

`producer/restaurants.json` contient **200 restaurants** (50 par ville) sur 4 villes et 8 catégories (pizza, tacos, sushi, marocain, burger, grillade, pates, dessert), avec latitude et longitude.

**Vérification réelle effectuée en local :**

```text
python producer/producer.py --mode file --n 50000 --output data/orders_history.jsonl
-> 51 037 événements écrits | 2 527 retards (4,95 %) | 1 037 doublons (2,03 %)
python -m unittest discover -s tests -v
-> Ran 6 tests ... OK
```

Les tests (`tests/test_producer.py`) contrôlent le schéma exact, la cohérence ville/restaurant, le taux et la borne des retards, et la nature exacte des doublons.

---

## 4. Partie 2 — Traitement batch avec SparkCore (RDD)

### 4.1 Ce que fait `src/part2_rdd_batch.py`

1. `sc.textFile(history)` puis `json.loads` par ligne (les lignes invalides sont comptées et rejetées) ;
2. `filter(status == "DELIVERED")` ; le RDD resultat est mis en cache ;
3. `map(city → amount)` + `reduceByKey(add)` → **chiffre d'affaires total par ville** ;
4. `map(city → (amount, 1))` + `reduceByKey(add_pairs)` → **somme et nombre en un seul passage**, puis **panier moyen par ville** (une seule lecture et un seul shuffle, au lieu de deux agrégations séparées ; `aggregateByKey` avec `(0.0, 0)` donnerait le même résultat) ;
5. `reduceByKey` puis `takeOrdered(5, key=(-count, id))` → **top 5 des restaurants** par commandes livrées ;
6. `toDebugString()` affiche le **lineage**, et le script distingue explicitement transformations (lazy) et actions (eager) ;
7. Le script affiche les explications théoriques et le temps total, à comparer avec la Partie 3.

Le script lit `s3a://lake/bronze/history/` en priorité, avec repli sur le fichier local généré par `producer.py` (via `common/data_io.py`).

### 4.2 Shuffle et tolérance aux pannes (questions du jury)

- **Shuffle** : `reduceByKey` combine d'abord les valeurs localement sur chaque Executor (map-side combine), puis échange les paires clé/valeur entre Executors pour que toutes les valeurs d'une même ville se retrouvent sur la même partition. Cet échange réseau matérialise une frontière de **stage** dans le DAG et peut être observé dans l'onglet *Stages* de Spark UI (`:4040`).
- **Tolérance aux pannes** : le RDD mémorise son **lineage** (la chaîne de transformations qui l'a produit). Si une partition est perdue, le Driver demande simplement son recalcul à partir du RDD parent — pas besoin de répliquer les données. Le `cache()` sur `delivered` évite de rejouer le parsing JSON à chaque action.

### 4.3 Capture à fournir

Capture du **DAG et des stages** dans Spark UI (`:4040`) pendant l'exécution : `docs/screenshots/03-spark-ui-dag-p2.png`.

---

## 5. Partie 3 — Spark SQL et DataFrames

### 5.1 Ce que fait `src/part3_spark_sql.py`

1. Lecture de `orders_history.jsonl` et `restaurants.json` avec des **`StructType` explicites** (`common/schemas.py`) : aucune inférence de schéma ;
2. CA par ville calculé deux fois — en **API DataFrame** (`groupBy`/`agg`) et en **SQL** (`createOrReplaceTempView` + `spark.sql`) — avec assertion d'égalité ;
3. Jointure avec le référentiel (indice `broadcast` sur les 200 restaurants) et **CA par catégorie et par ville** ;
4. UDF `distance_band` (`court` < 2 km, `moyen` 2-5 km, `long` > 5 km) comparée à l'expression native `when/otherwise`, avec mesure des deux temps et contrôle d'égalité des résultats ;
5. Écriture du résultat nettoyé en **Parquet partitionné par `city`** dans `s3a://lake/silver/orders_history/` ;
6. `explain(True)` sur la jointure : plans logique, analysé, optimisé (Catalyst) et physique ; détection programmatique de `BroadcastHashJoin` ou `SortMergeJoin` ;
7. Comparaison RDD / DataFrame / Dataset affichée avec les temps mesurés.

### 5.2 Pourquoi `when/otherwise` est plus rapide que l'UDF

L'UDF Python sérialise chaque ligne vers le processus Python et revient à la JVM : coût de pont + pas de codegen. L'expression `when/otherwise` reste dans la JVM, est réécrite par Catalyst et compilée en bytecode par Tungsten (whole-stage codegen), traitée au format colonnaire. Les deux donnent exactement les mêmes bandes (contrôle automatique dans le script).

### 5.3 RDD vs DataFrame vs Dataset (question du jury)

| API | Typage | Optimisation | Usage ici |
|---|---|---|---|
| RDD | dynamique (objets Python) | aucune (le développeur écrit le DAG) | Partie 2, bas niveau, contrôle fin |
| DataFrame | schéma connu à l'exécution | Catalyst + Tungsten (codegen, columnar, pruning de colonnes) | Partie 3 et suites |
| Dataset | statique (Scala/Java) | mêmes optimisations que DataFrame | non disponible en PySpark (équivalent = DataFrame) |

### 5.4 Captures à fournir

`explain(True)` commenté : `docs/screenshots/04-explain-p3.png` ; DAG Spark UI Partie 3 : `docs/screenshots/05-spark-ui-dag-p3.png` ; Parquet partitionné visible dans MinIO via `mc ls --recursive local/lake/`.

---

## 6. Partie 4 — Analyse de graphes avec GraphFrames

### 6.1 Modèle du graphe

- **Sommets** (`id` obligatoire) : clients (`type=client`) et restaurants (`type=restaurant`, avec `city`, `category`) ;
- **Arêtes** (`src`, `dst` obligatoires) : une arête **client → restaurant** par couple distinct, avec `order_count` et `total_amount`.

Source : couche **Silver** de la Partie 3 (commandes `DELIVERED` uniquement), avec repli sur la couche Bronze si Silver n'est pas encore écrite.

### 6.2 Algorithmes exécutés par `src/part4_graphframes.py`

| Étape du PDF | Ce que fait le script |
|---|---|
| `inDegrees` | top 10 des restaurants avec le plus de **clients distincts** |
| `outDegrees` | top 10 des clients fréquentant le plus de **restaurants distincts** |
| `pageRank(0.15, 10)` | top 10 des restaurants les plus influents, comparé au top 5 de la Partie 2 |
| `connectedComponents()` | nombre de composantes et taille de la plus grande (après `sc.setCheckpointDir`) |
| `find("(c)-[e1]->(r1); (c)-[e2]->(r2)")` | clients ayant commandé **deux restaurants de la même catégorie** + recommandation simple du restaurant le plus « populaire » de cette catégorie pas encore visité |
| `aggregateMessages` | CA reçu par chaque restaurant (message = `total_amount` envoyé vers `dst`) ; **vérifié par un `groupBy`** (0 écart attendu) |

> ⚠️ **Piège vérifié** : GraphFrames 0.8.3 + Spark 3.5 donne des composantes **erronées** quand l'AQE est activé (issue #453 / SPARK-50992) et peut OOM lors de la construction du plan. Le script désactive donc `spark.sql.adaptive.enabled` et met les sommets/arêtes en cache avant `connectedComponents()` (voir `suivi_decisions.md`, D18-D19). C'est un point excellent à mentionner en soutenance.

### 6.3 Explication de la différence avec la Partie 2

La Partie 2 classe les restaurants par **volume brut** de commandes livrées. PageRank classe par **influence structurelle** : un restaurant connecté à des clients eux-mêmes très actifs pèse davantage, et la normalisation par le degré des voisins modifie l'ordre. Les deux classements ne doivent donc pas coïncider exactement — c'est précisément l'intérêt de l'analyse de graphe.

### 6.4 GraphX vs GraphFrames ; modèle Pregel (question du jury)

- **GraphX** : API RDD/Scala, type `Graph[VD, ED]`, algorithmes via Pregel, pas d'optimiseur de requête.
- **GraphFrames** : API **DataFrame**, motifs déclaratifs avec `find()`, optimisation **Catalyst**, disponible en **PySpark** — c'est pourquoi nous l'utilisons ici (le jar `graphframes:graphframes:0.8.3-spark3.5-s_2.12` est pré-installé et le module Python est vendored dans `libs/`).
- **Pregel** : à chaque itération, chaque sommet envoie un message à ses voisins, agrège les messages reçus, met à jour son état, puis recommence jusqu'à convergence ou nombre d'itérations fixé. PageRank (10 itérations ici) et `aggregateMessages` (un tour de messages) en sont des cas particuliers.

### 6.5 Capture à fournir

Top 10 PageRank + nombre de composantes connexes : `docs/screenshots/06-pagerank-composantes.png`.

---

## 7. Vérification locale effectuée le 29/11/2026

Docker étant arrêté, les trois scripts ont été rejoués sur une installation
PySpark 3.5.9 en mode `local[2]` avec un échantillon de **5 000 commandes** et
le jar GraphFrames 0.8.3. Résultats réels :

| Script | Résultat |
|---|---|
| Partie 2 | 5 000 lignes lues, 0 rejetée ; CA/panier moyen par ville et top 5 affichés ; 17,95 s |
| Partie 3 | CA DataFrame == SQL ✅ ; UDF Python **1,98 s** vs `when/otherwise` **0,33 s** ; Parquet Silver 3 496 lignes partitionné en 4 villes ; jointure physiquement **BroadcastHashJoin** ; 10,72 s |
| Partie 4 | 3 159 sommets / 3 434 arêtes ; 6 composantes connexes (la plus grande : 3 079 sommets) ; recommandation `R-199 (Pizza Marrakech 199)` ; `aggregateMessages` vs `groupBy` : **0 écart** ; 19,75 s |

Les seules traces d'erreur restantes sont des avertissements de nettoyage du
répertoire temporaire de Spark sous Windows (`ShutdownHookManager`), sans
incidence sur les calculs. Le générateur passe par ailleurs **6 tests unitaires**
de conformité (schéma, retards, doublons, référentiel).

---

## 8. Commandes de reproduction (à exécuter sur le cluster)

```bash
# 0. Démarrer la pile (Docker Desktop doit être lancé)
docker compose build
docker compose up -d

# 1. Vérification du cluster
docker compose exec jupyter python3 /home/jovyan/src/part1_cluster_check.py
docker compose exec jupyter python3 /home/jovyan/src/smoke_test.py

# 2. Générer 50 000 commandes puis les copier dans lake/bronze/history/
docker compose exec jupyter python3 /home/jovyan/producer/producer.py --mode file --n 50000
docker compose exec jupyter python3 /home/jovyan/src/copy_to_lake.py
docker compose exec jupyter python3 /home/jovyan/src/part2_rdd_batch.py

# 3. Spark SQL / DataFrames
docker compose exec jupyter python3 /home/jovyan/src/part3_spark_sql.py

# 4. GraphFrames
docker compose exec jupyter python3 /home/jovyan/src/part4_graphframes.py

# Tests du générateur (sur l'hôte, sans Docker)
python -m unittest discover -s tests -v
```

---

## 9. Ce qui reste à faire avant de rendre le Jalon 1

1. **Rejouer les trois scripts sur le cluster Docker** (validés en mode local) et relever les résultats sur 50 000 commandes.
2. **Réaliser les captures obligatoires** manquantes dans `docs/screenshots/` : Spark Master (2 Workers), console MinIO (`lake`), DAG/stages Parties 2 et 3, `explain(True)`, PageRank + composantes connexes, `mc ls --recursive local/lake/`. Les captures des Parties 5/6 (sink console, `DESCRIBE HISTORY`, consumer groups) concernent le Jalon 2.
3. **Rédiger le rapport PDF final (10 pages max)** en s'appuyant sur les §2, 4.2, 5.2-5.3 et 6.3-6.4 ci-dessus.
4. **Créer le dépôt GitHub et pousser le projet** : procédure dans `GITHUB.md`.

> Ce document est un récapitulatif construction par construction. Les décisions techniques détaillées (versions, pièges de classloader, catalogue Delta, images MinIO, etc.) sont tracées dans `suivi_decisions.md`.
