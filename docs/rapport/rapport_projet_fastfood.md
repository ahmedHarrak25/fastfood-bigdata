# Rapport de projet — Pipeline temps réel FastFood.ma

**Module :** Écosystème Big Data 2 — EMSI, 5e année génie informatique (2026-2027)  
**Binôme :** Ahmed Harrak & Zakariae Baya  
**Encadrante :** Samiya Qanoune  
**Dépôt :** projet local Git (procédure GitHub : `docs/GITHUB.md`)  
**Date :** 19/12/2026

---

## 1. Introduction et objectif

Le projet consiste à concevoir un pipeline de données pour **FastFood.ma** (livraison de repas à Casablanca, Rabat, Marrakech et Tanger). Les commandes arrivent sous forme d'événements JSON, sont traitées avec **Apache Spark** (batch + streaming) et stockées dans un **Data Lake MinIO** organisé en couches **Bronze / Silver / Gold**.

**Objectifs pédagogiques couverts :** architecture Spark, RDD, DataFrames/Spark SQL, GraphFrames, Structured Streaming Kafka, fenêtrage, Delta Lake et garanties de reprise (exactly-once).

**Stack déployée (Docker Compose) :**
| Composant | Version / rôle |
|---|---|
| Apache Spark | 3.5.9 standalone (1 Master + 2 Workers, 2 coeurs / 2 Go chacun) |
| Apache Kafka | 3.7.1, mode KRaft (sans ZooKeeper), topic `orders` (3 partitions) |
| MinIO | Stockage S3 compatible, bucket `lake` |
| JupyterLab | Driver PySpark (scripts montés depuis `src/`) |
| Delta Lake / GraphFrames | `delta-spark 3.2.0` / `graphframes 0.8.3-spark3.5` (JARs pré-installés) |

---

## 2. Architecture du pipeline

```text
producer.py  -->  Kafka (topic orders, 3 partitions)
                        |
                        v
              Spark Master (standalone :7077)
              +-- Worker 1 (2 coeurs, 2 Go)
              +-- Worker 2 (2 coeurs, 2 Go)
                        |
                        v
              MinIO S3 (bucket lake)
              +-- bronze/orders_raw/       JSON bruts (streaming)
              +-- bronze/history/          historique batch (JSONL)
              +-- silver/orders_clean/     Parquet nettoyé/enrichi (stream)
              +-- silver/orders_history/   Parquet partitionné city (batch)
              +-- gold/kpi_city_10min/     Delta Lake (KPI tumbling)
              +-- checkpoints/             offsets + état Structured Streaming
```

Le générateur `producer/producer.py` respecte le schéma du sujet (10 champs : `order_id`, `restaurant_id`, `customer_id`, `city`, `status`, `amount_mad`, `items_count`, `distance_km`, `courier_id`, `event_time` ISO-8601 UTC). Il injecte volontairement **~5 % d'événements en retard** (jusqu'à 15 min) et **~2 % de doublons** (même `order_id` et même `status`).

---

## 3. Partie 1 — Mise en place du cluster et positionnement

### 3.1 Mise en place
L'environnement est défini dans `docker-compose.yml` (Kafka KRaft, Spark Master/2 Workers, MinIO, Jupyter). Les initialisations automatiques créent le topic `orders` (3 partitions) et le bucket `lake`. Le script `src/part1_cluster_check.py` crée une `SparkSession` connectée à `spark://spark-master:7077` et affiche version, master, appName et parallélisme.

**Résultats vérifiés sur le cluster (04/11/2026) :**

| Vérification | Résultat |
|---|---|
| Spark Master UI (:8080) | 2 Workers actifs (ALIVE) |
| Topic `orders` | 3 partitions (leaders + ISR) |
| Bucket MinIO `lake` | créé et visible |
| SparkSession | Spark 3.5.9, `defaultParallelism = 4` |
| Smoke test (`smoke_test.py`) | 5/5 (cluster, S3A/Parquet, Delta + DESCRIBE HISTORY, Kafka, GraphFrames) |

### 3.2 Rôle des composants Spark
- **Driver** : processus qui exécute le programme PySpark, construit le DAG logique, planifie les tâches et collecte les résultats. Dans notre déploiement, c'est le conteneur Jupyter qui lance les scripts.
- **Cluster Manager** : Spark Master standalone (`spark://spark-master:7077`) ; il reçoit la demande du Driver et alloue des ressources sur les Workers.
- **Executors** : processus JVM lancés sur les Workers (`spark-worker-1/2`) ; ils exécutent les tâches, stockent les partitions en cache/mémoire et renvoient les résultats au Driver.
- **SparkContext** : point d'entrée bas niveau de l'API RDD ; il gère la connexion au cluster, la création des RDD et le suivi du lineage. `SparkSession` l'encapsule (et expose aussi DataFrame/SQL).

### 3.3 Deux limites de MapReduce corrigées par Spark
1. **Écritures disque intermédiaires** : MapReduce écrit chaque étape sur HDFS. Spark garde les données en mémoire entre transformations (et ne matérialise que les shuffles), ce qui accélère le calcul du CA/panier moyen sur 50 000 commandes (enchaînement `filter -> map -> reduceByKey`).
2. **Modèle rigide et sans optimiseur** : MapReduce impose map/reduce et n'optimise pas le plan. Spark offre des API riches (RDD/DataFrame/SQL/streaming) et Catalyst optimise les requêtes (ex. jointure commandes-restaurants par broadcast, fenêtres streaming en micro-batches).

---

## 4. Partie 2 — Traitement batch avec SparkCore (RDD)

**Script :** `src/part2_rdd_batch.py` (source : `lake/bronze/history/`, repli local).

**Traitements réalisés :**
- `sc.textFile` + `json.loads` (lignes invalides comptées/rejetées).
- `filter(status == "DELIVERED")`, puis `cache()` du RDD.
- CA total par ville : `map(city, amount) + reduceByKey(add)`.
- Panier moyen par ville : `map(city, (amount,1)) + reduceByKey(add_pairs)` en **un seul passage** (une seule lecture/shuffle).
- Top 5 restaurants par commandes livrées : `takeOrdered(5, key=(-count, id))`.
- `toDebugString()` affiché ; distinction **transformations lazy** / **actions eager**.

**Shuffle :** `reduceByKey` combine localement côté map puis échange les clés entre Executors (shuffle) pour regrouper les valeurs d'une même ville sur une même partition ; cela crée une frontière de stage visible dans Spark UI.

**Tolérance aux pannes (lineage) :** un RDD conserve le graphe des transformations qui l'ont produit. Si une partition est perdue, Spark la recalcule depuis son parent (recomputation), sans répliquer les données. Le `cache()` évite de rejouer le parsing JSON.

**Validation locale (29/11/2026, PySpark local[2], 5 000 commandes) :** 5 000 lignes, 0 rejetée, CA/panier moyen/top 5 calculés, temps 17,95 s. (Exécution cluster 50 000 + capture DAG : à réaliser.)

---

## 5. Partie 3 — Spark SQL et DataFrames

**Script :** `src/part3_spark_sql.py`.

**Traitements réalisés :**
- Lecture avec **schémas explicites** `StructType` (`common/schemas.py`), sans inférence.
- CA par ville calculé en **API DataFrame** (`groupBy/agg`) puis en **SQL** (`createOrReplaceTempView` + `spark.sql`) ; assertion d'égalité.
- Jointure commandes ↔ `restaurants.json` (référentiel 200 lignes, indice `broadcast`) ; **CA par catégorie et par ville**.
- `distance_band` : UDF Python comparée à `when/otherwise` (natif), avec mesure des temps et contrôle d'égalité.
- Écriture **Parquet partitionné par `city`** : `lake/silver/orders_history/`.
- `explain(True)` sur la jointure (plans logique/optimisé/physique) et détection de la stratégie.

**Pourquoi `when/otherwise` est plus rapide qu'une UDF Python :** l'UDF sérialise chaque ligne vers un processus Python (coût de pont JVM↔Python, pas de codegen). L'expression native reste dans la JVM, est optimisée par Catalyst et compilée par Tungsten (whole-stage codegen, exécution colonnaire).

**RDD vs DataFrame vs Dataset :**

| API | Typage | Optimisation | Usage |
|---|---|---|---|
| RDD | objets Python, dynamique | aucune (DAG manuel) | Partie 2, contrôle bas niveau |
| DataFrame | schéma à l'exécution | Catalyst + Tungsten | Parties 3-6 |
| Dataset | typage statique (Scala/Java) | comme DataFrame | non disponible en PySpark |

**Validation locale (29/11/2026) :** CA DataFrame == SQL OK ; UDF 1,98 s vs `when/otherwise` 0,33 s ; Parquet Silver 3 496 lignes (4 partitions ville) ; jointure physique **BroadcastHashJoin** ; temps 10,72 s.

---

## 6. Partie 4 — Analyse de graphes avec GraphFrames

**Script :** `src/part4_graphframes.py` (source : Silver, repli Bronze).

**Modèle :** sommets = clients (`type=client`) et restaurants (`type=restaurant`, city, category) avec `id` obligatoire ; arêtes = client -> restaurant (`src`, `dst`) avec `order_count` et `total_amount`.

**Traitements réalisés :**
- Construction du `GraphFrame` (comptage sommets/arêtes).
- `inDegrees` : top 10 restaurants par nombre de clients distincts ; `outDegrees` : top 10 clients par nombre de restaurants distincts.
- `pageRank(resetProbability=0.15, maxIter=10)` : top 10 restaurants influents, comparé au top 5 volume de la Partie 2.
- `connectedComponents()` (après `setCheckpointDir`) : nombre de composantes et taille de la plus grande.
- Motif `find("(c)-[e1]->(r1); (c)-[e2]->(r2)")` + filtre même catégorie : clients multi-restaurants même catégorie, puis recommandation simple (restaurant populaire non visité).
- `aggregateMessages` : CA reçu par restaurant (message montant vers `dst`), vérifié par `groupBy` (écart 0 attendu).

**Pourquoi PageRank diffère du top volume (Partie 2) :** la Partie 2 classe par volume brut de commandes. PageRank mesure l'**influence structurelle** : un restaurant relié à des clients actifs pèse davantage ; la normalisation par degré modifie le classement.

**GraphX vs GraphFrames / Pregel :** GraphX = API RDD Scala (`Graph[VD,ED]`), bas niveau, sans optimiseur SQL. GraphFrames = API **DataFrame** (PySpark), motifs `find()` déclaratifs, optimisation Catalyst — d'où son choix ici. **Pregel** est le modèle de calcul itératif : à chaque superstep, chaque sommet envoie des messages à ses voisins, agrège ceux reçus, met à jour son état, jusqu'à convergence (PageRank) ou un tour (`aggregateMessages`).

**Point technique (tracé D18-D19) :** GraphFrames 0.8.3 + Spark 3.5 peut produire des composantes erronées avec AQE activé (issue #453 / SPARK-50992) et OOM au plan ; le script désactive `spark.sql.adaptive.enabled` et met vertices/edges en cache.

**Validation locale (29/11/2026) :** 3 159 sommets / 3 434 arêtes ; 6 composantes (plus grande : 3 079) ; `aggregateMessages` == `groupBy` (0 écart) ; temps 19,75 s.

---

## 7. Partie 5 — Structured Streaming depuis Kafka

**Script :** `src/part5_structured_streaming.py` (consomme le topic `orders`).

**Traitements réalisés :**
- Source : `readStream.format("kafka")` (bootstrap/topic depuis `common/config.py`).
- Parsing : `from_json` avec `ORDERS_SCHEMA` explicite (même schéma que Partie 3).
- Sink console **append** : flux brut parsé, micro-batches (`trigger processingTime`).
- Sink Bronze : payload JSON brut (1 ligne = 1 événement) dans `lake/bronze/orders_raw/`, partitionné par date d'ingestion, **checkpoint dédié**.
- Agrégation : nombre de commandes par ville et statut (console, **complete**).
- **Watermark 10 minutes** sur `event_time`.

**Watermark (exemple demandé) :** avec un watermark de 10 min, si le max `event_time` observé est 12:30, la borne devient 12:20. Un événement arrivé avec 15 min de retard (event_time 12:05) est sous la borne : il est trop tard pour les agrégations fenêtrées / la déduplication avec watermark (état purgé) et sera écarté de ces calculs. Les ~5 % d'événements tardifs du producteur illustrent ce cas. Le sink Bronze append (sans agrégation) conserve la donnée brute.

**Modèle streaming :** source -> transformations -> sink sur une **table infinie**. **Micro-batch** (défaut, `trigger(processingTime=...)`) : latence de quelques secondes, bon compromis. **Continu** (`continuous`) : latence ms mais expérimental/limité. Modes de sortie : **append** (nouvelles lignes seulement), **update** (lignes modifiées), **complete** (résultat entier, utile pour agrégations bornées).

---

## 8. Partie 6 — Pipeline de production Spark-Kafka

**Script :** `src/part6_production_pipeline.py`.

**Traitements réalisés :**
- **Dédoublonnage** : `dropDuplicates(["order_id","status"])` combiné au watermark 10 min (état borné, élimine les ~2 % de doublons).
- **Enrichissement** : jointure **stream-static** avec le référentiel restaurants (broadcast côté statique) + colonne `distance_band` (`when/otherwise`).
- **Silver** : flux enrichi en **Parquet** `lake/silver/orders_clean/`, partitionné par `city` et `event_date`, checkpoint dédié.
- **Fenêtres** (watermark 10 min) :
  - *Tumbling* 10 min : nombre de commandes et CA par ville ;
  - *Sliding* 10 min, glissement 5 min : taux d'annulation par ville ;
  - *Session* (inactivité 5 min) par `courier_id` : durée de session (fin - début).
- **Gold** : KPI tumbling écrits en **Delta Lake** `lake/gold/kpi_city_10min/` (checkpoint dédié), puis relecture batch et `DESCRIBE HISTORY`.
- **Reprise offsets** : arrêt du script, producteur actif 2 min, redémarrage -> reprise au bon offset grâce au checkpoint (`checkpoints/.../offsets`) ; comparaison avec `kafka-consumer-groups.sh --describe`.

**Exactly-once (garantie pratique) :** (1) **source rejouable** (Kafka conserve les messages, lecture par offset), (2) **checkpoint** (offsets + état d'agrégation persistés), (3) **sink idempotent/transactionnel** (Delta Lake : journal `_delta_log` atomique). Ensemble, un micro-batch rejoué ne produit ni perte ni doublon. À l'inverse, un **sink console** n'offre pas l'exactly-once : pas de commit atomique offset/écriture et affichage non idempotent.

---

## 9. Validation, limites et livrables

**Validé :**
- Partie 1 vérifiée sur cluster Docker (04/11/2026) : 2 workers, topic 3 partitions, bucket `lake`, smoke test 5/5.
- Générateur : 51 037 événements générés (5 000 de base + retards/doublons), 2 527 retards (4,95 %), 1 037 doublons (2,03 %) ; **6 tests unitaires OK** (`tests/test_producer.py`).
- Parties 2-4 exécutées localement sur 5 000 commandes (PySpark 3.5.9) avec résultats cohérents (voir sections 4-6).
- Parties 5-6 : scripts implémentés et compilés (`py_compile`), conformes au sujet.

**Limites / reste à faire :**
- Exécution Parties 2-6 sur le cluster Docker avec jeu complet 50 000 + captures d'écran obligatoires (`docs/screenshots/`).
- Rapport final à compléter avec captures réelles ; dépôt GitHub à pousser (remote non configuré).

**Reproduction (résumé) :** `docker compose build && docker compose up -d` puis exécuter `smoke_test`, `part1` à `part6` via `docker compose exec jupyter python3 ...` (commandes détaillées dans `README.md`).

---

## 10. Conclusion

Le projet met en place une chaîne Big Data complète et cohérente : ingestion Kafka, traitements Spark batch (RDD/DataFrame/SQL) et graphe (GraphFrames), puis streaming temps réel jusqu'au Data Lake Delta. Les choix techniques (schémas explicites, when/otherwise, watermark, checkpoints, Delta) répondent aux contraintes de qualité, performance et fiabilité attendues par le sujet. Les validations réalisées confirment la conformité fonctionnelle du code ; la dernière étape est l'exécution cluster filmée par les captures et la publication du dépôt.