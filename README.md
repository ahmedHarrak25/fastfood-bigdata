# Pipeline temps réel avec Spark et Kafka — Analyse des commandes FastFood.ma

> Projet Écosystème Big Data 2 — EMSI, 5ᵉ année génie informatique (2026-2027)
> Réalisé en binôme. Cahier des charges : `Projet_EcosystemeBigData2.pdf`.

## 1. Présentation

Conception et déploiement d'un pipeline de données temps réel pour FastFood.ma
(plateforme fictive de livraison de repas : Casablanca, Rabat, Marrakech,
Tanger). Les commandes arrivent en continu sous forme d'événements JSON dans
Kafka, sont traitées par Spark (SparkCore RDD, Spark SQL, GraphFrames,
Structured Streaming) et stockées dans un Data Lake MinIO (Bronze → Silver →
Gold, Parquet puis Delta Lake).

## 2. Architecture

```
producer.py ──> Kafka (topic orders, 3 partitions, mode KRaft)
                        │
                        ▼
              Spark Master (standalone, :8080)
              ├── Spark Worker 1 (2 coeurs, 2 Go)
              └── Spark Worker 2 (2 coeurs, 2 Go)
                        │
                        ▼
              MinIO (S3, :9000 API / :9001 console)
              lake/
              ├── bronze/orders_raw/    JSON bruts depuis Kafka
              ├── bronze/history/       historique batch (50 000 commandes)
              ├── silver/orders_clean/  Parquet nettoyé + enrichi
              ├── silver/orders_history/ Parquet partitionné par city
              ├── gold/kpi_city_10min/  Delta Lake (KPI)
              └── checkpoints/          checkpoints Structured Streaming
```

## 3. Stack technique (versions vérifiées — voir `tools/verify_versions.py`)

| Composant | Version | Source |
|---|---|---|
| Apache Spark | 3.5.9 (`apache/spark:3.5.9-python3`) | Docker Hub |
| Connecteur Kafka | `spark-sql-kafka-0-10_2.12:3.5.9`, `kafka-clients:3.4.1` | Maven Central |
| Apache Kafka | 3.7.1 (mode KRaft, sans ZooKeeper) | Docker Hub |
| MinIO | latest (quay.io) | quay.io |
| Delta Lake | 3.2.0 (`delta-spark_2.12`) | Maven Central |
| GraphFrames | `0.8.3-spark3.5-s_2.12` (jar) + module Python vendored | Spark Packages / GitHub |

Les JARs sont **pré-installés dans les images Docker** : aucun téléchargement
(`--packages`) au lancement des jobs.

## 4. Démarrage rapide

Prérequis : Docker Desktop (≥ 8 Go de RAM alloués) et Git.

```bash
docker compose build      # construit les images (JARs pré-téléchargés)
docker compose up -d      # démarre Kafka, Spark, MinIO, Jupyter
```

Au démarrage, deux conteneurs d'initialisation créent automatiquement :
- le topic Kafka `orders` avec **3 partitions** (`kafka-init`),
- le bucket MinIO **`lake`** (`minio-init`).

Interfaces :

| URL | Description |
|---|---|
| http://localhost:8080 | UI Spark Master (doit afficher 2 Workers actifs) |
| http://localhost:8081 / 8082 | UI des 2 Workers |
| http://localhost:4040 | UI de l'application Spark en cours (DAG, stages) |
| http://localhost:8888 | Jupyter Lab (token : `fastfood-emsi`, voir `.env`) |
| http://localhost:9001 | Console MinIO (`minioadmin` / `minioadmin123`) |

Vérification complète de la pile (cluster, S3A, Delta, Kafka, GraphFrames) :

```bash
docker compose exec jupyter python3 /home/jovyan/src/smoke_test.py
```

Vérification du topic Kafka :

```bash
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
```

Exécution de la Partie 1 :

```bash
docker compose exec jupyter python3 /home/jovyan/src/part1_cluster_check.py
```

Génération des données et exécution des Parties 2 à 4 (Jalon 1) :

```bash
docker compose exec jupyter python3 /home/jovyan/producer/producer.py --mode file --n 50000
docker compose exec jupyter python3 /home/jovyan/src/copy_to_lake.py
docker compose exec jupyter python3 /home/jovyan/src/part2_rdd_batch.py
docker compose exec jupyter python3 /home/jovyan/src/part3_spark_sql.py
docker compose exec jupyter python3 /home/jovyan/src/part4_graphframes.py
```

Exécution des Parties 5 et 6 (Jalon 2, streaming) :

```bash
# Lancer le producteur Kafka (20 evt/s) dans un terminal
docker compose --profile streaming up -d producer

# Partie 5 : lecture Kafka + console + Bronze brut + watermark
docker compose exec jupyter python3 /home/jovyan/src/part5_structured_streaming.py

# Partie 6 : dedup + enrichissement + Silver Parquet + Gold Delta + fenetres
docker compose exec jupyter python3 /home/jovyan/src/part6_production_pipeline.py

# Preuve de reprise (etape 6) : arreter P6 (Ctrl+C), laisser le producteur
# tourner 2 min, relancer P6 -> reprise au bon offset via checkpoint.
# Verification consumer groups :
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 --describe --all-groups
```

Tests du générateur (sur l'hôte, sans Docker) :

```bash
python -m unittest discover -s tests -v
```

## 5. Organisation du dépôt

```
├── docker-compose.yml          # orchestration (Kafka, Spark, MinIO, Jupyter)
├── .env                        # configuration centralisée (versions, identifiants)
├── docker/
│   ├── Dockerfile              # multi-stage : spark-base / jupyter / producer
│   └── kafka/init/create-topics.sh   # création du topic orders (3 partitions)
├── libs/graphframes-python/    # module Python GraphFrames 0.8.3 vendored
├── producer/
│   ├── producer.py             # générateur de commandes (modes file / kafka)
│   └── restaurants.json        # référentiel statique (200 restaurants)
├── src/
│   ├── common/                 # config, SparkSession, schémas, I/O (partagés)
│   ├── part1_cluster_check.py  # 1 script par partie (exigence du PDF)
│   ├── part2_rdd_batch.py      # SparkCore / RDD
│   ├── part3_spark_sql.py      # DataFrames + SQL + Parquet Silver
│   ├── part4_graphframes.py    # graphes (degrés, PageRank, motifs, AM)
│   ├── part5_structured_streaming.py  # Kafka -> Structured Streaming -> console/Bronze
│   ├── part6_production_pipeline.py   # dedup, Silver, Gold Delta, fenetres, reprise
│   ├── copy_to_lake.py         # copie de l'historique dans bronze/history
│   └── smoke_test.py           # test de santé de toute la pile
├── tests/test_producer.py      # conformité du générateur (6 tests)
├── notebooks/                  # exploration / soutenance
├── data/                       # fichiers générés (non versionnés)
├── docs/
│   ├── screenshots/            # les 8 captures obligatoires
│   ├── rapport/                # rapport final (10 pages max)
│   ├── suivi_decisions.md      # trace des décisions techniques
│   ├── synthese_parts_1_4.md   # récapitulatif du Jalon 1
│   └── GITHUB.md               # procédure de mise en ligne du dépôt
└── tools/verify_versions.py    # vérification des artefacts externes
```

## 6. État d'avancement

- [x] Étape 0 — environnement + versions vérifiées (`docs/suivi_decisions.md`)
- [x] Étape 1 — cluster Docker Compose **vérifié** (2 Workers, topic 3 partitions, bucket `lake`, smoke test 5/5)
- [x] Étape 2 — `producer.py` + `restaurants.json` (200 lignes, 6 tests de conformité OK)
- [x] Partie 2 — Traitement batch SparkCore (RDD) : `src/part2_rdd_batch.py`
- [x] Partie 3 — Spark SQL et DataFrames : `src/part3_spark_sql.py`
- [x] Partie 4 — GraphFrames : `src/part4_graphframes.py`
- [x] Partie 5 — Structured Streaming depuis Kafka : `src/part5_structured_streaming.py`
- [x] Partie 6 — Pipeline de production Spark-Kafka : `src/part6_production_pipeline.py`
- [ ] Exécution des Parties 2-6 sur le cluster + captures (DAG, explain, PageRank, console streaming, DESCRIBE HISTORY, consumer groups)
- [ ] Rapport PDF (10 pages) + préparation soutenance
- [ ] Dépôt GitHub ; procédure dans `docs/GITHUB.md`

Récapitulatif du Jalon 1 : [`docs/synthese_parts_1_4.md`](docs/synthese_parts_1_4.md).

## 7. Dépannage (FAQ)

| Problème | Solution |
|---|---|
| `docker` non reconnu | Installer Docker Desktop et le démarrer |
| `docker compose up` échoue : port déjà utilisé | Libérer le port (8080, 8888, 9000/9001, 9092) ou changer le mapping dans `docker-compose.yml` |
| Workers absents dans l'UI :8080 | `docker compose logs spark-worker-1` — le Worker retente la connexion au Master automatiquement |
| MinIO inaccessible depuis Spark | Vérifier que `S3_ENDPOINT=http://minio:9000` (nom de service Compose, pas localhost) |
| Données corrompues / recommencer à zéro | `docker compose down -v` (supprime aussi le volume MinIO) |
| Projet dans OneDrive : lenteur/verrous | Éviter d'éditer pendant les builds ; exclure le dossier de la synchro si possible |

## 8. Jalons

| Jalon | Contenu | Date |
|---|---|---|
| 1 | Parties 1 à 4 (batch et graphes) | **22/11/2026** |
| 2 | Parties 5 et 6 (streaming) + soutenance | **20/12/2026** |
