"""Configuration centralisée du pipeline FastFood.ma.

Toutes les valeurs partagées (endpoints, chemins du Data Lake) sont définies
ICI une seule fois. Les variables d'environnement (fournies par Docker Compose)
ont priorité : on peut surcharger la configuration sans modifier le code,
ce qui sépare proprement configuration, logique métier et exécution.
"""

import os

# --- Spark -------------------------------------------------------------------
# URL du Spark Master en mode standalone (cf. cahier des charges, Partie 1).
SPARK_MASTER_URL = os.environ.get("SPARK_MASTER_URL", "spark://spark-master:7077")

# Préfixe des appName : chaque partie a son nom distinct dans l'UI Spark.
APP_NAME_PREFIX = "fastfood-ma"

# --- MinIO (stockage objet compatible S3) -------------------------------------
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.environ.get("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.environ.get("S3_SECRET_KEY", "minioadmin123")

# --- Kafka ---------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_TOPIC_ORDERS = "orders"

# --- Organisation du Data Lake (cf. cahier des charges, section 2.2) -----------
LAKE_BUCKET = "lake"
LAKE_ROOT = f"s3a://{LAKE_BUCKET}"

PATH_BRONZE_ORDERS_RAW = f"{LAKE_ROOT}/bronze/orders_raw"
PATH_BRONZE_HISTORY = f"{LAKE_ROOT}/bronze/history"
PATH_BRONZE_RESTAURANTS = f"{LAKE_ROOT}/bronze/restaurants"
PATH_SILVER_ORDERS_CLEAN = f"{LAKE_ROOT}/silver/orders_clean"
PATH_SILVER_ORDERS_HISTORY = os.environ.get(
    "SILVER_ORDERS_HISTORY_PATH", f"{LAKE_ROOT}/silver/orders_history")
PATH_GOLD_KPI_CITY_10MIN = f"{LAKE_ROOT}/gold/kpi_city_10min"
PATH_CHECKPOINTS = os.environ.get("CHECKPOINTS_PATH", f"{LAKE_ROOT}/checkpoints")

# --- Fichiers locaux générés par producer.py (Étape 2) -----------------------
# Dans le conteneur Jupyter, ./data est monté sur /home/jovyan/data et
# ./producer sur /home/jovyan/producer (voir docker-compose.yml). Les chemins
# peuvent être surchargés par variables d'environnement pour un test local.
PATH_HISTORY_LOCAL = os.environ.get(
    "ORDERS_HISTORY_PATH", "/home/jovyan/data/orders_history.jsonl")
PATH_RESTAURANTS_LOCAL = os.environ.get(
    "RESTAURANTS_PATH", "/home/jovyan/producer/restaurants.json")

# NOTE : les JARs additionnels (Delta, Kafka, GraphFrames, S3A) sont déclarés
# dans /opt/spark/conf/spark-defaults.conf, généré au build par docker/Dockerfile
# (source unique) via spark.driver/executor.extraClassPath.
