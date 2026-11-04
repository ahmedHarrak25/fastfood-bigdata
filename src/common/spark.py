"""Fabrique de SparkSession : point d'entrée unique de toutes les parties.

Chaque script partN_*.py appelle get_spark_session(...) au lieu de construire
lui-même une SparkSession : la configuration n'est jamais dupliquée et le
comportement est identique partout (séparation config / logique métier).
"""

import time

from pyspark.sql import SparkSession

from common.config import (
    S3_ACCESS_KEY,
    S3_ENDPOINT,
    S3_SECRET_KEY,
    SPARK_MASTER_URL,
)


def get_spark_session(app_name: str) -> SparkSession:
    """Crée (ou récupère) la SparkSession du Driver, connectée au Master standalone.

    Les JARs nécessaires (connecteur Kafka, Delta Lake, GraphFrames, S3A) sont
    pré-installés dans /opt/spark/jars des images Docker. Ils sont rendus
    visibles au Driver par l'ENV PYSPARK_SUBMIT_ARGS (--jars) et aux Executors
    par spark-defaults.conf (spark.jars), tous deux générés dans le Dockerfile.

    Les configs spark.hadoop.* sont propagées automatiquement aux Executors
    par Spark : MinIO est donc accessible depuis tout le cluster.
    """
    return (
        SparkSession.builder
        .appName(app_name)
        .master(SPARK_MASTER_URL)
        # --- Accès S3A vers MinIO ---
        .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", S3_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Provider explicite : sans lui, S3A essaie la chaîne par défaut qui se
        # termine par les credentials EC2 (inexistants ici) et échoue.
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # --- Delta Lake (extension SQL + catalogue Delta) ---
        # ATTENTION : depuis Delta 2.x/3.x le catalogue est
        # org.apache.spark.sql.delta.catalog.DeltaCatalog — le nom
        # io.delta.sql.DeltaCatalog cité par d'anciens tutoriels n'existe
        # plus dans les jars (cause d'une ClassNotFoundException).
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        # --- Réglages adaptés à notre petit cluster (2 Workers x 2 coeurs) ---
        # Le défaut Spark est 200 : inutile et coûteux pour nos volumes de données.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )


def wait_for_executors(spark: SparkSession, min_executors: int = 2,
                       timeout_seconds: int = 120) -> int:
    """Attend l'enregistrement des Executors sur le cluster, puis renvoie le compte.

    En mode standalone, le Master alloue les JVM Executors de façon ASYNCHRONE
    au premier job : au moment de getOrCreate() le compte est encore à 0.
    On attend donc activement (le Driver compte pour 1 dans le statut mémoire).
    """
    sc = spark.sparkContext
    deadline = time.time() + timeout_seconds
    executor_count = sc._jsc.sc().getExecutorMemoryStatus().size()
    while executor_count < min_executors + 1 and time.time() < deadline:
        time.sleep(2)
        executor_count = sc._jsc.sc().getExecutorMemoryStatus().size()
    return executor_count
