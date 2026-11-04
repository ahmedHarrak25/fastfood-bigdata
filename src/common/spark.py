"""Fabrique de SparkSession : point d'entrée unique de toutes les parties.

Chaque script partN_*.py appelle get_spark_session(...) au lieu de construire
lui-même une SparkSession : la configuration n'est jamais dupliquée et le
comportement est identique partout (séparation config / logique métier).
"""

from pyspark.sql import SparkSession

from common.config import (
    S3_ACCESS_KEY,
    S3_ENDPOINT,
    S3_SECRET_KEY,
    SPARK_MASTER_URL,
)


def get_spark_session(app_name: str) -> SparkSession:
    """Crée (ou récupère) la SparkSession du Driver, connectée au Master standalone.

    Tous les JARs nécessaires (connecteur Kafka, Delta Lake, GraphFrames, S3A)
    sont déjà pré-installés dans /opt/spark/jars des images Docker : aucune
    résolution `--packages` ni téléchargement au démarrage n'est nécessaire.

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
        # --- Delta Lake (extension SQL + catalogue Delta) ---
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "io.delta.sql.DeltaCatalog")
        # --- Réglages adaptés à notre petit cluster (2 Workers x 2 coeurs) ---
        # Le défaut Spark est 200 : inutile et coûteux pour nos volumes de données.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
