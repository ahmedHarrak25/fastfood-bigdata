"""Résolution des chemins de données : Data Lake MinIO d'abord, fichiers locaux en repli.

Le PDF demande de copier orders_history.jsonl dans ``lake/bronze/history/``.
Les scripts Partie 2/3/4 lisent donc S3A en priorité, mais acceptent aussi le
fichier local généré par producer.py (pratique avant la copie dans MinIO, et
pour une démo sans attente de synchronisation objet).
"""

from pyspark.sql import SparkSession

from common.config import (
    PATH_BRONZE_HISTORY,
    PATH_BRONZE_RESTAURANTS,
    PATH_HISTORY_LOCAL,
    PATH_RESTAURANTS_LOCAL,
)


def _has_data(spark: SparkSession, path: str) -> bool:
    """Vrai si ``path`` existe et contient au moins un fichier de données."""
    try:
        jvm = spark._jvm
        hadoop_path = jvm.org.apache.hadoop.fs.Path(path)
        fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
        if not fs.exists(hadoop_path):
            return False
        if fs.isFile(hadoop_path):
            return True
        statuses = fs.listStatus(hadoop_path)
        return any(
            not status.getPath().getName().startswith(("_", "."))
            for status in statuses
        )
    except Exception:
        return False


def resolve_history_path(spark: SparkSession) -> str:
    """Renvoie le chemin lisible de l'historique (S3A puis local)."""
    for candidate in (PATH_BRONZE_HISTORY, PATH_HISTORY_LOCAL):
        if _has_data(spark, candidate):
            return candidate
    raise FileNotFoundError(
        "Historique introuvable. Générez-le puis copiez-le dans MinIO :\n"
        "  python producer/producer.py --mode file --n 50000\n"
        "  docker compose exec jupyter python3 /home/jovyan/src/copy_to_lake.py\n"
        f"Candidates testés : {PATH_BRONZE_HISTORY}, {PATH_HISTORY_LOCAL}"
    )


def resolve_restaurants_path(spark: SparkSession) -> str:
    """Renvoie le chemin du référentiel restaurants.json (local puis lac)."""
    # Le fichier local est la source de vérité (200 lignes) ; sa copie dans le
    # lac est un simple archivage, donc elle n'est utilisée qu'en repli.
    lake_copy = f"{PATH_BRONZE_RESTAURANTS.rstrip('/')}/restaurants.json"
    for candidate in (PATH_RESTAURANTS_LOCAL, lake_copy):
        if _has_data(spark, candidate):
            return candidate
    raise FileNotFoundError(
        f"Référentiel restaurants.json introuvable : {PATH_RESTAURANTS_LOCAL}"
    )
