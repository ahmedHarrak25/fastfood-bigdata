"""Copie les fichiers générés par producer.py dans le Data Lake MinIO (Bronze).

Usage (dans le conteneur Jupyter, où ./data et ./producer sont montés) :
    docker compose exec jupyter python3 /home/jovyan/src/copy_to_lake.py

Equivalent exigé par le PDF §3.2 : « copier orders_history.jsonl dans
lake/bronze/history/ ». On passe par l'API Hadoop S3A (pas de `docker cp`
ni de téléchargement manuel), ce qui reste reproductible sur toute machine.
"""

from pathlib import Path

from common.config import (
    PATH_BRONZE_HISTORY,
    PATH_BRONZE_RESTAURANTS,
    PATH_HISTORY_LOCAL,
    PATH_RESTAURANTS_LOCAL,
)
from common.spark import get_spark_session


def copy_local_to_lake(spark, local_path: str, remote_dir: str) -> str:
    """Copie un fichier local vers un répertoire S3A ; renvoie l'URI cible."""
    source = Path(local_path)
    if not source.is_file():
        raise FileNotFoundError(f"Fichier source introuvable : {source}")

    jvm = spark._jvm
    remote_file = f"{remote_dir.rstrip('/')}/{source.name}"
    hadoop_source = jvm.org.apache.hadoop.fs.Path(source.resolve().as_uri())
    hadoop_target = jvm.org.apache.hadoop.fs.Path(remote_file)
    fs = hadoop_target.getFileSystem(spark._jsc.hadoopConfiguration())
    fs.mkdirs(jvm.org.apache.hadoop.fs.Path(remote_dir))
    fs.copyFromLocalFile(hadoop_source, hadoop_target)
    return remote_file


def main() -> None:
    spark = get_spark_session("fastfood-ma-copy-to-lake")
    history = copy_local_to_lake(spark, PATH_HISTORY_LOCAL, PATH_BRONZE_HISTORY)
    print(f"Historique copié : {history}")
    print(f"  lignes : {spark.read.text(history).count()}")

    # Le référentiel est aussi archivé dans le lac (utile pour la Partie 3/6).
    restaurants = copy_local_to_lake(
        spark, PATH_RESTAURANTS_LOCAL, PATH_BRONZE_RESTAURANTS)
    print(f"Référentiel copié : {restaurants}")
    spark.stop()


if __name__ == "__main__":
    main()
