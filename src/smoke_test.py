"""Test de santé de la pile Big Data (à exécuter après `docker compose up -d`).

Vérifie sur le cluster réel, dans l'ordre :
  1. Connexion au Spark Master + Executors enregistrés
  2. Écriture / lecture Parquet sur MinIO via S3A
  3. Écriture / lecture Delta Lake + DESCRIBE HISTORY (SQL) + API DeltaTable
  4. Connecteur Kafka (lecture batch du topic `orders`)
  5. GraphFrames (mini-graphe + inDegrees)

Usage :
    docker compose exec jupyter python3 /home/jovyan/src/smoke_test.py
"""

from common.config import (
    APP_NAME_PREFIX,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_ORDERS,
)
from common.spark import get_spark_session, wait_for_executors

from delta.tables import DeltaTable

SMOKE_ROOT = "s3a://lake/_smoke"


def check_spark_cluster(spark) -> None:
    """[1] Le Driver est bien connecté au Master standalone avec des Executors."""
    sc = spark.sparkContext
    executor_count = wait_for_executors(spark, min_executors=2, timeout_seconds=120)
    print(f"[1] Spark {spark.version} sur {sc.master} "
          f"— Executors (Driver inclus) : {executor_count}")
    assert executor_count >= 3, (
        f"Seulement {executor_count} entrée(s) mémoire — les 2 Executors "
        "standalone ne se sont pas enregistrés dans les 120 s")


def check_s3a_parquet(spark) -> None:
    """[2] MinIO est joignable en S3A depuis le Driver ET les Executors."""
    path = f"{SMOKE_ROOT}/parquet"
    spark.range(100).write.mode("overwrite").parquet(path)
    count = spark.read.parquet(path).count()
    print(f"[2] S3A/MinIO OK — Parquet écrit puis relu : {count} lignes")
    assert count == 100


def check_delta(spark) -> None:
    """[3] Delta Lake fonctionne (jars JVM + module Python + parseur SQL)."""
    path = f"{SMOKE_ROOT}/delta"
    (spark.range(50)
     .write.format("delta")
     .mode("overwrite")
     .save(path))

    # Via SQL (exige le parseur Delta SQL : c'est le point de conflit ANTLR
    # potentiel entre Delta et Spark — d'où son test explicite).
    sql_versions = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").count()

    # Via l'API Python DeltaTable (chemin attendu en Partie 6).
    api_versions = DeltaTable.forPath(spark, path).history().count()

    print(f"[3] Delta Lake OK — historique : {sql_versions} version(s) via SQL, "
          f"{api_versions} version(s) via DeltaTable")


def check_kafka(spark) -> None:
    """[4] Le connecteur spark-sql-kafka est chargé et le topic est joignable."""
    kafka_df = (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC_ORDERS)
        .option("startingOffsets", "earliest")
        .load()
    )
    print(f"[4] Connecteur Kafka OK — colonnes : {kafka_df.columns}")
    print(f"    Messages actuellement dans '{KAFKA_TOPIC_ORDERS}' : "
          f"{kafka_df.count()}")


def check_graphframes(spark) -> None:
    """[5] Le jar Scala ET le module Python de GraphFrames sont opérationnels."""
    from graphframes import GraphFrame

    vertices = spark.createDataFrame([("a",), ("b",)], ["id"])
    edges = spark.createDataFrame(
        [("a", "b", "commande")], ["src", "dst", "relation"])
    graph = GraphFrame(vertices, edges)
    indeg = graph.inDegrees.count()
    print(f"[5] GraphFrames OK — {graph.vertices.count()} sommets, "
          f"{graph.edges.count()} arêtes, inDegrees calculée : {indeg}")


def cleanup(spark) -> None:
    """Supprime les données de test pour garder le bucket lake propre."""
    try:
        hadoop_fs = spark._jvm.org.apache.hadoop.fs.FileSystem.get(
            spark._jvm.java.net.URI.create("s3a://lake"),
            spark._jsc.hadoopConfiguration(),
        )
        hadoop_fs.delete(spark._jvm.org.apache.hadoop.fs.Path(SMOKE_ROOT), True)
        print("Nettoyage : s3a://lake/_smoke supprimé")
    except Exception as exc:  # le nettoyage ne doit jamais faire échouer le test
        print(f"Nettoyage impossible (non bloquant) : {exc}")


def main() -> None:
    spark = get_spark_session(f"{APP_NAME_PREFIX}-smoke-test")
    check_spark_cluster(spark)
    check_s3a_parquet(spark)
    check_delta(spark)
    check_kafka(spark)
    check_graphframes(spark)
    cleanup(spark)
    print()
    print("TOUT EST OK : le cluster est prêt pour les 6 parties du projet.")
    spark.stop()


if __name__ == "__main__":
    main()
