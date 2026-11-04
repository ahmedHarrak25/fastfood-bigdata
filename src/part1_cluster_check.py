"""Partie 1 — Vérification du cluster Spark (cf. cahier des charges, section 3.1).

Affiche les 4 informations exigées : version de Spark, master, appName et
sc.defaultParallelism, plus le nombre d'Executors réellement enregistrés.

Usage :
    docker compose exec jupyter python3 /home/jovyan/src/part1_cluster_check.py
"""

from common.config import APP_NAME_PREFIX
from common.spark import get_spark_session, wait_for_executors


def main() -> None:
    spark = get_spark_session(f"{APP_NAME_PREFIX}-part1-verification")
    sc = spark.sparkContext

    print("=" * 64)
    print("Partie 1 — Vérification du cluster Spark (FastFood.ma)")
    print("=" * 64)
    print(f"Version de Spark   : {spark.version}")
    print(f"Master             : {sc.master}")
    print(f"AppName            : {sc.appName}")

    # L'allocation des Executors est asynchrone : on attend activement avant
    # de lire defaultParallelism (sinon il vaut le minimum 2 avec 0 Executor).
    # getExecutorMemoryStatus renvoie un compte incluant le Driver lui-même.
    executor_count = wait_for_executors(spark, min_executors=2, timeout_seconds=120)
    print(f"defaultParallelism : {sc.defaultParallelism} coeurs")
    print(f"Executors (Driver inclus) : {executor_count}")

    print("-" * 64)
    print("Résultat attendu : defaultParallelism = 4 (2 Workers x 2 coeurs)")
    print("et 3 entrées mémoire (Driver + 2 Executors).")
    print("UI Spark Master : http://localhost:8080")
    print("=" * 64)

    spark.stop()


if __name__ == "__main__":
    main()
