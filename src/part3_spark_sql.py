"""Partie 3 — Spark SQL et DataFrames (PDF §3.3).

  1. lecture de orders_history.jsonl et restaurants.json avec StructType
     explicite (aucune inférence) ;
  2. CA par ville en API DataFrame puis en SQL (createOrReplaceTempView) ;
  3. jointure avec le référentiel -> CA par catégorie et par ville ;
  4. UDF distance_band() vs expression when/otherwise (comparaison de temps) ;
  5. écriture Parquet partitionnée par city dans silver/orders_history ;
  6. explain(True) sur la jointure + identification de la stratégie physique ;
  7. éléments de comparaison RDD / DataFrame / Dataset.

Usage :
    docker compose exec jupyter python3 /home/jovyan/src/part3_spark_sql.py
"""

from __future__ import annotations

import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from common.config import APP_NAME_PREFIX, PATH_SILVER_ORDERS_HISTORY
from common.data_io import resolve_history_path, resolve_restaurants_path
from common.schemas import ORDERS_SCHEMA, RESTAURANTS_SCHEMA
from common.spark import get_spark_session


@F.udf(returnType=StringType())
def distance_band_udf(distance_km):
    """UDF Python : 3 classes de distance (court / moyen / long)."""
    if distance_km is None:
        return None
    if distance_km < 2:
        return "court"
    if distance_km <= 5:
        return "moyen"
    return "long"


def band_expression():
    """Équivalent natif de l'UDF, optimisable par Catalyst (sans pont Python)."""
    return (
        F.when(F.col("distance_km") < 2, F.lit("court"))
         .when(F.col("distance_km") <= 5, F.lit("moyen"))
         .otherwise(F.lit("long"))
    )


def main() -> None:
    spark = get_spark_session(f"{APP_NAME_PREFIX}-part3-spark-sql")
    started = time.perf_counter()

    print("=" * 72)
    print("Partie 3 — Spark SQL / DataFrames — FastFood.ma")
    print("=" * 72)

    # --- 1. Schémas explicites, sans inférence --------------------------------
    history_path = resolve_history_path(spark)
    restaurants_path = resolve_restaurants_path(spark)
    orders = spark.read.schema(ORDERS_SCHEMA).json(history_path)
    restaurants = spark.read.schema(RESTAURANTS_SCHEMA).json(restaurants_path)
    print(f"Commandes   : {history_path}")
    print(f"Restaurants : {restaurants_path} ({restaurants.count()} lignes)")

    # On ne garde que les attributs utiles du référentiel : la ville vient déjà
    # de la commande (les deux sont cohérentes par construction). Cela évite
    # une colonne `city` ambiguë après la jointure.
    restaurants_for_join = restaurants.select(
        "restaurant_id",
        F.col("name").alias("restaurant_name"),
        "category", "latitude", "longitude",
    )

    delivered = orders.filter(F.col("status") == "DELIVERED").cache()
    delivered_count = delivered.count()
    print(f"Commandes DELIVERED : {delivered_count:,}")

    # --- 2. Même calcul en API DataFrame puis en SQL --------------------------
    ca_dataframe = (
        delivered.groupBy("city")
        .agg(F.sum("amount_mad").alias("revenue_mad"))
        .orderBy(F.desc("revenue_mad"))
    )
    df_rows = {row["city"]: row["revenue_mad"] for row in ca_dataframe.collect()}

    delivered.createOrReplaceTempView("orders_delivered")
    ca_sql = spark.sql("""
        SELECT city, SUM(amount_mad) AS revenue_mad
        FROM orders_delivered
        GROUP BY city
        ORDER BY revenue_mad DESC
    """)
    sql_rows = {row["city"]: row["revenue_mad"] for row in ca_sql.collect()}

    print("-" * 72)
    print(f"{'Ville':<14} {'CA DataFrame':>18} {'CA SQL':>18}")
    for city in sorted(df_rows):
        print(f"{city:<14} {df_rows[city]:>18,.2f} {sql_rows[city]:>18,.2f}")
    assert df_rows == sql_rows, "API DataFrame et SQL doivent donner le même CA"
    print("API DataFrame == SQL : OK")

    # --- 3. Jointure + CA par catégorie et ville ------------------------------
    # restaurants ne fait que 200 lignes : le broadcast hint garantit un
    # BroadcastHashJoin (pas de shuffle de la table de faits).
    joined = delivered.join(
        F.broadcast(restaurants_for_join), "restaurant_id", "inner").cache()
    joined.count()   # matérialise le cache avant les mesures de l'étape 4

    ca_category_city = (
        joined.groupBy("city", "category")
        .agg(F.sum("amount_mad").alias("revenue_mad"),
             F.count(F.lit(1)).alias("orders_count"))
        .orderBy("city", F.desc("revenue_mad"))
    )
    print("-" * 72)
    print("CA par ville et catégorie (top 20) :")
    ca_category_city.show(20, truncate=False)

    # --- 4. UDF vs when/otherwise --------------------------------------------
    t0 = time.perf_counter()
    udf_counts = {
        row["distance_band"]: row["count"]
        for row in (joined.withColumn("distance_band", distance_band_udf("distance_km"))
                    .groupBy("distance_band").count().collect())
    }
    udf_seconds = time.perf_counter() - t0

    t0 = time.perf_counter()
    native_counts = {
        row["distance_band"]: row["count"]
        for row in (joined.withColumn("distance_band", band_expression())
                    .groupBy("distance_band").count().collect())
    }
    native_seconds = time.perf_counter() - t0

    print("-" * 72)
    print("Répartition des bandes de distance :", native_counts)
    assert udf_counts == native_counts, "UDF et expression native doivent coïncider"
    print(f"Temps UDF Python      : {udf_seconds:.2f} s -> {udf_counts}")
    print(f"Temps when/otherwise  : {native_seconds:.2f} s")
    print("Pourquoi la version native est plus rapide : elle reste dans la JVM, "
          "est traduite en expressions Catalyst/Tungsten (codegen) et évite "
          "la sérialisation Python + le passage ligne par ligne sur le Worker.")

    # --- 5. Écriture Parquet partitionnée ------------------------------------
    clean = joined.select(
        F.col("order_id"), F.col("restaurant_id"), F.col("customer_id"),
        F.col("city"), F.col("status"), F.col("amount_mad"),
        F.col("items_count"), F.col("distance_km"), F.col("courier_id"),
        F.col("event_time"), F.col("restaurant_name"),
        F.col("category"), F.col("latitude"), F.col("longitude"),
        band_expression().alias("distance_band"),
    )
    clean.write.mode("overwrite").partitionBy("city").parquet(PATH_SILVER_ORDERS_HISTORY)
    written = spark.read.parquet(PATH_SILVER_ORDERS_HISTORY).count()
    print("-" * 72)
    print(f"Parquet Silver écrit : {PATH_SILVER_ORDERS_HISTORY} ({written:,} lignes)")
    print("  partitionné par city -> dossiers city=Casablanca, city=Rabat, "
          "city=Marrakech, city=Tanger")

    # --- 6. explain(True) et stratégie de jointure ----------------------------
    print("-" * 72)
    print("EXPLAIN(True) de la jointure (à capturer pour le rapport) :")
    joined.explain(True)
    physical_plan = joined._jdf.queryExecution().executedPlan().toString()
    if "BroadcastHashJoin" in physical_plan:
        strategy = "BroadcastHashJoin"
    elif "SortMergeJoin" in physical_plan:
        strategy = "SortMergeJoin"
    else:
        strategy = "autre (voir plan physique ci-dessus)"
    print(f"Stratégie physique de jointure : {strategy}")
    print("Plan logique -> plan analysé -> plan optimisé par Catalyst -> plan physique.")

    # --- 7. RDD vs DataFrame vs Dataset --------------------------------------
    print("-" * 72)
    print("RDD : typé dynamiquement, aucune optimisation, sérialisation Python ;")
    print("DataFrame : schéma connu, Catalyst + Tungsten (codegen, columnar), "
          "Meilleur plan de requête ;")
    print("Dataset : typage statique (Scala/Java uniquement), mêmes optimisations "
          "qu'un DataFrame ; équivalent Python = DataFrame (pas de Dataset typé).")
    print(f"TEMPS TOTAL PARTIE 3 : {time.perf_counter() - started:.2f} s "
          "(à comparer avec le TEMPS TOTAL PARTIE 2)")
    print("=" * 72)

    spark.stop()


if __name__ == "__main__":
    main()
