"""Partie 2 — Traitement batch avec SparkCore / RDD (PDF §3.2).

Étapes exactes du cahier des charges :
  1. sc.textFile() + json.loads sur orders_history.jsonl (lake/bronze/history/) ;
  2. filter() pour ne garder que DELIVERED ;
  3. map + reduceByKey -> chiffre d'affaires total par ville ;
  4. somme ET nombre en un seul passage (tuple réduit par reduceByKey)
     -> panier moyen par ville ;
  5. top 5 des restaurants par commandes livrées (takeOrdered) ;
  6. toDebugString() + distinction transformations (lazy) / actions ;
  7. explication du shuffle et de la tolérance aux pannes par le lineage.

Usage :
    docker compose exec jupyter python3 /home/jovyan/src/part2_rdd_batch.py
"""

from __future__ import annotations

import json
import time
from operator import add

from common.config import APP_NAME_PREFIX
from common.data_io import resolve_history_path
from common.spark import get_spark_session


def parse_line(line: str):
    """Transforme une ligne JSON en dict ; None si la ligne est invalide."""
    try:
        return json.loads(line)
    except (TypeError, ValueError):
        return None


def add_pairs(left: tuple[float, int], right: tuple[float, int]) -> tuple[float, int]:
    return left[0] + right[0], left[1] + right[1]


def main() -> None:
    spark = get_spark_session(f"{APP_NAME_PREFIX}-part2-rdd-batch")
    sc = spark.sparkContext
    path = resolve_history_path(spark)
    started = time.perf_counter()

    print("=" * 72)
    print("Partie 2 — SparkCore / RDD — FastFood.ma")
    print("=" * 72)
    print(f"Source : {path}")

    # --- 1. Lecture + parsing -------------------------------------------------
    # TRANSFORMATION (lazy) : aucune lecture n'a encore lieu.
    raw = sc.textFile(path)
    parsed = raw.map(parse_line)
    valid = parsed.filter(lambda row: row is not None).cache()
    total_lines = raw.count()                     # ACTION n°1
    valid_count = valid.count()                   # ACTION n°2 (remplit le cache)

    # --- 2. Filtre DELIVERED --------------------------------------------------
    delivered = valid.filter(lambda row: row["status"] == "DELIVERED").cache()
    delivered_count = delivered.count()           # ACTION n°3

    print(f"Lignes lues            : {total_lines}")
    print(f"Lignes valides         : {valid_count} ({total_lines - valid_count} rejetées)")
    print(f"Commandes DELIVERED    : {delivered_count}")

    # --- 3. CA par ville : map + reduceByKey ----------------------------------
    revenue_by_city = (
        delivered
        .map(lambda row: (row["city"], float(row["amount_mad"])))
        .reduceByKey(add)
    )

    # --- 4. Panier moyen : somme + nombre en UN SEUL passage ------------------
    # On réduit directement des tuples (montant, 1) : une seule lecture de
    # `delivered` et un seul shuffle, contrairement à deux reduceByKey séparés.
    # (aggregateByKey avec zeroValue (0.0, 0) donnerait le même résultat.)
    stats_by_city = (
        delivered
        .map(lambda row: (row["city"], (float(row["amount_mad"]), 1)))
        .reduceByKey(add_pairs)
        .mapValues(lambda pair: (pair[0], pair[1], pair[0] / pair[1]))
    )

    revenue = dict(revenue_by_city.collect())     # ACTION n°4
    stats = dict(stats_by_city.collect())          # ACTION n°5

    print("-" * 72)
    print(f"{'Ville':<14} {'CA total (MAD)':>18} {'Commandes':>12} {'Panier moyen':>16}")
    print("-" * 72)
    for city in sorted(revenue):
        total, count, average = stats[city]
        print(f"{city:<14} {revenue[city]:>18,.2f} {count:>12,d} {average:>16,.2f}")
        assert abs(total - revenue[city]) < 1e-6, "les deux agrégations doivent coïncider"
    print("-" * 72)

    # --- 5. Top 5 des restaurants par commandes livrées -----------------------
    top5 = (
        delivered
        .map(lambda row: (row["restaurant_id"], 1))
        .reduceByKey(add)
        .takeOrdered(5, key=lambda pair: (-pair[1], pair[0]))  # ACTION n°6
    )
    print("Top 5 des restaurants (commandes livrées) :")
    for rank, (restaurant_id, count) in enumerate(top5, start=1):
        print(f"  {rank}. {restaurant_id} — {count} commandes")

    # --- 6. Lineage : transformations pures vs actions ------------------------
    print("-" * 72)
    print("LINEAGE de `delivered` (toDebugString) :")
    print(delivered.toDebugString())
    print("-" * 72)
    print("Transformations (LAZY) : textFile, map(parse_line), filter(valid), "
          "filter(DELIVERED), map, reduceByKey, mapValues")
    print("Actions (EAGER, déclenchent un job) : count x3, collect x2, takeOrdered")
    print("Le cache() de `valid` et `delivered` évite de reparser le JSON à chaque action.")

    # --- 7. Rappels théoriques ------------------------------------------------
    print("-" * 72)
    print("Shuffle : reduceByKey regroupe les clés identiques sur le même Executor. "
          "Il crée une phase de map-side combinée puis un échange réseau "
          "(un stage par boundary de shuffle).")
    print("Tolérance aux pannes : le lineage (graphe de transformations) permet de "
          "recalculer une partition perdue à partir de son parent, sans "
          "réplication des données — c'est l'avantage clé sur MapReduce.")
    print(f"DAG et stages à capturer dans Spark UI : http://localhost:4040")
    print(f"TEMPS TOTAL PARTIE 2 : {time.perf_counter() - started:.2f} s "
          "(à comparer avec la Partie 3)")
    print("=" * 72)

    spark.stop()


if __name__ == "__main__":
    main()
