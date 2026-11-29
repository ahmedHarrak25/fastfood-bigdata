"""Partie 4 — Analyse de graphes avec GraphFrames (PDF §3.4).

Graphe construit à partir des données Silver de la Partie 3 (DELIVERED) :
    sommets : clients (type=client) et restaurants (type=restaurant, ville, catégorie)
    arêtes  : client -> restaurant, avec order_count et total_amount

Algorithmes demandés : inDegrees, outDegrees, pageRank(0.15, 10),
connectedComponents (avec checkpoint), find(motif 2 restaurants même catégorie),
aggregateMessages (CA par restaurant) vérifié par groupBy.

Usage :
    docker compose exec jupyter python3 /home/jovyan/src/part4_graphframes.py
"""

from __future__ import annotations

import time

from pyspark.sql import functions as F
from graphframes import GraphFrame
from graphframes.lib import AggregateMessages as AM

from common.config import (
    APP_NAME_PREFIX,
    PATH_CHECKPOINTS,
    PATH_SILVER_ORDERS_HISTORY,
)
from common.data_io import resolve_history_path, resolve_restaurants_path
from common.schemas import ORDERS_SCHEMA, RESTAURANTS_SCHEMA
from common.spark import get_spark_session


def load_delivered_orders(spark):
    """Lit la couche Silver (attendue) ; repli sur Bronze si elle n'existe pas."""
    try:
        silver = spark.read.parquet(PATH_SILVER_ORDERS_HISTORY)
        if silver.limit(1).count() > 0:
            print(f"Source : {PATH_SILVER_ORDERS_HISTORY} (Silver, Partie 3)")
            # La Partie 3 nomme cette colonne `restaurant_name` ; le repli
            # Bronze, lui, garde `name`. On normalise pour le reste du script.
            if "name" not in silver.columns and "restaurant_name" in silver.columns:
                silver = silver.withColumn("name", F.col("restaurant_name"))
            return silver
    except Exception as exc:
        print(f"Silver indisponible ({type(exc).__name__}), repli sur Bronze.")
    orders = (
        spark.read.schema(ORDERS_SCHEMA).json(resolve_history_path(spark))
        .filter(F.col("status") == "DELIVERED")
    )
    restaurants = (
        spark.read.schema(RESTAURANTS_SCHEMA).json(resolve_restaurants_path(spark))
        .select("restaurant_id", "name", "city", "category", "latitude", "longitude")
    )
    return orders.join(F.broadcast(restaurants), "restaurant_id", "inner")


def build_graph(delivered):
    """Construit vertices (id obligatoire) et edges (src/dst obligatoires)."""
    customer_vertices = delivered.select(
        F.col("customer_id").alias("id"),
        F.lit("client").alias("type"),
        F.lit(None).cast("string").alias("city"),
        F.lit(None).cast("string").alias("category"),
        F.lit(None).cast("string").alias("restaurant_name"),
    ).distinct()

    restaurant_vertices = delivered.select(
        F.col("restaurant_id").alias("id"),
        F.lit("restaurant").alias("type"),
        F.col("city"),
        F.col("category"),
        F.col("name").alias("restaurant_name"),
    ).distinct()

    vertices = customer_vertices.unionByName(restaurant_vertices).cache()
    edges = delivered.groupBy(
        F.col("customer_id").alias("src"),
        F.col("restaurant_id").alias("dst"),
    ).agg(
        F.count(F.lit(1)).alias("order_count"),
        F.sum("amount_mad").alias("total_amount"),
    ).cache()
    # GraphFrames exige des vertices/edges mis en cache pour des résultats
    # déterministes (issue #159). Le count() dans main() matérialise ces caches.
    return GraphFrame(vertices, edges), vertices, edges


def main() -> None:
    spark = get_spark_session(f"{APP_NAME_PREFIX}-part4-graphframes")
    # GraphFrames 0.8.3 + Spark 3.5 : l'AQE (Adaptive Query Execution) produit
    # des composantes connexes ERRONÉES et peut épuiser le heap lors de la
    # construction de la chaîne de plans (issue GraphFrames #453 / SPARK-50992).
    # On la désactive pour cette session, comme le préconisent les mainteneurs.
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    started = time.perf_counter()
    print("=" * 72)
    print("Partie 4 — GraphFrames — FastFood.ma")
    print("=" * 72)

    delivered = load_delivered_orders(spark).cache()
    graph, vertices, edges = build_graph(delivered)
    n_vertices = vertices.count()
    n_edges = edges.count()
    print(f"Sommets : {n_vertices:,} | Arêtes : {n_edges:,}")
    print("  (id = customer_id ou restaurant_id ; src/dst = client -> restaurant)")

    # --- 2. Degrés ------------------------------------------------------------
    restaurants = graph.vertices.filter(F.col("type") == "restaurant")
    customers = graph.vertices.filter(F.col("type") == "client")

    top_restaurants_in = (
        graph.inDegrees.join(restaurants.select("id", "city", "category"), "id")
        .orderBy(F.desc("inDegree")).limit(10)
    )
    print("-" * 72)
    print("Top 10 restaurants par nombre de clients distincts (inDegrees) :")
    top_restaurants_in.show(10, truncate=False)

    top_customers_out = (
        graph.outDegrees.join(customers.select("id"), "id")
        .orderBy(F.desc("outDegree")).limit(10)
    )
    print("Top 10 clients par nombre de restaurants distincts (outDegrees) :")
    top_customers_out.show(10, truncate=False)

    # --- 3. PageRank ----------------------------------------------------------
    ranked = graph.pageRank(resetProbability=0.15, maxIter=10).vertices
    top_pagerank = (
        ranked.join(restaurants.select("id", "category"), "id")
        .orderBy(F.desc("pagerank")).limit(10)
    )
    print("-" * 72)
    print("Top 10 restaurants par PageRank (reset=0.15, maxIter=10) :")
    top_pagerank.show(10, truncate=False)

    top5_part2 = (
        delivered.groupBy("restaurant_id")
        .agg(F.count(F.lit(1)).alias("delivered_orders"))
        .orderBy(F.desc("delivered_orders"), F.col("restaurant_id")).limit(5)
        .collect()
    )
    print("Top 5 équivalent Partie 2 (volume de commandes livrées) :")
    for i, row in enumerate(top5_part2, 1):
        print(f"  {i}. {row['restaurant_id']} — {row['delivered_orders']}")
    print("Différence attendue : la Partie 2 compte les COMMANDES, PageRank mesure "
          "l'influence structurelle (-un client très connecté pèse plus qu'un "
          "client isolé, et la normalization par le degré change l'ordre).")

    # --- 4. Composantes connexes ---------------------------------------------
    spark.sparkContext.setCheckpointDir(f"{PATH_CHECKPOINTS}/graphframes")
    # Dans GraphFrames 0.8.3, connectedComponents() renvoie directement un
    # DataFrame de sommets avec une colonne `component` (pas un GraphFrame).
    components = graph.connectedComponents()
    n_components = components.select("component").distinct().count()
    largest = components.groupBy("component").count().orderBy(F.desc("count")).first()
    print("-" * 72)
    print(f"Composantes connexes : {n_components:,}")
    print(f"Taille de la plus grande : {largest['count']:,} sommets "
          f"(composante {largest['component']})")

    # --- 5. Recherche de motifs + recommandation ------------------------------
    motifs = (
        graph.find("(c)-[e1]->(r1); (c)-[e2]->(r2)")
        .filter(
            (F.col("r1.type") == "restaurant")
            & (F.col("r2.type") == "restaurant")
            & (F.col("r1.id") != F.col("r2.id"))
            & (F.col("r1.category") == F.col("r2.category"))
        )
    )
    motif_examples = motifs.select(
        F.col("c.id").alias("customer_id"),
        F.col("r1.id").alias("restaurant_1"),
        F.col("r2.id").alias("restaurant_2"),
        F.col("r1.category").alias("category"),
    )
    print("-" * 72)
    print("Motifs (clients ayant commandé 2 restaurants de la même catégorie) :")
    motif_examples.limit(10).show(10, truncate=False)

    first = motifs.first()
    if first is not None:
        customer_id = first["c"]["id"]
        category = first["r1"]["category"]
        already = {row["dst"] for row in edges.filter(F.col("src") == customer_id)
                   .select("dst").collect()}
        popularity = edges.groupBy("dst").agg(
            F.sum("total_amount").alias("revenue"))
        candidates = restaurants.filter(F.col("category") == category).join(
            popularity, restaurants["id"] == popularity["dst"], "left")
        if already:
            candidates = candidates.filter(~restaurants["id"].isin(list(already)))
        recommendation = (
            candidates.orderBy(F.desc("revenue")).limit(1)
            .select("id", "restaurant_name", "category", "revenue").collect()
        )
        print(f"Recommandation simple pour {customer_id} (catégorie {category}) :")
        for row in recommendation:
            print(f"  -> {row['id']} ({row['restaurant_name']}), "
                  f"CA {row['revenue']:,.2f} MAD")
    else:
        print("Aucun motif trouvé : aucune recommandation possible.")

    # --- 6. aggregateMessages vérifié par groupBy -----------------------------
    revenue_am = graph.aggregateMessages(
        F.sum(AM.msg).alias("revenue_am"),
        sendToDst=AM.edge["total_amount"],
    )
    print("-" * 72)
    print("CA par restaurant via aggregateMessages (top 10) :")
    revenue_am.orderBy(F.desc("revenue_am")).limit(10).show(10, truncate=False)

    control = edges.groupBy("dst").agg(F.sum("total_amount").alias("revenue_groupby"))
    mismatches = (
        revenue_am.join(control, revenue_am["id"] == control["dst"], "outer")
        .filter(
            F.abs(F.coalesce(revenue_am["revenue_am"], F.lit(0.0))
                  - F.coalesce(control["revenue_groupby"], F.lit(0.0))) > 0.01
        ).count()
    )
    print(f"Vérification groupBy : {mismatches} écart(s) — "
          + ("OK" if mismatches == 0 else "ERREUR"))
    assert mismatches == 0

    # --- 7. Rappels théoriques ------------------------------------------------
    print("-" * 72)
    print("GraphX : API RDD/Scala, Graph[VD, ED], Pregel, pas d'optimiseur de requête.")
    print("GraphFrames : API DataFrame, motif find(), optimisation Catalyst, "
          "PySpark possible -> c'est pour cela qu'on l'utilise ici.")
    print("Pregel : à chaque itération chaque sommet envoie un message à ses "
          "voisins, reçoit les messages, met à jour son état, jusqu'à convergence "
          "ou nombre d'itérations fixé ; PageRank et aggregateMessages en sont "
          "des applications directes.")
    print(f"TEMPS TOTAL PARTIE 4 : {time.perf_counter() - started:.2f} s")
    print("=" * 72)

    spark.stop()


if __name__ == "__main__":
    main()
