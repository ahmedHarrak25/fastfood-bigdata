"""Partie 6 - Pipeline de production Spark-Kafka (PDF 3.6).

Etapes du cahier des charges :
  1. Nettoyage : dropDuplicates(["order_id","status"]) combine au watermark.
  2. Enrichissement : jointure stream-static avec restaurants + colonne distance_band.
  3. Sink Silver : Parquet dans lake/silver/orders_clean/, partitionne par city et date.
  4. Fenetrage par ville :
       - tumbling 10 min : nombre de commandes et CA ;
       - sliding 10 min / glissement 5 min : taux d'annulation ;
       - session (inactivite 5 min) par courier_id : duree de session de travail.
  5. Sink Gold : KPI tumbling en Delta Lake dans lake/gold/kpi_city_10min/,
     puis relecture batch + DESCRIBE HISTORY.
  6. Offsets/consumer groups : arret -> producteur tourne 2 min -> redemarrage.
     La reprise se fait au bon offset grace au checkpoint (checkpoints/.../offsets).
     Comparer avec : kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
  7. (rapport) exactly-once : source rejouable (Kafka offsets) + checkpoint
     (etat+offsets) + sink idempotent/transactionnel (Delta/Parquet avec checkpoint)
     => reprise sans perte ni doublon. Un sink console ne l'offre pas (pas de
     commit d'offset atomique avec l'ecriture, pas idempotent).

Usage (cluster) :
  docker compose exec jupyter python3 /home/jovyan/src/part6_production_pipeline.py

  # Demonstration reprise (etape 6) :
  # 1) lancer le script, le laisser tourner ~1 min, puis Ctrl+C
  # 2) laisser le producteur tourner 2 min
  # 3) relancer le script -> il reprend au bon offset (checkpoint)
  # 4) comparer les comptages Gold avant/apres (pas de perte, pas de doublon)
"""

from __future__ import annotations

import argparse
import time

from pyspark.sql import functions as F

from common.config import (
    APP_NAME_PREFIX,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_ORDERS,
    PATH_CHECKPOINTS,
    PATH_GOLD_KPI_CITY_10MIN,
    PATH_SILVER_ORDERS_CLEAN,
)
from common.data_io import resolve_restaurants_path
from common.schemas import ORDERS_SCHEMA, RESTAURANTS_SCHEMA
from common.spark import get_spark_session


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=int, default=0,
                        help="Duree d'execution en secondes (0 = jusqu'a Ctrl+C)")
    parser.add_argument("--trigger-seconds", type=int, default=10,
                        help="Intervalle de micro-batch en secondes")
    return parser.parse_args()


def distance_band(col):
    """Version native (when/otherwise) : plus performante qu'une UDF Python (P3)."""
    return (
        F.when(col < 2, F.lit("court"))
        .when(col <= 5, F.lit("moyen"))
        .otherwise(F.lit("long"))
    )


def show_gold_history(spark) -> None:
    """Relit la table Delta Gold en batch et affiche DESCRIBE HISTORY."""
    print("-" * 72)
    print("RELECTURE BATCH DE LA TABLE DELTA GOLD")
    print(f"Chemin : {PATH_GOLD_KPI_CITY_10MIN}")
    try:
        gold = spark.read.format("delta").load(PATH_GOLD_KPI_CITY_10MIN)
        count = gold.count()
        print(f"Lignes Gold : {count}")
        gold.orderBy(F.col("window.start").desc(), "city").show(20, truncate=False)
    except Exception as exc:
        print(f"Impossible de lire la table Gold (pas encore ecrite ?) : {exc}")
        return

    print("DESCRIBE HISTORY (table Delta Gold) :")
    try:
        spark.sql(
            f"DESCRIBE HISTORY delta.`{PATH_GOLD_KPI_CITY_10MIN}`"
        ).select("version", "timestamp", "operation", "operationParameters", "readVersion"
        ).show(20, truncate=False)
    except Exception as exc:
        print(f"DESCRIBE HISTORY indisponible : {exc}")


def main() -> None:
    args = parse_args()
    trigger = f"{args.trigger_seconds} seconds"

    spark = get_spark_session(f"{APP_NAME_PREFIX}-part6-production")
    spark.sparkContext.setLogLevel("WARN")

    restaurants_path = resolve_restaurants_path(spark)
    restaurants = (
        spark.read.schema(RESTAURANTS_SCHEMA)
        .json(restaurants_path)
        # Evite l'ambiguite sur 'city' lors de la jointure stream-static
        # (meme choix qu'en Partie 3 : la ville de reference est celle de la commande).
        .drop("city")
        .withColumnRenamed("name", "restaurant_name")
    )

    print("=" * 72)
    print("Partie 6 - Pipeline de production Spark-Kafka - FastFood.ma")
    print("=" * 72)
    print(f"Bootstrap Kafka : {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic           : {KAFKA_TOPIC_ORDERS}")
    print(f"Restaurants     : {restaurants_path}")
    print(f"Silver          : {PATH_SILVER_ORDERS_CLEAN}")
    print(f"Gold            : {PATH_GOLD_KPI_CITY_10MIN}")
    print(f"Checkpoints     : {PATH_CHECKPOINTS}")

    # --- Source Kafka ---------------------------------------------------------
    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC_ORDERS)
        # "latest" pour une demo en direct. Pour rejouer depuis le debut : "earliest"
        # (ou supprimer le checkpoint). La preuve de reprise (etape 6) se fait en
        # relancant le script SANS supprimer le checkpoint.
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # --- 1. Parsing + watermark + dedoublonnage ------------------------------
    # Le watermark borne l'etat de deduplication : Spark peut oublier les anciens
    # order_id/status apres 10 minutes, ce qui evite une croissance infinie de
    # l'etat tout en absorbant les retards <= 10 min. Les doublons exacts
    # (meme order_id ET meme status, ~2 %) sont elimines.
    parsed = (
        raw_kafka
        .select(
            F.col("value").cast("string").alias("json_value"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("order", F.from_json(F.col("json_value"), ORDERS_SCHEMA))
        .select("order.*")
        .filter(F.col("order_id").isNotNull())
        .withWatermark("event_time", "10 minutes")
        .dropDuplicates(["order_id", "status"])
    )

    # --- 2. Enrichissement : stream-static join + distance_band --------------
    # Jointure stream-static : le referentiel restaurants est lu une fois (batch)
    # et broadcast a chaque micro-batch ; pas de shuffle cote stream.
    enriched = (
        parsed
        .join(restaurants, on="restaurant_id", how="left")
        .withColumn("distance_band", distance_band(F.col("distance_km")))
        .withColumn("event_date", F.to_date(F.col("event_time")))
    )

    # --- 3. Sink Silver : Parquet partitionne par city et date ---------------
    # Checkpoint dedie => reprise sans reecrire les micro-batches deja commites.
    silver_query = (
        enriched
        .writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", PATH_SILVER_ORDERS_CLEAN)
        .option("checkpointLocation", f"{PATH_CHECKPOINTS}/part6_silver_orders_clean")
        .partitionBy("city", "event_date")
        .queryName("silver_orders_clean")
        .trigger(processingTime=trigger)
        .start()
    )

    # --- 4a. Fenetre tumbling 10 min : nb commandes et CA par ville ----------
    tumbling = (
        enriched
        .groupBy(F.window(F.col("event_time"), "10 minutes"), F.col("city"))
        .agg(
            F.count("*").alias("order_count"),
            F.round(F.sum("amount_mad"), 2).alias("total_revenue_mad"),
        )
    )

    # --- 5. Sink Gold : tumbling en Delta Lake --------------------------------
    # Delta Lake = sink transactionnel (journal _delta_log) : combine au checkpoint,
    # il garantit l'absence de doublons/pertes en cas de reprise (exactly-once).
    gold_query = (
        tumbling
        .writeStream
        .format("delta")
        .outputMode("append")
        .option("path", PATH_GOLD_KPI_CITY_10MIN)
        .option("checkpointLocation", f"{PATH_CHECKPOINTS}/part6_gold_kpi_city_10min")
        .queryName("gold_kpi_city_10min")
        .trigger(processingTime=trigger)
        .start()
    )

    # Affichage console du tumbling (pour la demo/screenshot).
    tumbling_console = (
        tumbling
        .select("window.start", "window.end", "city", "order_count", "total_revenue_mad")
        .writeStream
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .queryName("console_tumbling_10min")
        .trigger(processingTime=trigger)
        .start()
    )

    # --- 4b. Fenetre sliding 10 min, glissement 5 min : taux d'annulation ----
    sliding = (
        enriched
        .groupBy(F.window(F.col("event_time"), "10 minutes", "5 minutes"), F.col("city"))
        .agg(
            F.count("*").alias("total_orders"),
            F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancelled_orders"),
        )
        .withColumn(
            "cancel_rate_pct",
            F.round(F.col("cancelled_orders") / F.col("total_orders") * 100, 2),
        )
    )
    sliding_console = (
        sliding
        .select("window.start", "window.end", "city", "total_orders",
                "cancelled_orders", "cancel_rate_pct")
        .writeStream
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .queryName("console_sliding_cancel_rate")
        .trigger(processingTime=trigger)
        .start()
    )

    # --- 4c. Fenetre session (inactivite 5 min) par courier_id ---------------
    # session_window regroupe les evenements d'un meme livreur separes de moins
    # de 5 minutes ; la "duree de session" = fin de fenetre - debut de fenetre.
    sessions = (
        enriched
        .filter(F.col("courier_id").isNotNull())
        .groupBy(F.session_window(F.col("event_time"), "5 minutes"), F.col("courier_id"))
        .agg(
            F.count("*").alias("orders_in_session"),
            F.min("event_time").alias("first_event"),
            F.max("event_time").alias("last_event"),
        )
        .withColumn(
            "session_duration_min",
            F.round(
                (F.col("session_window.end").cast("long") - F.col("session_window.start").cast("long")) / 60.0,
                2,
            ),
        )
    )
    session_console = (
        sessions
        .select("courier_id", "session_window.start", "session_window.end",
                "orders_in_session", "session_duration_min")
        .writeStream
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .queryName("console_courier_sessions")
        .trigger(processingTime=trigger)
        .start()
    )

    print("-" * 72)
    print("QUERIES ACTIVES :")
    for q in spark.streams.active:
        print(f"  - {q.name} (id={q.id})")
    print("-" * 72)
    print("EXACTLY-ONCE (etape 7, rappel rapport) :")
    print("  - Source rejouable : Kafka conserve les messages ; Spark lit par offset.")
    print("  - Checkpoint : stocke offsets + etat des agregations (reprise exacte).")
    print("  - Sink idempotent/transactionnel : Delta Lake (journal _delta_log atomique)")
    print("    + checkpoint => un micro-batch rejoue ne produit pas de doublon.")
    print("  - Le sink console N'OFFRE PAS l'exactly-once : pas de commit atomique")
    print("    offset/ecriture, affichage non idempotent.")
    print("-" * 72)
    print("PREUVE DE REPRISE (etape 6) :")
    print(f"  1. Arreter ce script (Ctrl+C) apres quelques micro-batches.")
    print(f"  2. Laisser le producteur tourner 2 min.")
    print(f"  3. Relancer ce script : il lit checkpoints/.../offsets et reprend")
    print(f"     au bon offset Kafka (pas de perte, pas de doublon).")
    print(f"  4. Verifier : ls dans {PATH_CHECKPOINTS}/part6_gold_kpi_city_10min/offsets")
    print(f"  5. Comparer : docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \\")
    print(f"       --bootstrap-server kafka:9092 --describe --all-groups")
    print("=" * 72)

    try:
        if args.duration > 0:
            print(f"Execution pendant {args.duration} s puis arret propre...")
            deadline = time.time() + args.duration
            while time.time() < deadline:
                alive = [q for q in spark.streams.active if q.isActive]
                if not alive:
                    break
                time.sleep(2)
            for q in spark.streams.active:
                if q.isActive:
                    q.stop()
            # Laisser le temps aux requetes de terminer proprement (commit offsets).
            time.sleep(5)
        else:
            print("Streaming en cours. Ctrl+C pour arreter.")
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Arret demande (Ctrl+C).")
        for q in spark.streams.active:
            try:
                if q.isActive:
                    q.stop()
            except Exception:
                pass
        time.sleep(5)
    finally:
        for q in spark.streams.active:
            try:
                if q.isActive:
                    q.stop()
            except Exception:
                pass

        # --- 5 (suite). Relecture batch + DESCRIBE HISTORY --------------------
        show_gold_history(spark)

        # --- 6. Aide a la preuve de reprise ----------------------------------
        print("-" * 72)
        print("CONTENU DU CHECKPOINT (offsets) pour la preuve de reprise :")
        print(f"  {PATH_CHECKPOINTS}/part6_gold_kpi_city_10min/offsets/")
        print("  (inspecter avec mc ls --recursive local/lake/checkpoints/part6_gold_kpi_city_10min/offsets)")
        print("-" * 72)
        for name in ("gold_kpi_city_10min", "silver_orders_clean"):
            try:
                q = spark.streams.get(name)
                if q and q.lastProgress:
                    print(f"Dernier progres [{name}] : numInputRows="
                          f"{q.lastProgress.get('numInputRows')} "
                          f"sources={q.lastProgress.get('sources')}")
            except Exception:
                pass

        spark.stop()
        print("Session Spark arretee.")


if __name__ == "__main__":
    main()
