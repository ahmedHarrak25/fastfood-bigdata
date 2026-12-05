"""Partie 5 - Structured Streaming depuis Kafka (PDF 3.5).

Etapes du cahier des charges :
  1. Lire le topic orders avec spark.readStream.format("kafka").
  2. Convertir value en colonnes typees avec from_json et le schema de la Partie 3.
  3. Afficher le flux brut dans un sink console (outputMode("append")).
  4. Ecrire en parallele le flux brut (JSON) dans lake/bronze/orders_raw/
     avec un checkpoint dedie.
  5. Calculer le nombre de commandes par ville et par statut, affiche en console
     en outputMode("complete").
  6. Ajouter un watermark de 10 minutes sur event_time et expliquer ce que devient
     un evenement arrivant avec 15 minutes de retard.
  7. (rapport) modele source -> transformation -> sink, micro-batch vs continu,
     modes append/update/complete.

Usage (cluster) :
  docker compose exec jupyter python3 /home/jovyan/src/part5_structured_streaming.py

Le producteur Kafka doit tourner en parallele :
  docker compose --profile streaming up -d producer
ou :
  docker compose exec jupyter python3 /home/jovyan/producer/producer.py --mode kafka --rate 20
"""

from __future__ import annotations

import argparse
import os
import time

from pyspark.sql import functions as F

from common.config import (
    APP_NAME_PREFIX,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC_ORDERS,
    PATH_BRONZE_ORDERS_RAW,
    PATH_CHECKPOINTS,
)
from common.schemas import ORDERS_SCHEMA
from common.spark import get_spark_session


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration", type=int, default=0,
                        help="Duree d'execution en secondes (0 = jusqu'a Ctrl+C)")
    parser.add_argument("--trigger-seconds", type=int, default=10,
                        help="Intervalle de micro-batch en secondes")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    trigger = f"{args.trigger_seconds} seconds"

    # Desactive AQE en streaming (inutile et parfois bruyant) ; la config
    # shuffle.partitions=8 reste celle du get_spark_session (cluster 4 coeurs).
    spark = get_spark_session(f"{APP_NAME_PREFIX}-part5-streaming")
    spark.sparkContext.setLogLevel("WARN")

    print("=" * 72)
    print("Partie 5 - Structured Streaming depuis Kafka - FastFood.ma")
    print("=" * 72)
    print(f"Bootstrap Kafka : {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"Topic           : {KAFKA_TOPIC_ORDERS}")
    print(f"Trigger         : {trigger}")
    print(f"Bronze raw      : {PATH_BRONZE_ORDERS_RAW}")
    print(f"Checkpoints     : {PATH_CHECKPOINTS}")

    # --- 1. Lecture du topic Kafka -------------------------------------------
    # readStream cree une source streaming ; Kafka fournit un flux rejouable
    # (offsets conserves dans le topic), ce qui est essentiel pour la reprise.
    raw_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC_ORDERS)
        # "latest" pour une demo en direct ; "earliest" pour rejouer tout le topic.
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # --- 2. Conversion value (binaire) -> colonnes typees --------------------
    # Le schema explicite (ORDERS_SCHEMA, Partie 3) evite l'inference.
    # Les lignes JSON invalides produisent des colonnes nulles (mode permissif
    # par defaut de from_json) ; on les filtre ensuite.
    parsed = (
        raw_kafka
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("json_value"),
            F.col("topic"), F.col("partition"), F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("order", F.from_json(F.col("json_value"), ORDERS_SCHEMA))
        .select("kafka_key", "json_value", "topic", "partition", "offset",
                "kafka_timestamp", "order.*")
        .filter(F.col("order_id").isNotNull())
    )

    # --- 6. Watermark de 10 minutes sur event_time ---------------------------
    # Le watermark indique a Spark jusqu'a quel retard accepter des donnees
    # pour les agregations/fenetres basees sur event_time. Ici : 10 minutes.
    # => un evenement en retard de 15 minutes (comme ceux injectes par le
    #    producteur, ~5 %) arrive APRES la fermeture du watermark : il est
    #    ignore des agregations avec fenetre/watermark (et la table d'etat
    #    correspondante a deja ete purgee). Dans le sink Bronze (append, pas
    #    d'agregation) il serait quand meme ecrit ; c'est la couche Silver/Gold
    #    qui le rejette proprement via dropDuplicates/watermark (Partie 6).
    watermarked = parsed.withWatermark("event_time", "10 minutes")

    # --- 3. Sink console : flux brut parse (append) --------------------------
    console_raw_query = (
        parsed.select(
            "order_id", "restaurant_id", "city", "status",
            "amount_mad", "event_time", "partition", "offset")
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", "false")
        .option("numRows", 10)
        .queryName("console_raw_orders")
        .trigger(processingTime=trigger)
        .start()
    )

    # --- 4. Sink Bronze : JSON bruts dans MinIO (checkpoint dedie) -----------
    # On ecrit la valeur brute Kafka (le payload JSON tel que lu dans le topic)
    # comme lignes texte : une ligne = un evenement JSON, conforme a "JSON bruts".
    # Partitionnement par date d'ingestion pour faciliter la relecture.
    # Un checkpoint dedie garantit la reprise exacte (offsets stockes).
    bronze_query = (
        raw_kafka
        .select(
            F.col("value").cast("string").alias("value"),
            F.date_format(F.col("timestamp"), "yyyy-MM-dd").alias("ingest_date"),
        )
        .writeStream
        .format("text")
        .outputMode("append")
        .option("path", PATH_BRONZE_ORDERS_RAW)
        .option("checkpointLocation", f"{PATH_CHECKPOINTS}/part5_bronze_raw")
        .partitionBy("ingest_date")
        .queryName("bronze_orders_raw")
        .trigger(processingTime=trigger)
        .start()
    )

    # --- 5. Agregation : nombre de commandes par ville et par statut ---------
    # outputMode("complete") : chaque micro-batch reaffiche le resultat complet.
    # (Possible ici car la cle de groupe ville+status a une cardinalite bornee.)
    counts_by_city_status = (
        watermarked
        .groupBy("city", "status")
        .agg(F.count("*").alias("order_count"),
             F.round(F.sum("amount_mad"), 2).alias("total_mad"))
        .orderBy(F.desc("order_count"))
    )
    console_counts_query = (
        counts_by_city_status.writeStream
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .queryName("console_city_status_counts")
        .trigger(processingTime=trigger)
        .start()
    )

    print("-" * 72)
    print("QUERIES ACTIVES :")
    for q in spark.streams.active:
        print(f"  - {q.name} (id={q.id})")
    print("-" * 72)
    print("EXPLICATION WATERMARK (etape 6) :")
    print("  Watermark = 10 minutes sur event_time.")
    print("  Exemple : si le max event_time observe est 12:30:00, le watermark")
    print("  est a 12:20:00. Un evenement 'en retard' de 15 min (event_time")
    print("  12:05:00) tombe SOUS le watermark -> il est considere comme trop")
    print("  tard pour les agregations fenetrees/dedup avec watermark et sera")
    print("  ecarte de ces calculs (etat purge). C'est le comportement attendu")
    print("  pour les ~5 % d'evenements tardifs injectes par producer.py.")
    print("-" * 72)
    print("MODELE (etape 7, rappel pour le rapport) :")
    print("  Source -> Transformations -> Sink sur une TABLE INFINIE (DataFrame")
    print("  non borne). Micro-batch (trigger processingTime) : defaut, latence")
    print("  ~ secondes. Continu (trigger continuous, experimental) : latence ~ms")
    print("  mais garanties/operateurs limites. Sorties : append (lignes nouvelles")
    print("  seulement), update (lignes modifiees), complete (table entiere).")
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
        else:
            print("Streaming en cours. Ctrl+C pour arreter.")
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Arret demande (Ctrl+C).")
    finally:
        for q in spark.streams.active:
            try:
                if q.isActive:
                    q.stop()
            except Exception:
                pass
        # Affiche un dernier progres pour la capture "plusieurs micro-batches".
        for name in ("console_raw_orders", "bronze_orders_raw", "console_city_status_counts"):
            try:
                q = spark.streams.get(name)
                if q and q.lastProgress:
                    print(f"Dernier progres [{name}] : numInputRows="
                          f"{q.lastProgress.get('numInputRows')}")
            except Exception:
                pass
        spark.stop()
        print("Session Spark arretee.")


if __name__ == "__main__":
    main()
