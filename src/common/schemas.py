"""Schémas explicites (StructType) des données du projet (cf. Partie 3).

Un schéma explicite évite l'inférence (lente : lecture supplémentaire, et
fragile : un échantillon peut deviner un mauvais type). Ce même schéma sert
au batch (Partie 3) et au streaming via from_json (Parties 5 et 6).
"""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Schéma d'un événement commande du flux Kafka `orders` (cf. cahier des charges).
ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType(), False),
    StructField("restaurant_id", StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("city", StringType(), False),
    StructField("status", StringType(), False),
    StructField("amount_mad", DoubleType(), False),
    StructField("items_count", IntegerType(), False),
    StructField("distance_km", DoubleType(), False),
    StructField("courier_id", StringType(), False),
    StructField("event_time", TimestampType(), False),
])
