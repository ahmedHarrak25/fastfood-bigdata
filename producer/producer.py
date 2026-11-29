#!/usr/bin/env python3
"""Générateur des commandes FastFood.ma (cahier des charges, sections 2.1, 3.2, 3.5).

Deux modes :
    --mode file   : écrit ``orders_history.jsonl`` (historique batch, 50 000 événements)
                    puis à copier dans ``lake/bronze/history/`` ;
    --mode kafka  : publie dans le topic Kafka ``orders`` à --rate événements/seconde.

Le générateur reproduit volontairement les cas réels annoncés par le PDF :
    ~5 % d'événements en retard (event_time décalé de 1 à 15 minutes dans le passé),
    ~2 % de doublons (copie exacte : même order_id ET même status).

Le schéma JSON est EXACTEMENT celui du cahier des charges :
    order_id, restaurant_id, customer_id, city, status, amount_mad,
    items_count, distance_km, courier_id, event_time

Exemples :
    python producer/producer.py --mode file --n 50000
    python producer/producer.py --mode kafka --rate 20 --duration 120
    python producer/producer.py --write-restaurants producer/restaurants.json
"""

from __future__ import annotations

import argparse
import json
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

# ---------------------------------------------------------------------------
# Constantes métier (référentiel fourni par le cahier des charges)
# ---------------------------------------------------------------------------
CITIES = ("Casablanca", "Rabat", "Marrakech", "Tanger")
CITY_CODES = {
    "Casablanca": "CAS",
    "Rabat": "RAB",
    "Marrakech": "MAR",
    "Tanger": "TNG",
}
CITY_COORDS = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
}
CATEGORIES = (
    "pizza", "tacos", "sushi", "marocain",
    "burger", "grillade", "pates", "dessert",
)
CATEGORY_WEIGHTS = (25, 15, 10, 20, 12, 8, 6, 4)

STATUSES = ("CREATED", "PICKED_UP", "DELIVERED", "CANCELLED")
STATUS_WEIGHTS = (10, 12, 70, 8)

LATE_RATE = 0.05          # ~5 % d'événements en retard
LATE_MAX_MINUTES = 15     # retard maximal autorisé par le PDF
DUPLICATE_RATE = 0.02     # ~2 % de doublons (order_id + status identiques)

DEFAULT_OUTPUT = Path("data/orders_history.jsonl")
DEFAULT_RESTAURANTS = Path("producer/restaurants.json")


# ---------------------------------------------------------------------------
# Référentiel restaurants (200 lignes, 4 villes, catégories variées)
# ---------------------------------------------------------------------------
def generate_restaurants(seed: int = 2026) -> list[dict]:
    """Construit de façon déterministe les 200 restaurants du référentiel."""
    rng = random.Random(seed)
    restaurants = []
    for i in range(200):
        city = CITIES[i % len(CITIES)]          # 50 restaurants par ville
        category = rng.choices(CATEGORIES, weights=CATEGORY_WEIGHTS, k=1)[0]
        lat0, lon0 = CITY_COORDS[city]
        restaurants.append({
            "restaurant_id": f"R-{i + 1:03d}",
            "name": f"{category.capitalize()} {city} {i + 1:03d}",
            "city": city,
            "category": category,
            "latitude": round(lat0 + rng.uniform(-0.03, 0.03), 6),
            "longitude": round(lon0 + rng.uniform(-0.03, 0.03), 6),
        })
    return restaurants


def write_restaurants(path: Path, seed: int = 2026) -> None:
    """Écrit le fichier statique restaurants.json (JSON Lines : 1 ligne / restaurant)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for restaurant in generate_restaurants(seed):
            handle.write(json.dumps(restaurant, ensure_ascii=False) + "\n")


def load_restaurants(path: Path) -> list[dict]:
    """Lit le référentiel ; le régénère s'il est absent (jamais en silence)."""
    if not path.is_file():
        raise FileNotFoundError(
            f"Référentiel introuvable : {path}. "
            f"Générez-le avec : python producer/producer.py --write-restaurants {path}"
        )
    with path.open("r", encoding="utf-8") as handle:
        restaurants = [json.loads(line) for line in handle if line.strip()]
    if len(restaurants) != 200:
        raise ValueError(f"restaurants.json doit contenir 200 lignes, trouvé {len(restaurants)}")
    return restaurants


# ---------------------------------------------------------------------------
# Génération d'un événement conforme au schéma du PDF
# ---------------------------------------------------------------------------
def make_event(rng: random.Random, restaurants: list[dict], sequence: int,
               event_time: datetime) -> dict:
    """Crée un événement avec les 10 champs exacts attendus par Spark."""
    restaurant = rng.choice(restaurants)
    items_count = rng.randint(1, 6)
    return {
        "order_id": f"ORD-{sequence:07d}",
        "restaurant_id": restaurant["restaurant_id"],
        "customer_id": f"C-{rng.randint(1, 12000):05d}",
        "city": restaurant["city"],
        "status": rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
        "amount_mad": round(items_count * rng.uniform(25.0, 60.0), 2),
        "items_count": items_count,
        "distance_km": round(min(rng.expovariate(1.0 / 4.0), 15.0), 1),
        "courier_id": f"L-{CITY_CODES[restaurant['city']]}-{rng.randint(1, 20):02d}",
        # Format strictement identique à l'exemple du PDF (ISO-8601, suffixe Z).
        "event_time": event_time.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def stream_events(rng: random.Random, restaurants: list[dict], count: int,
                  base_time: datetime, spacing_seconds: float):
    """Yield (event, is_late, is_duplicate) pour ``count`` commandes de base.

    En mode batch, ``base_time`` est l'instant de génération et les événements
    sont étalés dans le passé (historique de ~20 h pour 50 000 commandes).
    En mode Kafka, ``spacing_seconds`` vaut 0 : chaque événement est « now ».
    """
    for i in range(count):
        # Historique : du plus ancien au plus récent ; streaming : maintenant.
        event_time = base_time - timedelta(seconds=(count - i) * spacing_seconds)
        is_late = rng.random() < LATE_RATE
        if is_late:
            # Retard strictement compris dans (0, 15] minutes.
            event_time -= timedelta(minutes=rng.uniform(0.1, LATE_MAX_MINUTES))
        event = make_event(rng, restaurants, i + 1, event_time)
        yield event, is_late, False

        # Doublon EXACT : on recopie l'événement déjà tiré (jamais un nouveau
        # tirage, sinon le status changerait) -> même order_id ET même status.
        if rng.random() < DUPLICATE_RATE:
            yield dict(event), False, True


# ---------------------------------------------------------------------------
# Mode fichier : orders_history.jsonl
# ---------------------------------------------------------------------------
def run_file(args: argparse.Namespace, restaurants: list[dict]) -> None:
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(args.seed)
    base_time = datetime.now(timezone.utc).replace(microsecond=0)

    written = late = duplicates = 0
    with output.open("w", encoding="utf-8") as handle:
        for event, is_late, is_duplicate in stream_events(
                rng, restaurants, args.n, base_time, args.spacing):
            handle.write(json.dumps(event, ensure_ascii=False) + "\n")
            written += 1
            late += int(is_late)
            duplicates += int(is_duplicate)

    print(f"Fichier généré : {output}")
    print(f"  événements écrits      : {written}")
    print(f"  en retard (<= 15 min)  : {late} ({late / written:.2%})")
    print(f"  doublons               : {duplicates} ({duplicates / written:.2%})")
    print(f"  villes                 : {', '.join(CITIES)}")
    print("Étape suivante : copier le fichier dans lake/bronze/history/ puis lancer la Partie 2.")


# ---------------------------------------------------------------------------
# Mode Kafka : topic orders, key = order_id (stable pour un même doublon)
# ---------------------------------------------------------------------------
def run_kafka(args: argparse.Namespace, restaurants: list[dict]) -> None:
    try:
        from kafka import KafkaProducer
    except ImportError as exc:  # le conteneur `producer` l'installe, pas Jupyter
        raise SystemExit(
            "kafka-python est requis pour --mode kafka. "
            "Utilisez le service Docker `producer` ou installez kafka-python==2.0.2."
        ) from exc

    bootstrap = args.bootstrap or os.environ.get(
        "KAFKA_BOOTSTRAP", os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    producer = KafkaProducer(
        bootstrap_servers=bootstrap.split(","),
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
    )
    rng = random.Random(args.seed)
    sent = late = duplicates = 0
    deadline = None if args.duration <= 0 else time.time() + args.duration
    print(f"Publication sur {bootstrap} / topic `orders` à {args.rate} evt/s "
          f"(duration={args.duration or 'infinie'} s)")

    try:
        while (deadline is None or time.time() < deadline) \
                and (args.max_events <= 0 or sent < args.max_events):
            event_time = datetime.now(timezone.utc).replace(microsecond=0)
            # Un lot de `rate` événements par seconde, régulièrement espacé.
            for _ in range(args.rate):
                is_late = rng.random() < LATE_RATE
                # Variable LOCALE : ne jamais modifier `event_time` lui-même,
                # sinon le retard d'un événement se propagerait à la suite du lot.
                current_time = (
                    event_time - timedelta(minutes=rng.uniform(0.1, LATE_MAX_MINUTES))
                    if is_late else event_time
                )
                event = make_event(rng, restaurants, sent + 1, current_time)
                producer.send(args.topic, key=event["order_id"], value=event)
                sent += 1
                late += int(is_late)
                if rng.random() < DUPLICATE_RATE:
                    producer.send(args.topic, key=event["order_id"], value=dict(event))
                    duplicates += 1
                if args.max_events > 0 and sent >= args.max_events:
                    break
                time.sleep(1.0 / args.rate)
            producer.flush()
    except KeyboardInterrupt:
        print("Arrêt demandé (Ctrl+C).")
    finally:
        producer.close()

    print(f"Événements publiés : {sent} | retards : {late} | doublons : {duplicates}")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--mode", choices=("file", "kafka"), default="file")
    parser.add_argument("--n", type=int, default=50000,
                        help="nombre de commandes de base en mode file (défaut : 50000)")
    parser.add_argument("--rate", type=int, default=20,
                        help="événements/seconde en mode kafka (défaut : 20)")
    parser.add_argument("--duration", type=int, default=0,
                        help="durée du mode kafka en secondes (0 = infini)")
    parser.add_argument("--max-events", type=int, default=0,
                        help="arrêt après N événements en mode kafka (0 = infini)")
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT),
                        help="fichier de sortie en mode file")
    parser.add_argument("--restaurants", default=str(DEFAULT_RESTAURANTS),
                        help="référentiel restaurants.json")
    parser.add_argument("--write-restaurants", metavar="PATH",
                        help="(re)génère le référentiel statique et quitte")
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC_ORDERS", "orders"))
    parser.add_argument("--bootstrap", default=None,
                        help="serveurs Kafka (défaut : $KAFKA_BOOTSTRAP ou kafka:9092)")
    parser.add_argument("--seed", type=int, default=2026, help="graine aléatoire")
    parser.add_argument("--spacing", type=float, default=1.5,
                        help="secondes entre deux commandes en mode file (historique)")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.write_restaurants:
        path = Path(args.write_restaurants)
        write_restaurants(path, args.seed)
        print(f"Référentiel écrit : {path} (200 restaurants)")
        return 0

    restaurants = load_restaurants(Path(args.restaurants))
    if args.mode == "file":
        if args.n < 1:
            raise SystemExit("--n doit être >= 1")
        run_file(args, restaurants)
    else:
        if args.rate < 1:
            raise SystemExit("--rate doit être >= 1")
        run_kafka(args, restaurants)
    return 0


if __name__ == "__main__":
    sys.exit(main())
