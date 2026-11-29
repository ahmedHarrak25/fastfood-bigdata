"""Tests de conformité du générateur (PDF §2.1) — stdlib uniquement, sans Docker.

Usage : python -m unittest discover -s tests -v
"""

from __future__ import annotations

import json
import re
import sys
import tempfile
import unittest
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))

import producer  # noqa: E402  (import après adjustment de sys.path)

EXPECTED_KEYS = {
    "order_id", "restaurant_id", "customer_id", "city", "status",
    "amount_mad", "items_count", "distance_km", "courier_id", "event_time",
}
TIMESTAMP_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")


class TestRestaurants(unittest.TestCase):
    def test_reference_file(self):
        path = ROOT / "producer" / "restaurants.json"
        rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(rows), 200)
        self.assertEqual({r["city"] for r in rows}, set(producer.CITIES))
        self.assertTrue({"pizza", "tacos", "sushi", "marocain"} <=
                        {r["category"] for r in rows})
        for row in rows:
            self.assertEqual(
                set(row),
                {"restaurant_id", "name", "city", "category", "latitude", "longitude"},
            )
            self.assertRegex(row["restaurant_id"], r"^R-\d{3}$")


class TestGeneratedEvents(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.restaurants = producer.load_restaurants(ROOT / "producer" / "restaurants.json")
        cls.tmpdir = tempfile.TemporaryDirectory()
        cls.output = Path(cls.tmpdir.name) / "orders_history.jsonl"
        producer.main([
            "--mode", "file", "--n", "10000", "--seed", "42",
            "--output", str(cls.output),
        ])
        cls.rows = [json.loads(line) for line in
                    cls.output.read_text(encoding="utf-8").splitlines()]

    @classmethod
    def tearDownClass(cls):
        cls.tmpdir.cleanup()

    def test_schema_exact(self):
        for row in self.rows:
            self.assertEqual(set(row), EXPECTED_KEYS)
            self.assertRegex(row["order_id"], r"^ORD-\d{7}$")
            self.assertRegex(row["customer_id"], r"^C-\d{5}$")
            self.assertRegex(row["courier_id"], r"^L-[A-Z]{3}-\d{2}$")
            self.assertIn(row["status"], producer.STATUSES)
            self.assertIn(row["city"], producer.CITIES)
            self.assertIsInstance(row["amount_mad"], float)
            self.assertIsInstance(row["items_count"], int)
            self.assertIsInstance(row["distance_km"], float)
            self.assertRegex(row["event_time"], TIMESTAMP_RE)
            datetime.strptime(row["event_time"], "%Y-%m-%dT%H:%M:%SZ")

    def test_restaurant_city_coherence(self):
        by_id = {r["restaurant_id"]: r for r in self.restaurants}
        for row in self.rows:
            self.assertEqual(row["city"], by_id[row["restaurant_id"]]["city"])

    def test_duplicates_have_same_id_and_status(self):
        pairs = Counter((row["order_id"], row["status"]) for row in self.rows)
        duplicates = sum(count - 1 for count in pairs.values() if count > 1)
        ratio = duplicates / len(self.rows)
        self.assertAlmostEqual(ratio, producer.DUPLICATE_RATE, delta=0.01)

    def test_late_rate_and_bound(self):
        # Espacement nul : event_time == base sauf pour les événements en retard.
        rng = __import__("random").Random(7)
        base = datetime(2026, 11, 15, 12, 0, tzinfo=timezone.utc)
        events = list(producer.stream_events(rng, self.restaurants, 5000, base, 0.0))
        base_events = [item for item in events if not item[2]]
        late = sum(1 for _, is_late, _ in base_events if is_late)
        self.assertAlmostEqual(late / len(base_events), producer.LATE_RATE, delta=0.01)
        for event, is_late, is_duplicate in base_events:
            stamp = datetime.strptime(event["event_time"], "%Y-%m-%dT%H:%M:%SZ")
            stamp = stamp.replace(tzinfo=timezone.utc)
            delay = (base - stamp).total_seconds()
            if is_late:
                self.assertGreater(delay, 0)
                self.assertLessEqual(delay, 15 * 60)
            else:
                self.assertEqual(delay, 0)

    def test_duplicate_is_exact_copy(self):
        rng = __import__("random").Random(11)
        events = list(producer.stream_events(
            rng, self.restaurants, 2000,
            datetime(2026, 11, 15, tzinfo=timezone.utc), 0.0))
        for index, (_, _, is_duplicate) in enumerate(events):
            if is_duplicate:
                self.assertEqual(events[index - 1][0], events[index][0])


if __name__ == "__main__":
    unittest.main()
