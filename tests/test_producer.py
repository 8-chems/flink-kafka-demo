"""
tests/test_producer.py  –  Unit tests for the event producer

Run with:  pytest tests/ -v
"""

import json
import sys
import os

# Allow importing the producer module without installing Kafka
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "kafka"))

# We mock confluent_kafka so tests run without a broker
import types
mock_kafka = types.ModuleType("confluent_kafka")
mock_kafka.Producer = lambda conf: None
sys.modules.setdefault("confluent_kafka", mock_kafka)

import importlib
import unittest


class TestMakeEvent(unittest.TestCase):
    """Tests for the make_event() helper in producer.py"""

    def setUp(self):
        # Re-import after the mock is in place
        import importlib, producer
        importlib.reload(producer)
        self.make_event = producer.make_event
        self.BASELINES  = producer.BASELINES
        self.SENSORS    = producer.SENSORS

    def test_event_has_required_fields(self):
        sensor = self.SENSORS[0]
        event  = self.make_event(sensor)
        for field in ("sensor_id", "location", "temperature", "humidity", "ts", "unit"):
            self.assertIn(field, event, f"Missing field: {field}")

    def test_temperature_is_float(self):
        sensor = self.SENSORS[0]
        event  = self.make_event(sensor)
        self.assertIsInstance(event["temperature"], float)

    def test_humidity_in_range(self):
        sensor = self.SENSORS[0]
        for _ in range(50):
            event = self.make_event(sensor)
            self.assertGreaterEqual(event["humidity"], 30)
            self.assertLessEqual(event["humidity"], 80)

    def test_sensor_id_matches(self):
        for sensor in self.SENSORS:
            event = self.make_event(sensor)
            self.assertEqual(event["sensor_id"], sensor["id"])

    def test_json_serializable(self):
        sensor = self.SENSORS[0]
        event  = self.make_event(sensor)
        # Should not raise
        json.dumps(event)

    def test_all_sensors_covered(self):
        """Every sensor should produce a valid event."""
        for sensor in self.SENSORS:
            event = self.make_event(sensor)
            self.assertEqual(event["location"], sensor["location"])


class TestBaselines(unittest.TestCase):
    """All SENSORS locations must have a baseline entry."""

    def setUp(self):
        import importlib, producer
        importlib.reload(producer)
        self.BASELINES = producer.BASELINES
        self.SENSORS   = producer.SENSORS

    def test_all_locations_have_baselines(self):
        for sensor in self.SENSORS:
            self.assertIn(
                sensor["location"], self.BASELINES,
                f"No baseline for location: {sensor['location']}"
            )

    def test_baselines_are_ordered(self):
        """Low temp < High temp for every baseline."""
        for loc, (lo, hi) in self.BASELINES.items():
            self.assertLess(lo, hi, f"Baseline for {loc} is inverted")


if __name__ == "__main__":
    unittest.main()
