"""
producer.py  –  Simulates IoT temperature/humidity sensors
                and publishes JSON events to Kafka.

Key learning points:
  • confluent_kafka Producer API
  • Delivery callbacks for reliability
  • Generating realistic random sensor data
  • Environment-variable–driven config (12-Factor)
"""

import json
import os
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

# ──────────────────────────── Config ───────────────────────────
BOOTSTRAP    = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC        = os.getenv("TOPIC", "sensor-raw")
EVENTS_PER_S = float(os.getenv("EVENTS_PER_SECOND", "5"))

# Simulated sensor fleet
SENSORS = [
    {"id": f"sensor-{i:03d}", "location": loc, "unit": "celsius"}
    for i, loc in enumerate(
        ["warehouse-A", "warehouse-B", "cold-room", "office", "server-room",
         "rooftop",      "basement",   "loading-dock"],
        start=1,
    )
]

# Each location has a realistic baseline temperature range
BASELINES = {
    "warehouse-A":   (18, 24),
    "warehouse-B":   (18, 24),
    "cold-room":     (2,  6),
    "office":        (20, 23),
    "server-room":   (18, 22),
    "rooftop":       (10, 35),
    "basement":      (15, 20),
    "loading-dock":  (10, 30),
}

# ──────────────────────────── Kafka ───────────────────────────
conf = {
    "bootstrap.servers": BOOTSTRAP,
    # Reliability: wait for all in-sync replicas
    "acks":              "all",
    "retries":           5,
    "linger.ms":         5,     # small batching window
    "compression.type":  "snappy",
}

producer = Producer(conf)


def delivery_report(err, msg):
    """Called asynchronously after each produce() attempt."""
    if err is not None:
        print(f"❌  Delivery failed for {msg.key()}: {err}")
    else:
        pass  # silent on success for cleaner logs


def make_event(sensor: dict) -> dict:
    """Generate a realistic sensor reading, occasionally with anomalies."""
    lo, hi = BASELINES[sensor["location"]]
    base = random.uniform(lo, hi)

    # 2% chance of an anomaly spike
    if random.random() < 0.02:
        base += random.uniform(10, 20)

    return {
        "sensor_id":   sensor["id"],
        "location":    sensor["location"],
        "temperature": round(base + random.gauss(0, 0.3), 2),
        "humidity":    round(random.uniform(30, 80), 2),
        "ts":          datetime.now(timezone.utc).isoformat(),
        "unit":        sensor["unit"],
    }


# ──────────────────────────── Main loop ───────────────────────
def main():
    print(f"🚀  Producer started  →  {BOOTSTRAP}  /  topic={TOPIC}")
    print(f"    Rate: {EVENTS_PER_S} events/s  |  Sensors: {len(SENSORS)}")
    sleep_s = 1.0 / EVENTS_PER_S

    while True:
        sensor = random.choice(SENSORS)
        event  = make_event(sensor)

        producer.produce(
            topic     = TOPIC,
            key       = sensor["id"],          # partition by sensor id
            value     = json.dumps(event),
            on_delivery = delivery_report,
        )
        # poll() triggers delivery callbacks
        producer.poll(0)
        time.sleep(sleep_s)


if __name__ == "__main__":
    main()
