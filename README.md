# ⚡ Flink + Kafka — Full Learning Demo

A **complete, runnable** streaming pipeline for learning Apache Flink, Apache Kafka,
Docker Compose, and CI/CD — all wired together.

---

## Architecture

```
┌──────────────────────────────────────────────────────────────┐
│                        Docker Network                        │
│                                                              │
│  ┌─────────────┐    sensor-raw    ┌──────────────────────┐  │
│  │   Producer  │ ───────────────► │   Flink JobManager   │  │
│  │  (Python)   │                  │   + TaskManager      │  │
│  └─────────────┘                  └──────┬───────────────┘  │
│                                          │                   │
│                            ┌─────────────┴──────────────┐   │
│                            │                            │   │
│                     sensor-alerts               sensor-agg  │
│                            │                            │   │
│                    ┌───────┴────────────────────────────┴┐  │
│                    │        Streamlit Dashboard           │  │
│                    └─────────────────────────────────────┘  │
│                                                              │
│  ┌──────────┐   ┌──────────┐                                │
│  │ Kafka UI │   │ Flink UI │   (observability)              │
│  └──────────┘   └──────────┘                                │
└──────────────────────────────────────────────────────────────┘
```

### Data flow

| Step | Component | What happens |
|------|-----------|-------------|
| 1 | **Producer** | Simulates 8 IoT temperature sensors, publishes JSON to `sensor-raw` at 5 events/s |
| 2 | **Flink** | Consumes `sensor-raw`; fans out to two jobs |
| 3a | **Alert job** | Filters readings > 28°C → `sensor-alerts` |
| 3b | **Agg job** | Tumbling 30 s windows → avg/max/min per location → `sensor-agg` |
| 4 | **Dashboard** | Streamlit app consumes all three topics and renders live charts |

---

## Quick Start

### Prerequisites
- Docker + Docker Compose v2
- 4 GB RAM available for Docker

```bash
# Clone / enter the project
cd flink-kafka-demo

# Start everything
./scripts/dev.sh up

# Check it's all healthy
docker compose ps
```

Open in your browser:

| URL | What you see |
|-----|-------------|
| http://localhost:8501 | **Streamlit Dashboard** — live charts & alerts |
| http://localhost:8080 | **Kafka UI** — browse topics and messages |
| http://localhost:8081 | **Flink Web UI** — running jobs, metrics |

---

## Project Layout

```
flink-kafka-demo/
├── docker-compose.yml          ← orchestrates everything
│
├── kafka/
│   ├── producer.py             ← IoT sensor simulator
│   └── Dockerfile.producer
│
├── flink/
│   ├── Dockerfile.job          ← installs PyFlink + Kafka connector JAR
│   └── jobs/
│       └── streaming_job.py    ← THE FLINK JOB (Table API, two INSERT INTO)
│
├── dashboard/
│   ├── dashboard.py            ← Streamlit real-time app
│   ├── requirements.txt
│   └── Dockerfile.dashboard
│
├── tests/
│   └── test_producer.py        ← pytest unit tests
│
├── scripts/
│   └── dev.sh                  ← convenience CLI
│
├── .github/
│   └── workflows/
│       └── ci.yml              ← GitHub Actions CI/CD
│
└── pyproject.toml              ← Ruff lint + pytest config
```

---

## Learning Guide

### 1 · Kafka Fundamentals

**Topics** are ordered, append-only logs. Producers write, consumers read.

```
kafka-topics --bootstrap-server localhost:9092 --list
```

Peek at raw events:
```bash
./scripts/dev.sh consume sensor-raw
```

**Key concepts to study:**
- Partitions → parallelism (we use 3 per topic)
- Consumer Groups → each group gets every message exactly once
- Offsets → each consumer tracks its own position
- Replication factor → fault tolerance (1 here for dev, 3+ in prod)

---

### 2 · PyFlink Table API

Open `flink/jobs/streaming_job.py`. The core pattern:

```python
# 1. Define a SOURCE table backed by Kafka
t_env.execute_sql("""
  CREATE TABLE sensor_raw (
    sensor_id   STRING,
    temperature DOUBLE,
    event_time  AS TO_TIMESTAMP(ts),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
  ) WITH (
    'connector' = 'kafka',
    'topic'     = 'sensor-raw',
    ...
  )
""")

# 2. Define a SINK table backed by Kafka
t_env.execute_sql("""
  CREATE TABLE sensor_alerts (...) WITH ('connector' = 'kafka', ...)
""")

# 3. Write a continuous SQL query
t_env.execute_sql("""
  INSERT INTO sensor_alerts
  SELECT * FROM sensor_raw WHERE temperature > 28
""")
```

That's it. Flink translates this into a distributed, fault-tolerant streaming job.

**Key concepts:**
- **Watermarks** tell Flink how out-of-order events can arrive
- **Tumbling windows** divide time into fixed, non-overlapping buckets
- **Checkpointing** enables exactly-once semantics and recovery

---

### 3 · Windowing (the heart of stream processing)

```
Time:  ──────────────────────────────────────────────────►
       [  window 1  ][  window 2  ][  window 3  ]  ...
         0s – 30s      30s – 60s    60s – 90s
```

Each window closes and emits a row to `sensor-agg`. Watch it in the Dashboard → Aggregations tab or:

```bash
./scripts/dev.sh consume sensor-agg
```

---

### 4 · Docker Compose Networking

All services are on the `demo-net` bridge network.

- Services talk to each other using **hostname** (e.g. `kafka:29092`)
- Your laptop connects via **published ports** (e.g. `localhost:9092`)

That's why Kafka advertises **two listeners**:
- `PLAINTEXT://kafka:29092` — for internal Docker services (Flink, Producer)
- `PLAINTEXT_HOST://localhost:9092` — for your local `kafka-console-consumer`

---

### 5 · CI/CD Pipeline

`.github/workflows/ci.yml` runs three jobs:

```
push/PR
  └─► lint-and-test      (Ruff + pytest, always)
        └─► docker-build  (smoke-build all images, no push)
              └─► docker-publish  (push to Docker Hub, tags only)
```

To trigger a release:
```bash
git tag v1.0.0
git push origin v1.0.0
```

---

## Configuration Reference

All services are configured via environment variables (12-Factor style):

| Variable | Service | Default | Description |
|----------|---------|---------|-------------|
| `KAFKA_BOOTSTRAP` | all | `kafka:29092` | Kafka broker address |
| `TOPIC` | producer | `sensor-raw` | Topic to publish to |
| `EVENTS_PER_SECOND` | producer | `5` | Publish rate |
| `ALERT_THRESHOLD` | flink-job | `28.0` | °C threshold for alerts |
| `WINDOW_SIZE_SEC` | flink-job | `30` | Tumbling window size |

Override any of these in `docker-compose.yml` or via a `.env` file.

---

## Useful Commands

```bash
# Start
./scripts/dev.sh up

# Watch all logs
./scripts/dev.sh logs

# Watch one service
./scripts/dev.sh logs producer

# List topics
./scripts/dev.sh topics

# Consume a topic live
./scripts/dev.sh consume sensor-alerts

# Run tests
./scripts/dev.sh test

# Stop (keep volumes)
./scripts/dev.sh down

# Full reset
./scripts/dev.sh reset
```

---

## Extending This Demo

Ideas to practise with:

1. **Add a new topic** `sensor-humidity` — filter humidity > 70%
2. **Sliding windows** — try `HOP()` instead of `TUMBLE()`
3. **Session windows** — group events by inactivity gaps
4. **Multiple partitions** — increase to 6, add a second TaskManager
5. **Schema Registry** — replace JSON with Avro for schema evolution
6. **Kafka Streams** — rewrite the alert job in Kafka Streams (Java) for comparison
7. **Production hardening** — replication factor 3, rack-aware placement
