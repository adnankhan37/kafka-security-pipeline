# kafka-security-pipeline

A real-time security event detection pipeline built with Apache Kafka, Avro, Schema Registry, and Python. Simulates firewall log ingestion, detects suspicious IPs using a sliding window algorithm, and persists structured alerts to SQLite.

---

## Architecture

```
producer_avro.py
(firewall event stream)
        │
        ▼
┌──────────────────┐        ┌─────────────────────┐
│  firewall-logs   │        │   Schema Registry   │
│  (Avro, 3 parts) │◄──────►│   localhost:8081    │
└──────────────────┘        └─────────────────────┘
        │
        ▼
detector.py
(sliding window, per-IP block counting, cooldown)
        │
        ▼
┌──────────────────┐
│     alerts       │
│  (JSON, 3 parts) │
└──────────────────┘
        │
        ▼
alert_consumer.py
(persists to SQLite)
        │
        ▼
┌──────────────────┐
│   alerts.db      │◄──── query_alerts.py
│   (SQLite)       │
└──────────────────┘
```

---

## Features

- **Avro serialization** with Schema Registry — enforces data contracts on all producer messages. Invalid events (e.g. unknown action types) are rejected client-side before reaching the broker.
- **Stateful sliding window detection** — counts DENY/DROP events per source IP over a configurable time window. Fires alerts when a threshold is exceeded.
- **Alert cooldown** — prevents alert flooding by enforcing a per-IP cooldown period between successive alerts.
- **Consumer group rebalancing** — demonstrated with 3 parallel consumers; partition ownership redistributes automatically when a consumer joins or leaves.
- **Persistent alert store** — alerts written to SQLite with timestamps, severity, and block counts. Queryable by IP or globally.

---

## Stack

| Component | Technology |
|---|---|
| Message broker | Apache Kafka (KRaft mode) |
| Schema management | Confluent Schema Registry |
| Serialization | Apache Avro |
| Python Kafka client | confluent-kafka |
| Persistence | SQLite |
| Infrastructure | Docker Compose |

---

## Quickstart

### Prerequisites

- Docker + Docker Compose
- Python 3.10+

### 1. Start infrastructure

```bash
docker compose up -d
```

This starts Kafka (KRaft, no Zookeeper) and Schema Registry.

### 2. Create topics

```bash
docker exec -it kafka-local kafka-topics --create --topic firewall-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
docker exec -it kafka-local kafka-topics --create --topic alerts --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### 3. Install dependencies

```bash
python3 -m venv venv
source venv/bin/activate
pip install confluent-kafka[avro] fastavro requests httpx authlib cachetools
```

### 4. Run the pipeline

Open three terminals:

```bash
# Terminal 1 — produce firewall events
python3 producer_avro.py

# Terminal 2 — detect suspicious IPs and publish alerts
python3 detector.py

# Terminal 3 — consume alerts and persist to SQLite
python3 alert_consumer.py
```

### 5. Query alerts

```bash
# All recent alerts
python3 query_alerts.py

# Filter by IP
python3 query_alerts.py 10.10.10.1
```

---

## Configuration

Key parameters in `detector.py`:

| Parameter | Default | Description |
|---|---|---|
| `WINDOW_SECONDS` | 30 | Sliding window duration |
| `BLOCK_THRESHOLD` | 5 | Block events to trigger alert |
| `ALERT_COOLDOWN` | 60 | Seconds between re-alerts per IP |

Severity is set to `HIGH` when block count exceeds `BLOCK_THRESHOLD * 2`, otherwise `MEDIUM`.

---

## Firewall Event Schema (Avro)

```json
{
  "type": "record",
  "name": "FirewallEvent",
  "namespace": "com.security.pipeline",
  "fields": [
    {"name": "timestamp", "type": "double"},
    {"name": "src_ip",    "type": "string"},
    {"name": "dst_port",  "type": "int"},
    {"name": "action",    "type": {"type": "enum", "name": "Action", "symbols": ["ALLOW", "DENY", "DROP"]}}
  ]
}
```

Schema is auto-registered in Schema Registry on first produce. Attempting to produce a message with an action outside `["ALLOW", "DENY", "DROP"]` raises a serialization error client-side.

---

## Project Structure

```
kafka-security-pipeline/
├── docker-compose.yml       # Kafka + Schema Registry
├── producer_avro.py         # Avro firewall event producer
├── detector.py              # Sliding window detection, alert publisher
├── alert_consumer.py        # Alert consumer, SQLite persistence
├── query_alerts.py          # CLI query tool for alerts.db
├── consumer_avro.py         # Standalone Avro consumer (dev/debug)
└── README.md
```

---

## Sample Output

**detector.py**
```
Detector running — window=30s threshold=5 blocks
[DROP] 10.10.10.1 — 4 blocks in window
[DENY] 10.10.10.1 — 5 blocks in window
[ALERT] 10.10.10.1 blocked 5x in 30s → MEDIUM
[DROP] 10.0.0.5 — 5 blocks in window
[ALERT] 10.0.0.5 blocked 5x in 30s → MEDIUM
```

**query_alerts.py**
```
Last 20 alerts:
time                   ip               blocks   severity
-------------------------------------------------------
2026-04-20 18:11:11    192.168.1.10     12       HIGH
2026-04-20 18:10:55    10.0.0.5         20       HIGH
2026-04-20 18:10:53    10.10.10.1       32       HIGH
2026-04-20 18:10:35    192.168.5.5      9        MEDIUM
```