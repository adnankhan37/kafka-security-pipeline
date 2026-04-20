from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka import Producer
import json
import time
from collections import defaultdict

WINDOW_SECONDS = 30
BLOCK_THRESHOLD = 5
ALERT_COOLDOWN = 60

schema_registry = SchemaRegistryClient({"url": "http://localhost:8081"})
avro_deserializer = AvroDeserializer(schema_registry)

consumer = DeserializingConsumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "detector",
    "auto.offset.reset": "latest",
    "enable.auto.commit": False,
    "value.deserializer": avro_deserializer,
})

producer = Producer({"bootstrap.servers": "localhost:9092"})

block_events: dict[str, list[float]] = defaultdict(list)
alerted: dict[str, float] = {}

def publish_alert(ip: str, count: int):
    alert = {
        "timestamp": time.time(),
        "src_ip": ip,
        "blocked_count": count,
        "window_seconds": WINDOW_SECONDS,
        "severity": "HIGH" if count >= BLOCK_THRESHOLD * 2 else "MEDIUM",
    }
    producer.produce(
        topic="alerts",
        key=ip,
        value=json.dumps(alert).encode("utf-8"),
    )
    producer.flush()
    print(f"[ALERT] {ip} blocked {count}x in {WINDOW_SECONDS}s → {alert['severity']}")

def prune_window(timestamps: list[float], now: float) -> list[float]:
    return [t for t in timestamps if now - t <= WINDOW_SECONDS]

consumer.subscribe(["firewall-logs"])
print(f"Detector running — window={WINDOW_SECONDS}s threshold={BLOCK_THRESHOLD} blocks")

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        now = time.time()

        for ip in list(block_events.keys()):
            block_events[ip] = prune_window(block_events[ip], now)
            if not block_events[ip]:
                del block_events[ip]
                alerted.pop(ip, None)

        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        event = msg.value()  # already a dict from Avro deserializer
        ip = event["src_ip"]
        action = event["action"]

        if action in ("DENY", "DROP"):
            block_events[ip].append(event["timestamp"])
            count = len(block_events[ip])
            print(f"[{action}] {ip} — {count} blocks in window")

            last_alerted = alerted.get(ip, 0)
            if count >= BLOCK_THRESHOLD and (now - last_alerted) >= ALERT_COOLDOWN:
                publish_alert(ip, count)
                alerted[ip] = now

        consumer.commit(asynchronous=False)

except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    print("Detector shut down.")