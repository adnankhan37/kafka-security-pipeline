from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
import time
import random

# --- schema ---
FIREWALL_SCHEMA = """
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
"""

schema_registry = SchemaRegistryClient({'url': 'http://localhost:8081'})
avro_serializer = AvroSerializer(schema_registry, FIREWALL_SCHEMA)

producer = SerializingProducer({
    'bootstrap.servers': 'localhost:9092',
    'value.serializer': avro_serializer
})


def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")

sample_ips = ["192.168.1.10", "10.0.0.5", "172.16.0.3", "10.10.10.1", "192.168.5.5"]
actions = ["ALLOW", "DENY", "DROP"]
weights = {
    "192.168.1.10": [0.6, 0.2, 0.2],
    "10.0.0.5":     [0.1, 0.4, 0.5],
    "172.16.0.3":   [0.5, 0.3, 0.2],
    "10.10.10.1":   [0.05, 0.5, 0.45],
    "192.168.5.5":  [0.7, 0.15, 0.15],
}

print("Producing Avro firewall events... Ctrl+C to stop")

try:
    while True:
        ip = random.choice(sample_ips)
        action = random.choices(actions, weights=weights[ip])[0]

        event = {
            "timestamp": time.time(),
            "src_ip": ip,
            "dst_port": random.randint(1, 65535),
            "action": action,
        }

        producer.produce(
            topic="firewall-logs",
            key=ip,
            value=event,
            on_delivery=delivery_report,
        )
        producer.poll(0)
        time.sleep(0.2)

except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    print("Producer shut down.")