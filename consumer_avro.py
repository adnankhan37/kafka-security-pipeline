from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer

schema_registry = SchemaRegistryClient({"url": "http://localhost:8081"})
avro_deserializer = AvroDeserializer(schema_registry)

consumer = DeserializingConsumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "avro-consumer",
    "auto.offset.reset": "latest",
    "value.deserializer": avro_deserializer,
})

consumer.subscribe(["firewall-logs"])
print("Avro consumer running...")

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        event = msg.value()  # already a dict, deserialized from Avro
        print(
            f"partition={msg.partition()} | "
            f"src_ip={event['src_ip']} "
            f"action={event['action']} "
            f"port={event['dst_port']}"
        )

except KeyboardInterrupt:
    pass
finally:
    consumer.close()