from confluent_kafka import Producer
import json
import time
import random

producer = Producer({'bootstrap.servers': 'localhost:9092'})

def delivery_report(err, msg):
    if err:
        print(f"Delivery failed: {err}")
    
sample_ips = ["192.168.1.10", "10.0.0.5", "172.16.0.3", "10.10.10.1", "192.168.5.5"]
actions = ["ALLOW", "DENY", "DROP"]

# Weighted so some IPs are more malicious
weights = {
    "192.168.1.10": [0.6, 0.2, 0.2],  # mostly ALLOW
    "10.0.0.5":     [0.1, 0.4, 0.5],  # mostly blocked — should trigger alerts
    "172.16.0.3":   [0.5, 0.3, 0.2],
    "10.10.10.1":   [0.05, 0.5, 0.45], # very sus
    "192.168.5.5":  [0.7, 0.15, 0.15],
}

print("Producing firewall events... Ctrl+C to stop")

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
            value=json.dumps(event).encode("utf-8"),
            callback=delivery_report
        )
        producer.poll(0)
        time.sleep(0.2)  # 5 events per second
        
except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    print("Producer stopped.")