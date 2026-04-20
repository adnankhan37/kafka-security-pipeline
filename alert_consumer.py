from confluent_kafka import Consumer
import json
import time
import sqlite3

# --- db setup ---
conn = sqlite3.connect("alerts.db")
cursor = conn.cursor()
cursor.execute("""
    CREATE TABLE IF NOT EXISTS alerts (
        id            INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp     REAL,
        src_ip        TEXT,
        blocked_count INTEGER,
        window_seconds INTEGER,
        severity      TEXT,
        created_at    TEXT DEFAULT (datetime('now'))
    )
""")
conn.commit()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "alert-sink",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": True,
})

consumer.subscribe(["alerts"])
print("Alert consumer running — writing to alerts.db")

try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Error: {msg.error()}")
            continue

        alert = json.loads(msg.value().decode("utf-8"))

        cursor.execute("""
            INSERT INTO alerts (timestamp, src_ip, blocked_count, window_seconds, severity)
            VALUES (?, ?, ?, ?, ?)
        """, (
            alert["timestamp"],
            alert["src_ip"],
            alert["blocked_count"],
            alert["window_seconds"],
            alert["severity"],
        ))
        conn.commit()

        ts = time.strftime("%H:%M:%S", time.localtime(alert["timestamp"]))
        print(f"[{alert['severity']}] {alert['src_ip']} — {alert['blocked_count']} blocks @ {ts} → saved")

except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    conn.close()