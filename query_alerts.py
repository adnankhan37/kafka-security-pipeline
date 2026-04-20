import sqlite3
import sys

conn = sqlite3.connect("alerts.db")
cursor = conn.cursor()

# usage: python3 query_alerts.py [ip]
ip_filter = sys.argv[1] if len(sys.argv) > 1 else None

if ip_filter:
    cursor.execute("""
        SELECT created_at, src_ip, blocked_count, severity
        FROM alerts
        WHERE src_ip = ?
        ORDER BY timestamp DESC
        LIMIT 20
    """, (ip_filter,))
    print(f"Last 20 alerts for {ip_filter}:")
else:
    cursor.execute("""
        SELECT created_at, src_ip, blocked_count, severity
        FROM alerts
        ORDER BY timestamp DESC
        LIMIT 20
    """)
    print("Last 20 alerts:")

rows = cursor.fetchall()
if not rows:
    print("No alerts found.")
else:
    print(f"{'time':<22} {'ip':<16} {'blocks':<8} severity")
    print("-" * 55)
    for row in rows:
        print(f"{row[0]:<22} {row[1]:<16} {row[2]:<8} {row[3]}")

conn.close()