import os
import json
import random
import socket
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

# Simple NetFlow-like event generator
# Generates JSON messages with fields: src_ip, dst_ip, bytes, timestamp

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("TOPIC", "netflow-logs")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP.split(','),
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

# Small pool of IPs
SRC_IPS = [f"10.0.0.{i}" for i in range(1, 21)]
DST_IPS = [f"192.168.1.{i}" for i in range(1, 11)]

# Baseline bytes distribution
def normal_bytes():
    return int(max(40, random.gauss(500, 200)))


def generate_event(anomalous_dst=None, anomaly_multiplier=10):
    src = random.choice(SRC_IPS)
    if anomalous_dst:
        dst = anomalous_dst
        b = normal_bytes() * anomaly_multiplier
    else:
        dst = random.choice(DST_IPS)
        b = normal_bytes()
    event = {
        "src_ip": src,
        "dst_ip": dst,
        "bytes": b,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }
    return event


def main():
    print(f"Starting data generator -> Kafka at {KAFKA_BOOTSTRAP}, topic={TOPIC}")
    anomaly_interval = 90  # every N events produce an anomaly
    event_count = 0
    try:
        while True:
            event_count += 1
            # Occasionally pick a destination to flood
            anomalous_dst = None
            if event_count % anomaly_interval == 0:
                anomalous_dst = random.choice(DST_IPS)
                print(f"Injecting anomaly to {anomalous_dst}")

            evt = generate_event(anomalous_dst=anomalous_dst)
            producer.send(TOPIC, value=evt)
            # quick flush every few messages to avoid buffering too long
            if event_count % 10 == 0:
                producer.flush()

            # variable sleep to simulate realistic flow arrival
            time.sleep(random.uniform(0.05, 0.2))
    except KeyboardInterrupt:
        print("Shutting down generator")
    finally:
        producer.flush()
        producer.close()


if __name__ == '__main__':
    main()
