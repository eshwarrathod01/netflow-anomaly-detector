import os
import json
from kafka import KafkaConsumer
from datetime import datetime

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("TOPIC", "anomaly-alerts")


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP.split(','),
        auto_offset_reset='earliest',
        value_deserializer=lambda m: json.loads(m.decode('utf-8'))
    )
    print(f"Listening for alerts on {TOPIC} @ {KAFKA_BOOTSTRAP}")
    try:
        for msg in consumer:
            payload = msg.value
            dst = payload.get('dst_ip') or payload.get('destination')
            ts = payload.get('timestamp') or datetime.utcnow().isoformat()
            print(f"ALERT: High traffic detected for destination IP {dst} at {ts} -> details: {payload}")
    except KeyboardInterrupt:
        print("Alert consumer interrupted")


if __name__ == '__main__':
    main()
