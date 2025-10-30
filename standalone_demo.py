"""
Standalone NetFlow Anomaly Detection Demo
Simulates the entire pipeline without requiring Kafka or Docker
"""

import json
import random
import time
from datetime import datetime, timezone
from collections import defaultdict, deque
from threading import Thread
import queue

# Configuration
ANOMALY_INTERVAL = 30  # Inject anomaly every N events
ANOMALY_MULTIPLIER = 50  # Increased from 10 to make anomalies more obvious
WINDOW_SIZE_SECONDS = 60  # 1-minute windows
THRESHOLD_BYTES = 20000  # Lowered from 100000 to detect smaller spikes
EVENTS_PER_SECOND = 5

# IP pools
SRC_IPS = [f"10.0.0.{i}" for i in range(1, 21)]
DST_IPS = [f"192.168.1.{i}" for i in range(1, 11)]

# Shared queue for events (simulates Kafka topic)
event_queue = queue.Queue(maxsize=1000)
alert_queue = queue.Queue()


class DataGenerator:
    """Simulates NetFlow data generation"""
    
    def __init__(self, output_queue):
        self.output_queue = output_queue
        self.event_count = 0
        
    def normal_bytes(self):
        return int(max(40, random.gauss(500, 200)))
    
    def generate_event(self, anomalous_dst=None):
        src = random.choice(SRC_IPS)
        if anomalous_dst:
            dst = anomalous_dst
            b = self.normal_bytes() * ANOMALY_MULTIPLIER
        else:
            dst = random.choice(DST_IPS)
            b = self.normal_bytes()
        
        event = {
            "src_ip": src,
            "dst_ip": dst,
            "bytes": b,
            "timestamp": datetime.now(timezone.utc).isoformat()
        }
        return event
    
    def run(self):
        print("🔵 [DATA GENERATOR] Starting NetFlow simulator...")
        print(f"   → Generating ~{EVENTS_PER_SECOND} events/second")
        print(f"   → Anomaly injection: every {ANOMALY_INTERVAL} events\n")
        
        try:
            while True:
                self.event_count += 1
                
                # Inject anomaly periodically
                anomalous_dst = None
                if self.event_count % ANOMALY_INTERVAL == 0:
                    anomalous_dst = random.choice(DST_IPS)
                    print(f"🔴 [DATA GENERATOR] Injecting ANOMALY to {anomalous_dst} (event #{self.event_count})")
                
                evt = self.generate_event(anomalous_dst=anomalous_dst)
                self.output_queue.put(evt)
                
                time.sleep(1.0 / EVENTS_PER_SECOND)
                
        except KeyboardInterrupt:
            print("🔵 [DATA GENERATOR] Shutting down...")


class StreamProcessor:
    """Simulates PySpark Structured Streaming with windowed aggregation"""
    
    def __init__(self, input_queue, output_queue):
        self.input_queue = input_queue
        self.output_queue = output_queue
        self.windows = defaultdict(lambda: defaultdict(int))  # {window_start: {dst_ip: total_bytes}}
        
    def get_window_key(self, timestamp):
        """Round timestamp to 1-minute window"""
        dt = datetime.fromisoformat(timestamp)
        window_start = dt.replace(second=0, microsecond=0)
        return window_start
    
    def run(self):
        print("🟢 [STREAM PROCESSOR] Starting PySpark-style streaming processor...")
        print(f"   → Window size: {WINDOW_SIZE_SECONDS} seconds")
        print(f"   → Anomaly threshold: {THRESHOLD_BYTES:,} bytes/window\n")
        
        last_check = time.time()
        
        try:
            while True:
                try:
                    # Get event from queue (non-blocking with timeout)
                    evt = self.input_queue.get(timeout=1)
                    
                    # Parse event
                    dst_ip = evt["dst_ip"]
                    bytes_val = evt["bytes"]
                    timestamp = evt["timestamp"]
                    
                    # Assign to window
                    window_key = self.get_window_key(timestamp)
                    self.windows[window_key][dst_ip] += bytes_val
                    
                except queue.Empty:
                    pass
                
                # Check for anomalies every 5 seconds
                current_time = time.time()
                if current_time - last_check > 5:
                    self.check_anomalies()
                    last_check = current_time
                    
        except KeyboardInterrupt:
            print("🟢 [STREAM PROCESSOR] Shutting down...")
    
    def check_anomalies(self):
        """Check all windows for anomalies"""
        for window_start, destinations in self.windows.items():
            for dst_ip, total_bytes in destinations.items():
                if total_bytes > THRESHOLD_BYTES:
                    # Anomaly detected!
                    alert = {
                        "window_start": window_start.isoformat(),
                        "dst_ip": dst_ip,
                        "total_bytes": total_bytes,
                        "timestamp": datetime.now(timezone.utc).isoformat()
                    }
                    
                    # Send to alert queue
                    self.output_queue.put(alert)
                    
                    # Print to console (simulating PySpark console output)
                    print(f"⚠️  [STREAM PROCESSOR] ANOMALY DETECTED:")
                    print(f"    Window: {window_start.strftime('%H:%M:%S')}")
                    print(f"    Destination: {dst_ip}")
                    print(f"    Total Bytes: {total_bytes:,} (threshold: {THRESHOLD_BYTES:,})\n")
                    
                    # Clear this entry to avoid re-alerting
                    destinations[dst_ip] = 0


class AlertConsumer:
    """Simulates alert consumer reading from Kafka"""
    
    def __init__(self, input_queue):
        self.input_queue = input_queue
        
    def run(self):
        print("🟡 [ALERT CONSUMER] Listening for anomaly alerts...")
        print(f"   → Alerts will be printed below\n")
        print("=" * 80)
        
        try:
            while True:
                try:
                    alert = self.input_queue.get(timeout=1)
                    
                    dst = alert.get('dst_ip')
                    ts = alert.get('timestamp')
                    total_bytes = alert.get('total_bytes', 0)
                    
                    # Formatted alert message
                    print(f"\n🚨 ALERT: High traffic detected for destination IP {dst} at {ts}")
                    print(f"   📊 Details: {total_bytes:,} bytes in 1-minute window")
                    print(f"   📋 Full payload: {json.dumps(alert, indent=2)}")
                    print("-" * 80)
                    
                except queue.Empty:
                    pass
                    
        except KeyboardInterrupt:
            print("\n🟡 [ALERT CONSUMER] Shutting down...")


def main():
    print("\n" + "=" * 80)
    print("  🎬 NetFlow Anomaly Detection System - Standalone Demo")
    print("  Netflix GNI Team Portfolio Project")
    print("=" * 80)
    print("\nThis demo simulates the full pipeline:")
    print("  1. Data Generator → produces NetFlow events")
    print("  2. Stream Processor → detects anomalies using windowed aggregation")
    print("  3. Alert Consumer → prints formatted alerts")
    print("\nPress Ctrl+C to stop\n")
    print("=" * 80 + "\n")
    
    # Create components
    generator = DataGenerator(event_queue)
    processor = StreamProcessor(event_queue, alert_queue)
    consumer = AlertConsumer(alert_queue)
    
    # Start threads
    threads = [
        Thread(target=generator.run, daemon=True, name="DataGenerator"),
        Thread(target=processor.run, daemon=True, name="StreamProcessor"),
        Thread(target=consumer.run, daemon=True, name="AlertConsumer"),
    ]
    
    for t in threads:
        t.start()
    
    # Keep main thread alive
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n\n" + "=" * 80)
        print("  👋 Shutting down all components...")
        print("=" * 80 + "\n")


if __name__ == '__main__':
    main()
